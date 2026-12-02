use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use opendal::Operator;
use tokio::fs;

use futures::{TryStreamExt, future};

use super::stats::Stats;
use crate::validation::validate_queued_path;
use crate::{
    DEFAULT_PROGRESS_INTERVAL, Error, FileQueue, Handler, HandlerSummary, Result, SelectedFile,
};

#[derive(Clone, Debug)]
pub struct FsDeleteOptions {
    pub concurrency: usize,
    /// Confirmed deletions between progress logs; must be positive.
    pub progress_interval: u64,
}

impl Default for FsDeleteOptions {
    fn default() -> Self {
        Self {
            concurrency: 16,
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
        }
    }
}

/// Delete entries under a local filesystem operator's root without following
/// symlinks: files and links are unlinked concurrently as they arrive;
/// directories are removed after the queue closes, deepest first.
pub struct FsDeletionHandler {
    root: PathBuf,
    options: FsDeleteOptions,
    stats: Stats,
}

impl FsDeletionHandler {
    /// `operator` must be an OpenDAL `fs` operator; only its root is used,
    /// because OpenDAL's delete follows symlinks.
    pub fn new(operator: Operator, options: FsDeleteOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            root: PathBuf::from(operator.info().root()),
            options,
            stats: Stats::new("fs_delete"),
        })
    }

    async fn remove(&self, file: SelectedFile) -> Result<()> {
        let path = self.root.join(validate_queued_path(&file.path)?);
        let result = if file.is_dir() {
            fs::remove_dir(&path).await
        } else {
            unlink(&path).await
        };
        match result {
            // Already gone counts as deleted.
            Err(error) if error.kind() != ErrorKind::NotFound => {
                return Err(Error::io_with_source(
                    format!("delete {:?}", file.path),
                    error,
                ));
            }
            _ => {}
        }
        self.stats
            .record(std::slice::from_ref(&file), self.options.progress_interval)
            .await;
        Ok(())
    }
}

/// Remove a non-directory entry itself; never touches a symlink's target.
async fn unlink(path: &Path) -> std::io::Result<()> {
    // Windows directory symlinks must be removed as directories.
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt;
        if fs::symlink_metadata(path)
            .await
            .is_ok_and(|metadata| metadata.file_type().is_symlink_dir())
        {
            return fs::remove_dir(path).await;
        }
    }
    fs::remove_file(path).await
}

#[async_trait::async_trait]
impl Handler for FsDeletionHandler {
    async fn handle(&self, files: FileQueue) -> Result<()> {
        let mut directories = Vec::new();
        files
            .into_stream()
            .try_filter(|file| {
                let is_dir = file.is_dir();
                if is_dir {
                    directories.push(file.clone());
                }
                future::ready(!is_dir)
            })
            .try_for_each_concurrent(self.options.concurrency, |file| self.remove(file))
            .await?;
        // A descendant's path extends its ancestor's, so descending order
        // removes every directory after its subdirectories.
        directories.sort_unstable_by(|a, b| b.path.cmp(&a.path));
        for directory in directories {
            self.remove(directory).await?;
        }
        Ok(())
    }

    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}
