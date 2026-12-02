use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use opendal::Operator;
use tokio::fs;

use super::phased::{self, Phases, Remove};
use super::stats::Stats;
use crate::{
    DEFAULT_PROGRESS_INTERVAL, EntryKind, Error, FileQueue, Handler, HandlerSummary, Result,
    SelectedFile,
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
/// symlinks: files, hard-link names, and links are unlinked as they arrive;
/// directories are removed afterwards, deepest first, and only when empty.
pub struct FsDeletionHandler {
    root: PathBuf,
    options: FsDeleteOptions,
    stats: Stats,
}

impl FsDeletionHandler {
    /// `operator` must be an OpenDAL `fs` operator; only its root is used.
    /// OpenDAL's own delete follows symlinks, so entries are removed natively.
    pub fn new(operator: Operator, options: FsDeleteOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            root: PathBuf::from(operator.info().root()),
            options,
            stats: Stats::new("fs_delete"),
        })
    }

    async fn remove_one(&self, file: &SelectedFile) -> Result<()> {
        let relative = Path::new(file.path.trim_start_matches('/'));
        if !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
        {
            return Err(Error::unexpected_entry("operator root", &file.path));
        }
        let path = self.root.join(relative);
        let result = match file.kind {
            EntryKind::Directory => fs::remove_dir(&path).await,
            EntryKind::File | EntryKind::Other => unlink(&path).await,
        };
        match result {
            // Already gone, e.g. removed concurrently.
            Err(error) if error.kind() != ErrorKind::NotFound => Err(Error::io_with_source(
                format!("delete {:?}", file.path),
                error,
            )),
            _ => Ok(()),
        }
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
impl Remove for FsDeletionHandler {
    async fn remove(&self, batch: &[SelectedFile]) -> Result<()> {
        for file in batch {
            self.remove_one(file).await?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Handler for FsDeletionHandler {
    async fn handle(&self, files: FileQueue) -> Result<()> {
        let phases = Phases {
            batch_size: 1,
            concurrency: self.options.concurrency,
            progress_interval: self.options.progress_interval,
        };
        phased::delete(files, self, &phases, &self.stats).await
    }

    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}
