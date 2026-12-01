use std::sync::Arc;

use futures::TryStreamExt;
use globset::{GlobBuilder, GlobMatcher};
use opendal::Operator;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::{FileQueue, ListOptions};
use crate::path_utils::folder_prefix;
use crate::validation::validate_entry;
use crate::{Error, Result, SelectedFile};

/// Owns traversal configuration, task dispatch, and file selection.
pub(super) struct Traversal {
    operator: Operator,
    folder: String,
    options: ListOptions,
    /// The one user glob. It matches complete folder-relative file paths.
    /// `accepts_root_directory` reuses it for safe `component/**` pruning.
    glob: Option<GlobMatcher>,
}

impl Traversal {
    pub(super) fn new(operator: Operator, folder: String, options: ListOptions) -> Result<Self> {
        let glob = options
            .glob
            .as_deref()
            .map(|pattern| {
                GlobBuilder::new(pattern)
                    .literal_separator(true)
                    .backslash_escape(true)
                    .build()
                    .map(|glob| glob.compile_matcher())
            })
            .transpose()?;
        Ok(Self {
            operator,
            folder,
            options,
            glob,
        })
    }

    pub(super) fn start(self) -> FileQueue {
        let (sender, receiver) = mpsc::channel(self.options.queue_size);
        let traversal = Arc::new(self);
        let producer = tokio::spawn(async move {
            if let Err(error) = traversal.run(sender.clone()).await {
                let _ = sender.send(Err(error)).await;
            }
        });
        FileQueue::new(receiver, Some(producer))
    }

    async fn run(self: Arc<Self>, files: mpsc::Sender<Result<SelectedFile>>) -> Result<()> {
        // Discovery does not block on task slots or the file queue. Otherwise
        // all active workers could wait for children that cannot be scheduled.
        let (directories, mut pending) = mpsc::unbounded_channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(self.clone().list_directory(
            self.folder.clone(),
            files.clone(),
            directories.clone(),
        ));
        while !tasks.is_empty() || !pending.is_empty() {
            tokio::select! {
                Some(directory) = pending.recv(), if tasks.len() < self.options.list_concurrency => {
                    tasks.spawn(self.clone().list_directory(directory, files.clone(), directories.clone()));
                }
                Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                    result.map_err(Error::background_with_source)??;
                }
            }
        }
        Ok(())
    }

    /// For `component/**`, a directory path ending in `/` can be checked with
    /// the original glob directly. Other patterns may match deeper descendants,
    /// so keep their directories rather than risk pruning matching files.
    fn accepts_root_directory(&self, path: &str) -> bool {
        let Some(glob) = &self.glob else {
            return true;
        };
        let Some((component, suffix)) = glob.glob().glob().split_once('/') else {
            return true;
        };
        if component.contains("**") || suffix != "**" {
            return true;
        }
        let relative = path
            .strip_prefix(folder_prefix(&self.folder))
            .expect("validated descendant");
        glob.is_match(relative)
    }

    async fn list_directory(
        self: Arc<Self>,
        directory: String,
        files: mpsc::Sender<Result<SelectedFile>>,
        directories: mpsc::UnboundedSender<String>,
    ) -> Result<()> {
        let mut lister = self
            .operator
            .lister_with(&directory)
            .recursive(false)
            .limit(self.options.backend_page_size)
            .await?;
        while let Some(entry) = lister.try_next().await? {
            if entry.path() == directory {
                continue;
            }
            if entry.metadata().mode().is_dir() {
                // Directory symlinks can be reported without this suffix.
                if !entry.path().ends_with('/') {
                    continue;
                }
                validate_entry(&self.folder, &entry)?;
                if directory == self.folder && !self.accepts_root_directory(entry.path()) {
                    continue;
                }
                if directories.send(entry.path().to_owned()).is_err() {
                    return Ok(());
                }
            } else if entry.metadata().mode().is_file() {
                validate_entry(&self.folder, &entry)?;
                let relative = entry
                    .path()
                    .strip_prefix(folder_prefix(&self.folder))
                    .expect("validated descendant");
                if self
                    .glob
                    .as_ref()
                    .is_none_or(|glob| glob.is_match(relative))
                {
                    let file = SelectedFile {
                        path: entry.path().to_owned(),
                        size: entry.metadata().content_length(),
                    };
                    if files.send(Ok(file)).await.is_err() {
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    }
}
