use std::sync::Arc;

use futures::TryStreamExt;
use opendal::Operator;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::{
    FileQueue, ListOptions,
    glob::{DirectoryMatch, SelectionGlob},
};
use crate::path_utils::folder_prefix;
use crate::validation::validate_entry;
use crate::{EntryKind, Error, ListProgress, Result, SelectedFile};

/// Owns traversal configuration, task dispatch, and file selection.
pub(super) struct Traversal {
    operator: Operator,
    folder: String,
    options: ListOptions,
    /// Matches files and checks whether directory prefixes can still match.
    glob: Option<SelectionGlob>,
    progress: ListProgress,
}

struct Directory {
    path: String,
    matching: DirectoryMatch,
}

impl Traversal {
    pub(super) fn new(
        operator: Operator,
        folder: String,
        options: ListOptions,
        progress: ListProgress,
    ) -> Result<Self> {
        let glob = options
            .glob
            .as_deref()
            .map(SelectionGlob::new)
            .transpose()?;
        Ok(Self {
            operator,
            folder,
            options,
            glob,
            progress,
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
        let root = Directory {
            path: self.folder.clone(),
            matching: self
                .glob
                .as_ref()
                .map_or(DirectoryMatch::All, |glob| glob.match_directory("")),
        };
        if root.matching == DirectoryMatch::None {
            return Ok(());
        }
        tasks.spawn(
            self.clone()
                .list_directory(root, files.clone(), directories.clone()),
        );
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

    async fn list_directory(
        self: Arc<Self>,
        directory: Directory,
        files: mpsc::Sender<Result<SelectedFile>>,
        directories: mpsc::UnboundedSender<Directory>,
    ) -> Result<()> {
        let mut lister = self
            .operator
            .lister_with(&directory.path)
            .recursive(false)
            .limit(self.options.backend_page_size)
            .await?;
        while let Some(entry) = lister.try_next().await? {
            if entry.path() == directory.path {
                continue;
            }
            let mode = entry.metadata().mode();
            if mode.is_dir() {
                // Directory symlinks can be reported without this suffix.
                if !entry.path().ends_with('/') {
                    continue;
                }
                validate_entry(&self.folder, &entry)?;
                let matching = if directory.matching == DirectoryMatch::All {
                    DirectoryMatch::All
                } else {
                    let relative = entry
                        .path()
                        .strip_prefix(folder_prefix(&self.folder))
                        .expect("validated descendant");
                    self.glob
                        .as_ref()
                        .map_or(DirectoryMatch::All, |glob| glob.match_directory(relative))
                };
                if matching == DirectoryMatch::None {
                    continue;
                }
                // Handlers hold directories until the queue closes, so emitting
                // one before its children are listed is safe.
                if matching == DirectoryMatch::All
                    && self.options.include_directories
                    && !send(&files, entry.path(), 0, EntryKind::Directory).await
                {
                    return Ok(());
                }
                if directories
                    .send(Directory {
                        path: entry.path().to_owned(),
                        matching,
                    })
                    .is_err()
                {
                    tracing::warn!(
                        directory = entry.path(),
                        "directory queue closed; stopping listing task"
                    );
                    return Ok(());
                }
            } else {
                // OpenDAL's fs lister does not follow symlinks: links (to files,
                // directories, or nothing) and special files arrive as unknown.
                let (kind, size) = if mode.is_file() {
                    (EntryKind::File, entry.metadata().content_length())
                } else {
                    (EntryKind::Other, 0)
                };
                validate_entry(&self.folder, &entry)?;
                self.progress.record();
                if (directory.matching == DirectoryMatch::All
                    || self.glob.as_ref().is_none_or(|glob| {
                        let relative = entry
                            .path()
                            .strip_prefix(folder_prefix(&self.folder))
                            .expect("validated descendant");
                        glob.is_match(relative)
                    }))
                    && !send(&files, entry.path(), size, kind).await
                {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

/// Queue a selected entry; false means the consumer is gone.
async fn send(
    files: &mpsc::Sender<Result<SelectedFile>>,
    path: &str,
    size: u64,
    kind: EntryKind,
) -> bool {
    let file = SelectedFile {
        path: path.to_owned(),
        size,
        kind,
    };
    files.send(Ok(file)).await.is_ok()
}
