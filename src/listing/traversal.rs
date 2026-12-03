use std::sync::Arc;

use std::io::ErrorKind;
use std::path::PathBuf;

use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use opendal::Operator;
use tokio::fs;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::{
    FileQueue, ListOptions,
    glob::{DirectoryMatch, SelectionGlob},
};
use crate::path_utils::folder_prefix;
use crate::validation::validate_entry;
use crate::{Error, ListProgress, Result, SelectedFile};

/// Owns traversal configuration, task dispatch, and file selection.
pub(super) struct Traversal {
    operator: Operator,
    folder: String,
    options: ListOptions,
    /// Matches files and checks whether directory prefixes can still match.
    filter_glob: Option<SelectionGlob>,
    /// Paths to skip; an excluded directory is skipped with its subtree.
    exclude_glob: Option<SelectionGlob>,
    progress: ListProgress,
}

struct Directory {
    path: String,
    /// Whether descendants are selected by `filter_glob`.
    matching: DirectoryMatch,
    /// Whether descendants can be excluded: `None` skips exclusion checks.
    /// Excluded directories are never listed, so this is never `All`.
    excluding: DirectoryMatch,
}

impl Traversal {
    pub(super) fn new(
        operator: Operator,
        folder: String,
        options: ListOptions,
        progress: ListProgress,
    ) -> Result<Self> {
        let filter_glob = options
            .filter_glob
            .as_deref()
            .map(SelectionGlob::new)
            .transpose()?;
        let exclude_glob = options
            .exclude_glob
            .as_deref()
            .map(SelectionGlob::new)
            .transpose()?;
        Ok(Self {
            operator,
            folder,
            options,
            filter_glob,
            exclude_glob,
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
                .filter_glob
                .as_ref()
                .map_or(DirectoryMatch::All, |filter_glob| {
                    filter_glob.match_directory("")
                }),
            excluding: self.exclusion(DirectoryMatch::Possible, ""),
        };
        if root.matching == DirectoryMatch::None || root.excluding == DirectoryMatch::All {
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
        let mut children = self.children(&directory.path).await?;
        while let Some(child) = children.try_next().await? {
            if child.path == directory.path {
                continue;
            }
            validate_entry(&self.folder, &child.path, child.is_dir)?;
            let relative = child
                .path
                .strip_prefix(folder_prefix(&self.folder))
                .expect("validated descendant");
            if child.is_dir {
                let matching = if directory.matching == DirectoryMatch::All {
                    DirectoryMatch::All
                } else {
                    self.filter_glob
                        .as_ref()
                        .map_or(DirectoryMatch::All, |filter_glob| {
                            filter_glob.match_directory(relative)
                        })
                };
                let excluding = self.exclusion(directory.excluding, relative);
                if matching == DirectoryMatch::None || excluding == DirectoryMatch::All {
                    continue;
                }
                // A fully selected directory is itself selected. Deletion
                // handlers remove it only after the queue closes.
                if matching == DirectoryMatch::All
                    && excluding == DirectoryMatch::None
                    && !send(&files, &child).await
                {
                    return Ok(());
                }
                if directories
                    .send(Directory {
                        path: child.path.clone(),
                        matching,
                        excluding,
                    })
                    .is_err()
                {
                    tracing::warn!(
                        directory = child.path,
                        "directory queue closed; stopping listing task"
                    );
                    return Ok(());
                }
            } else {
                self.progress.record();
                if (directory.matching == DirectoryMatch::All
                    || self
                        .filter_glob
                        .as_ref()
                        .is_none_or(|filter_glob| filter_glob.is_match(relative)))
                    && !self.excluded(directory.excluding, relative)
                    && !send(&files, &child).await
                {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Exclusion state of a folder-relative directory (empty for the folder
    /// itself) below a parent in state `parent`. A pattern matching the
    /// directory with or without its trailing `/` excludes the whole subtree.
    fn exclusion(&self, parent: DirectoryMatch, directory: &str) -> DirectoryMatch {
        let Some(exclude_glob) = self.exclude_glob.as_ref() else {
            return DirectoryMatch::None;
        };
        if parent == DirectoryMatch::None {
            DirectoryMatch::None
        } else if !directory.is_empty() && exclude_glob.is_match(directory.trim_end_matches('/')) {
            DirectoryMatch::All
        } else {
            exclude_glob.match_directory(directory)
        }
    }

    fn excluded(&self, parent: DirectoryMatch, file: &str) -> bool {
        parent != DirectoryMatch::None
            && self
                .exclude_glob
                .as_ref()
                .is_some_and(|exclude_glob| exclude_glob.is_match(file))
    }

    /// Children of one directory. OpenDAL's `fs` operator stats entries it
    /// cannot classify, which follows symlinks: directory links come back as
    /// directories and dangling links disappear. Local directories are
    /// therefore read natively, never following links.
    async fn children(&self, directory: &str) -> Result<BoxStream<'static, Result<Child>>> {
        let info = self.operator.info();
        if info.scheme() != "fs" {
            let lister = self
                .operator
                .lister_with(directory)
                .recursive(false)
                .limit(self.options.backend_page_size)
                .await?;
            return Ok(lister
                .map_ok(|entry| Child {
                    path: entry.path().to_owned(),
                    is_dir: entry.metadata().is_dir(),
                    size: entry.metadata().content_length(),
                })
                .map_err(Error::from)
                .boxed());
        }

        let local = PathBuf::from(info.root()).join(directory.trim_start_matches('/'));
        let read_dir = fs::read_dir(&local)
            .await
            .map_err(|error| Error::io_with_source(format!("list {local:?}"), error))?;
        let prefix = folder_prefix(directory).to_owned();
        Ok(stream::try_unfold(read_dir, move |mut read_dir| {
            let prefix = prefix.clone();
            async move {
                while let Some(entry) = read_dir
                    .next_entry()
                    .await
                    .map_err(|error| Error::io_with_source("list local directory", error))?
                {
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else {
                        return Err(Error::unexpected_entry(&prefix, &name.to_string_lossy()));
                    };
                    let path = format!("{prefix}{name}");
                    // `DirEntry::file_type` does not follow symlinks.
                    let file_type = match entry.file_type().await {
                        Ok(file_type) => file_type,
                        // Removed between readdir and stat.
                        Err(error) if error.kind() == ErrorKind::NotFound => continue,
                        Err(error) => {
                            return Err(Error::io_with_source(format!("stat {path:?}"), error));
                        }
                    };
                    let child = if file_type.is_dir() {
                        Child {
                            path: format!("{path}/"),
                            is_dir: true,
                            size: 0,
                        }
                    } else if file_type.is_file() {
                        let size = entry.metadata().await.map_or(0, |metadata| metadata.len());
                        Child {
                            path,
                            is_dir: false,
                            size,
                        }
                    } else {
                        // Symlinks and special files: the entry itself, size 0.
                        Child {
                            path,
                            is_dir: false,
                            size: 0,
                        }
                    };
                    return Ok(Some((child, read_dir)));
                }
                Ok(None)
            }
        })
        .boxed())
    }
}

/// One listed entry. Directory paths end with `/`.
struct Child {
    path: String,
    is_dir: bool,
    size: u64,
}

/// Queue a selected entry; false means the consumer is gone.
async fn send(files: &mpsc::Sender<Result<SelectedFile>>, child: &Child) -> bool {
    let file = SelectedFile {
        path: child.path.clone(),
        size: child.size,
    };
    files.send(Ok(file)).await.is_ok()
}
