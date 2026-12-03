use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use std::io::ErrorKind;
use std::path::PathBuf;

use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use opendal::Operator;
use tokio::fs;
use tokio::sync::{Notify, mpsc};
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
    flat_s3: bool,
    /// Matches files and checks whether directory prefixes can still match.
    filter_glob: Option<SelectionGlob>,
    /// Paths to skip; an excluded directory is skipped with its subtree.
    exclude_glob: Option<SelectionGlob>,
    progress: ListProgress,
}

struct Directory {
    path: String,
    /// `All` only if every descendant is selected and none is excluded.
    matching: DirectoryMatch,
}

#[derive(Default)]
struct PendingDirectories {
    items: Mutex<Vec<Directory>>,
    ready: Notify,
}

impl Traversal {
    pub(super) fn new(
        operator: Operator,
        folder: String,
        options: ListOptions,
        progress: ListProgress,
        flat_s3: bool,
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
            flat_s3,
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
        let pending = Arc::new(PendingDirectories::default());
        let mut tasks = JoinSet::new();
        let root = Directory {
            path: self.folder.clone(),
            matching: self.directory_match(""),
        };
        if root.matching == DirectoryMatch::None {
            return Ok(());
        }
        tasks.spawn(
            self.clone()
                .list_directory(root, files.clone(), pending.clone()),
        );
        loop {
            // Prefer newly discovered subtrees when a listing slot opens.
            while tasks.len() < self.options.list_concurrency {
                let Some(directory) = pending.items.lock().unwrap().pop() else {
                    break;
                };
                tasks.spawn(
                    self.clone()
                        .list_directory(directory, files.clone(), pending.clone()),
                );
            }
            if tasks.is_empty() {
                break;
            }
            tokio::select! {
                Some(result) = tasks.join_next() => {
                    result.map_err(Error::background_with_source)??;
                }
                _ = pending.ready.notified(), if tasks.len() < self.options.list_concurrency => {}
            }
        }
        Ok(())
    }

    async fn list_directory(
        self: Arc<Self>,
        directory: Directory,
        files: mpsc::Sender<Result<SelectedFile>>,
        pending: Arc<PendingDirectories>,
    ) -> Result<()> {
        if self.flat_s3 && directory.matching == DirectoryMatch::All {
            return self.list_flat(&directory.path, &files).await;
        }
        let mut children = self.children(&directory.path, false).await?;
        while let Some(child) = children.try_next().await? {
            if child.path == directory.path {
                continue;
            }
            validate_entry(&self.folder, &child.path, child.is_dir())?;
            let relative = child
                .path
                .strip_prefix(folder_prefix(&self.folder))
                .expect("validated descendant");
            if child.is_dir() {
                let matching = if directory.matching == DirectoryMatch::All {
                    DirectoryMatch::All
                } else {
                    self.directory_match(relative)
                };
                if matching == DirectoryMatch::None {
                    continue;
                }
                // A fully selected directory is itself selected. Deletion
                // handlers remove it only after the queue closes.
                if matching == DirectoryMatch::All && !send(&files, &child).await {
                    return Ok(());
                }
                pending.items.lock().unwrap().push(Directory {
                    path: child.path,
                    matching,
                });
                pending.ready.notify_one();
            } else {
                self.progress.record();
                if (directory.matching == DirectoryMatch::All || self.selects(relative))
                    && !send(&files, &child).await
                {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    async fn list_flat(
        &self,
        directory: &str,
        files: &mpsc::Sender<Result<SelectedFile>>,
    ) -> Result<()> {
        let mut entries = self.children(directory, true).await?;
        let mut seen = HashSet::new();
        let prefix = folder_prefix(directory);
        while let Some(child) = entries.try_next().await? {
            if child.path == directory && child.is_dir() {
                continue;
            }
            validate_entry(directory, &child.path, child.is_dir())?;
            let relative = &child.path[prefix.len()..];
            // A delimiter-free list returns only real keys. Reconstruct the
            // prefixes that directory-by-directory selection would emit.
            for (offset, _) in relative.match_indices('/') {
                let path = &child.path[..prefix.len() + offset + 1];
                if !seen.contains(path) {
                    let path = path.to_owned();
                    seen.insert(path.clone());
                    if !send(
                        files,
                        &Child {
                            path,
                            kind: ChildKind::Directory(0),
                        },
                    )
                    .await
                    {
                        return Ok(());
                    }
                }
            }
            if !child.is_dir() {
                self.progress.record();
                if !send(files, &child).await {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Classify a folder-relative directory (with its trailing `/`, or empty
    /// for the folder). A directory matching `exclude_glob`, with or without
    /// its `/`, is skipped. One that may contain excluded paths is never `All`,
    /// so it is not deleted as a whole.
    fn directory_match(&self, directory: &str) -> DirectoryMatch {
        let selected = self
            .filter_glob
            .as_ref()
            .map_or(DirectoryMatch::All, |filter_glob| {
                filter_glob.match_directory(directory)
            });
        let Some(exclude_glob) = &self.exclude_glob else {
            return selected;
        };
        let excluded = exclude_glob.match_directory(directory);
        if excluded == DirectoryMatch::All
            || (!directory.is_empty() && exclude_glob.is_match(directory.trim_end_matches('/')))
        {
            DirectoryMatch::None
        } else if selected == DirectoryMatch::All && excluded != DirectoryMatch::None {
            DirectoryMatch::Possible
        } else {
            selected
        }
    }

    fn selects(&self, file: &str) -> bool {
        self.filter_glob
            .as_ref()
            .is_none_or(|filter_glob| filter_glob.is_match(file))
            && !self
                .exclude_glob
                .as_ref()
                .is_some_and(|exclude_glob| exclude_glob.is_match(file))
    }

    /// Entries of one directory. OpenDAL's `fs` operator stats entries it
    /// cannot classify, which follows symlinks: directory links come back as
    /// directories and dangling links disappear. Local directories are
    /// therefore read natively, never following links.
    async fn children(
        &self,
        directory: &str,
        recursive: bool,
    ) -> Result<BoxStream<'static, Result<Child>>> {
        let info = self.operator.info();
        if info.scheme() != "fs" {
            let lister = self
                .operator
                .lister_with(directory)
                .recursive(recursive)
                .limit(self.options.backend_page_size)
                .await?;
            return Ok(lister
                .map_ok(|entry| Child {
                    path: entry.path().to_owned(),
                    kind: if entry.metadata().is_dir() {
                        ChildKind::Directory(entry.metadata().content_length())
                    } else {
                        ChildKind::KnownSize(entry.metadata().content_length())
                    },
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
                            kind: ChildKind::Directory(0),
                        }
                    } else if file_type.is_file() {
                        Child {
                            path,
                            kind: ChildKind::LocalFile(entry),
                        }
                    } else {
                        // Symlinks and special files: the entry itself, size 0.
                        Child {
                            path,
                            kind: ChildKind::KnownSize(0),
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
    kind: ChildKind,
}

enum ChildKind {
    Directory(u64),
    KnownSize(u64),
    LocalFile(fs::DirEntry),
}

impl Child {
    fn is_dir(&self) -> bool {
        matches!(self.kind, ChildKind::Directory(_))
    }
}

/// Queue a selected entry; false means the consumer is gone.
async fn send(files: &mpsc::Sender<Result<SelectedFile>>, child: &Child) -> bool {
    // Size is only needed for entries that passed selection.
    let size = match &child.kind {
        ChildKind::Directory(size) | ChildKind::KnownSize(size) => *size,
        ChildKind::LocalFile(entry) => entry.metadata().await.map_or(0, |metadata| metadata.len()),
    };
    let file = SelectedFile {
        path: child.path.clone(),
        size,
    };
    files.send(Ok(file)).await.is_ok()
}
