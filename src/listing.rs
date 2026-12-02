use opendal::Operator;

use crate::path_utils::{folder_prefix, normalize_folder};
use crate::validation::validate_folder;
use crate::{DEFAULT_PROGRESS_INTERVAL, Handler, ListProgress, Result};

mod glob;
mod queue;
mod traversal;

pub use queue::FileQueue;

/// Options for directory-by-directory file selection.
#[derive(Clone, Debug)]
pub struct ListOptions {
    /// Folder-relative glob; `**` includes nested files.
    pub glob: Option<String>,
    /// Backend page-size hint for each directory request.
    pub backend_page_size: usize,
    /// Maximum simultaneous directory list tasks.
    pub list_concurrency: usize,
    /// Buffered files waiting for the handler; a full queue pauses producers.
    /// This bounds memory independently of directory-task concurrency.
    pub queue_size: usize,
    /// Files examined between progress logs; must be positive.
    pub progress_interval: u64,
    /// Also emit directories below the folder whose whole subtree is selected,
    /// so deletion handlers can remove them after their contents. The selected
    /// folder itself is never emitted. Defaults to false.
    pub include_directories: bool,
}

impl Default for ListOptions {
    fn default() -> Self {
        Self {
            glob: None,
            backend_page_size: 1024,
            list_concurrency: 128,
            queue_size: 1024,
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
            include_directories: false,
        }
    }
}

/// A selected entry and its size at listing time.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct SelectedFile {
    /// Folder-relative in `next_file`; operator-relative in a handler queue.
    /// Directory paths end with `/`.
    pub path: String,
    /// Bytes for regular files; zero for other kinds.
    pub size: u64,
    pub kind: EntryKind,
}

/// What a selected path refers to. Symbolic links are never followed.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize)]
pub enum EntryKind {
    /// A regular file or object. A hard link is just another file name.
    File,
    /// A directory or S3 prefix; only emitted with `include_directories`.
    Directory,
    /// A symbolic link, junction, or special file on a local filesystem.
    /// Deleting it removes the entry itself, never its target.
    Other,
}

/// Concurrent directory listing feeding a bounded file queue.
pub struct FileLister {
    folder: String,
    queue: FileQueue,
    progress: ListProgress,
}

impl FileLister {
    pub async fn new(operator: Operator, folder: &str, options: ListOptions) -> Result<Self> {
        validate_folder(folder)?;
        options.validate()?;
        let folder = normalize_folder(folder);
        let progress = ListProgress::new(options.progress_interval);
        let queue =
            traversal::Traversal::new(operator, folder.clone(), options, progress.clone())?.start();
        Ok(Self {
            folder,
            queue,
            progress,
        })
    }

    /// Keep this handle to read progress after transferring the queue.
    pub fn progress(&self) -> ListProgress {
        self.progress.clone()
    }

    /// Transfer the shared queue to a handler and wait for it to drain.
    pub async fn handle(self, handler: &dyn Handler) -> Result<()> {
        handler.handle(self.queue).await
    }

    pub fn into_queue(self) -> FileQueue {
        self.queue
    }

    /// Return a selected file with a folder-relative path.
    pub async fn next_file(&mut self) -> Result<Option<SelectedFile>> {
        let Some(mut file) = self.queue.recv().await? else {
            return Ok(None);
        };
        file.path = file
            .path
            .strip_prefix(folder_prefix(&self.folder))
            .expect("validated descendant")
            .to_owned();
        Ok(Some(file))
    }
}
