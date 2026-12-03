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
    pub filter_glob: Option<String>,
    /// Folder-relative glob to skip; use `{a,b}` for several patterns. A
    /// matching directory (with or without its trailing `/`) is skipped with
    /// everything below it.
    pub exclude_glob: Option<String>,
    /// Backend page-size hint for each directory request.
    pub backend_page_size: usize,
    /// Maximum simultaneous directory list tasks.
    pub list_concurrency: usize,
    /// Buffered files waiting for the handler; a full queue pauses producers.
    /// This bounds memory independently of directory-task concurrency.
    pub queue_size: usize,
    /// Files examined between progress logs; must be positive.
    pub progress_interval: u64,
}

impl Default for ListOptions {
    fn default() -> Self {
        Self {
            filter_glob: None,
            exclude_glob: None,
            backend_page_size: 1024,
            list_concurrency: 128,
            queue_size: 1024,
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
        }
    }
}

/// A selected entry and its size at listing time.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct SelectedFile {
    /// Folder-relative in `next_file`; operator-relative in a handler queue.
    /// Directory paths end with `/`.
    pub path: String,
    /// Bytes for regular files; zero for directories and symlinks.
    pub size: u64,
}

impl SelectedFile {
    /// A fully selected directory (or S3 prefix), removed after its contents.
    /// Symbolic links are never directories: they are deleted, not followed.
    pub fn is_dir(&self) -> bool {
        self.path.ends_with('/')
    }
}

/// Concurrent directory listing feeding a bounded file queue.
pub struct FileLister {
    folder: String,
    queue: FileQueue,
    progress: ListProgress,
}

impl FileLister {
    pub async fn new(operator: Operator, folder: &str, options: ListOptions) -> Result<Self> {
        Self::new_inner(operator, folder, options, false)
    }

    /// List fully selected S3 subtrees with one recursive listing per subtree.
    /// Partially selected subtrees still use glob pruning and per-prefix listing.
    /// This trades prefix-list requests for a single pagination chain per
    /// subtree and keeps a set of its directory paths until that chain ends.
    pub async fn new_flat_s3(
        operator: Operator,
        folder: &str,
        options: ListOptions,
    ) -> Result<Self> {
        if operator.info().scheme() != "s3" {
            return Err(crate::Error::invalid_option_with_reason(
                "flat_s3_listing",
                "requires an S3 operator",
            ));
        }
        Self::new_inner(operator, folder, options, true)
    }

    fn new_inner(
        operator: Operator,
        folder: &str,
        options: ListOptions,
        flat_s3: bool,
    ) -> Result<Self> {
        validate_folder(folder)?;
        options.validate()?;
        let folder = normalize_folder(folder);
        let progress = ListProgress::new(options.progress_interval);
        let queue = traversal::Traversal::new(
            operator,
            folder.clone(),
            options,
            progress.clone(),
            flat_s3,
        )?
        .start();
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
