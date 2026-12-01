use globset::{GlobBuilder, GlobMatcher};
use opendal::Operator;

use crate::path_utils::{folder_prefix, normalize_folder};
use crate::validation::validate_folder;
use crate::{Handler, Result};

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
    /// Maximum files waiting for the handler.
    pub queue_size: usize,
}

impl Default for ListOptions {
    fn default() -> Self {
        Self {
            glob: None,
            backend_page_size: 1024,
            list_concurrency: 1024,
            queue_size: 1024,
        }
    }
}

/// A selected file and its size at listing time.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct SelectedFile {
    /// Folder-relative in `next_file`; operator-relative in a handler queue.
    pub path: String,
    pub size: u64,
}

/// Concurrent directory listing feeding a bounded file queue.
pub struct FileLister {
    folder: String,
    queue: FileQueue,
}

impl FileLister {
    pub async fn new(operator: Operator, folder: &str, options: ListOptions) -> Result<Self> {
        validate_folder(folder)?;
        options.validate()?;
        if let Some(pattern) = &options.glob {
            compile_glob(pattern)?;
        }
        let folder = normalize_folder(folder);
        let queue = traversal::start(operator, folder.clone(), options);
        Ok(Self { folder, queue })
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

fn compile_glob(pattern: &str) -> Result<GlobMatcher> {
    Ok(GlobBuilder::new(pattern)
        .literal_separator(true)
        .backslash_escape(true)
        .build()?
        .compile_matcher())
}
