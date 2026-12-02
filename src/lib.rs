//! Async recursive file selection with OpenDAL and Tokio.
//!
//! Open a [`FileLister`] and consume matching folder-relative paths with
//! [`FileLister::next_file`], or process them concurrently with
//! [`FileLister::handle`] and a [`Handler`].

mod error;
mod error_struct;
mod handler;
mod listing;
mod path_utils;
mod progress;
mod validation;

pub use error::{Error, Result};
pub use error_struct::{ErrorStatus, ErrorStruct};
pub use handler::{
    FsDeleteOptions, FsDeletionHandler, Handler, HandlerSummary, LogHandler, MixedHandler,
    S3DeleteOptions, S3DeletionHandler,
};
pub use listing::{EntryKind, FileLister, FileQueue, ListOptions, SelectedFile};
pub use progress::{DEFAULT_PROGRESS_INTERVAL, ListProgress};
