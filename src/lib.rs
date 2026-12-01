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
mod validation;

pub use error::{Error, Result};
pub use error_struct::{ErrorStatus, ErrorStruct};
pub use handler::{DeletionHandler, Handler, LogHandler, MixedHandler};
pub use listing::{FileLister, ListOptions, SelectedFile};
