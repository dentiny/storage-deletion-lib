//! Async recursive file selection with OpenDAL and Tokio.
//!
//! Open a [`FileLister`] and consume matching folder-relative paths with
//! [`FileLister::next_file`] or [`FileLister::next_page`].
//! Dry-run export and deletion will follow separately.

mod error;
mod error_struct;
mod listing;
mod path_utils;
mod validation;

pub use error::{Error, Result};
pub use error_struct::{ErrorStatus, ErrorStruct};
pub use listing::{FileLister, ListOptions, SelectedFile};
