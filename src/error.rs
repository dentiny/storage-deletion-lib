//! Errors returned by storage selection operations.

use thiserror::Error as ThisError;

use crate::error_struct::{ErrorStatus, ErrorStruct};

/// Errors from validating selection or listing storage.
#[derive(Clone, Debug, ThisError)]
pub enum Error {
    /// The folder path is invalid.
    #[error(transparent)]
    InvalidFolder(ErrorStruct),
    /// A selection option is invalid.
    #[error(transparent)]
    InvalidOption(ErrorStruct),
    /// The optional selection glob could not be compiled.
    #[error(transparent)]
    InvalidGlob(ErrorStruct),
    /// A backend failed while listing storage.
    #[error(transparent)]
    Storage(ErrorStruct),
    /// A backend returned a path that is unsafe to traverse or select.
    #[error(transparent)]
    UnexpectedEntry(ErrorStruct),
}

/// Result type for storage selection.
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    #[track_caller]
    pub(crate) fn invalid_folder(folder: &str, reason: &str) -> Self {
        Self::InvalidFolder(ErrorStruct::new(
            format!("invalid folder {folder:?}: {reason}"),
            ErrorStatus::Permanent,
        ))
    }

    #[track_caller]
    pub(crate) fn invalid_option(name: &str) -> Self {
        Self::InvalidOption(ErrorStruct::new(
            format!("{name} must be greater than zero"),
            ErrorStatus::Permanent,
        ))
    }

    #[track_caller]
    pub(crate) fn storage_with_source(message: impl Into<String>, source: opendal::Error) -> Self {
        let status = if source.is_temporary() {
            ErrorStatus::Temporary
        } else {
            ErrorStatus::Permanent
        };
        Self::Storage(ErrorStruct::new(message.into(), status).with_source(source))
    }

    #[track_caller]
    pub(crate) fn unexpected_entry(directory: &str, path: &str) -> Self {
        Self::UnexpectedEntry(ErrorStruct::new(
            format!("unexpected entry {path:?} while listing {directory:?}"),
            ErrorStatus::Permanent,
        ))
    }

    /// Retryability of the underlying failed operation. A temporary error does
    /// not imply that restarting an entire traversal is safe or duplicate-free.
    pub fn status(&self) -> ErrorStatus {
        match self {
            Self::InvalidFolder(inner)
            | Self::InvalidOption(inner)
            | Self::InvalidGlob(inner)
            | Self::Storage(inner)
            | Self::UnexpectedEntry(inner) => inner.status,
        }
    }
}

impl From<globset::Error> for Error {
    #[track_caller]
    fn from(source: globset::Error) -> Self {
        Self::InvalidGlob(
            ErrorStruct::new("invalid selection glob".to_owned(), ErrorStatus::Permanent)
                .with_source(source),
        )
    }
}

impl From<opendal::Error> for Error {
    #[track_caller]
    fn from(source: opendal::Error) -> Self {
        Self::storage_with_source("storage error", source)
    }
}
