//! Errors returned by file selection and handler operations.

use thiserror::Error as ThisError;

use crate::error_struct::{ErrorStatus, ErrorStruct};

/// Errors from validating selection, accessing storage, or logging paths.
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
    /// A backend failed while accessing storage.
    #[error(transparent)]
    Storage(ErrorStruct),
    /// A backend returned a path that is unsafe to traverse or select.
    #[error(transparent)]
    UnexpectedEntry(ErrorStruct),
    /// A local log file could not be opened or written.
    #[error(transparent)]
    Io(ErrorStruct),
    /// A log entry could not be serialized.
    #[error(transparent)]
    Serialization(ErrorStruct),
    /// A deletion worker failed or the queue has already been closed.
    #[error(transparent)]
    Handler(ErrorStruct),
}

/// Result type for file selection and handlers.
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
        Self::invalid_option_with_reason(name, "must be greater than zero")
    }

    #[track_caller]
    pub(crate) fn invalid_option_with_reason(name: &str, reason: &str) -> Self {
        Self::InvalidOption(ErrorStruct::new(
            format!("{name} {reason}"),
            ErrorStatus::Permanent,
        ))
    }

    #[track_caller]
    pub(crate) fn handler_closed() -> Self {
        Self::Handler(ErrorStruct::new(
            "deletion queue is closed".to_owned(),
            ErrorStatus::Permanent,
        ))
    }

    #[track_caller]
    pub(crate) fn worker_with_source(source: tokio::task::JoinError) -> Self {
        Self::Handler(
            ErrorStruct::new("deletion worker failed".to_owned(), ErrorStatus::Permanent)
                .with_source(source),
        )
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
            | Self::UnexpectedEntry(inner)
            | Self::Io(inner)
            | Self::Serialization(inner)
            | Self::Handler(inner) => inner.status,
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

impl From<std::io::Error> for Error {
    #[track_caller]
    fn from(source: std::io::Error) -> Self {
        Self::Io(
            ErrorStruct::new("local log I/O error".to_owned(), ErrorStatus::Permanent)
                .with_source(source),
        )
    }
}

impl From<serde_json::Error> for Error {
    #[track_caller]
    fn from(source: serde_json::Error) -> Self {
        Self::Serialization(
            ErrorStruct::new("invalid log entry".to_owned(), ErrorStatus::Permanent)
                .with_source(source),
        )
    }
}
