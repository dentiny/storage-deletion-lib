//! Payload shared by every [`crate::Error`] variant.

use std::fmt;
use std::panic::Location;
use std::sync::Arc;

/// Whether retrying the underlying failed operation could succeed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorStatus {
    /// The backend reports the failed operation as retryable.
    Temporary,
    /// Invalid input, a nonretryable failure, or exhausted backend retries.
    Permanent,
}

impl fmt::Display for ErrorStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Temporary => write!(f, "temporary"),
            Self::Permanent => write!(f, "permanent"),
        }
    }
}

/// Message, retryability, source error, and the call site that produced it.
#[derive(Clone, Debug)]
pub struct ErrorStruct {
    pub message: String,
    pub status: ErrorStatus,
    /// Shared so the enclosing [`crate::Error`] remains cloneable.
    pub source: Option<Arc<anyhow::Error>>,
    pub location: Option<String>,
}

impl fmt::Display for ErrorStruct {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.status)?;
        if let Some(location) = &self.location {
            write!(f, " at {location}")?;
        }
        if let Some(source) = &self.source {
            write!(f, ", caused by: {source}")?;
        }
        Ok(())
    }
}

impl ErrorStruct {
    /// Capture the calling error site's file, line, and column.
    #[track_caller]
    pub fn new(message: String, status: ErrorStatus) -> Self {
        let location = Location::caller();
        Self {
            message,
            status,
            source: None,
            location: Some(format!(
                "{}:{}:{}",
                location.file(),
                location.line(),
                location.column()
            )),
        }
    }

    /// Attach the underlying cause.
    ///
    /// # Panics
    /// Panics if a source error has already been set.
    pub fn with_source(mut self, source: impl Into<anyhow::Error>) -> Self {
        assert!(self.source.is_none(), "the source error has been set");
        self.source = Some(Arc::new(source.into()));
        self
    }

    /// Return the original cause for concrete-type downcasting.
    pub fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_ref().map(|source| source.as_ref().as_ref())
    }
}

impl std::error::Error for ErrorStruct {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        ErrorStruct::source(self)
    }
}
