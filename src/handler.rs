//! Operations applied to selected files.

use std::path::Path;

use tokio::fs::File;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;

use crate::{Result, SelectedFile};

mod background;
mod fs;
mod s3;
mod stats;

pub use fs::{FsDeleteOptions, FsDeletionHandler};
pub use s3::{S3DeleteOptions, S3DeletionHandler};
pub use stats::HandlerSummary;
use stats::Stats;

/// An operation on a file path relative to the OpenDAL operator's root.
/// Implementations may be called concurrently for different files.
#[async_trait::async_trait]
pub trait Handler: Send + Sync {
    /// Accept a file with an operator-relative path and its listed size.
    /// Buffered handlers may defer the operation until `finish`.
    async fn handle(&self, file: &SelectedFile) -> Result<()>;

    /// Complete accepted operations. Call after all `handle` calls have ended.
    async fn finish(&self) -> Result<()> {
        Ok(())
    }

    /// Completed work so far. Call after `finish` for final statistics.
    async fn summary(&self) -> Vec<HandlerSummary> {
        Vec::new()
    }
}

/// Write paths, one per line, to a local file or stdout for dry runs.
/// Paths include the selected folder. Concurrent calls have no defined order.
pub struct LogHandler {
    writer: Mutex<Box<dyn AsyncWrite + Unpin + Send>>,
    stats: Stats,
}

impl LogHandler {
    /// Create or truncate the output file. Keep it outside the selected folder.
    pub async fn new(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            writer: Mutex::new(Box::new(File::create(path).await?)),
            stats: Stats::new("log"),
        })
    }

    pub fn stdout() -> Self {
        Self {
            writer: Mutex::new(Box::new(tokio::io::stdout())),
            stats: Stats::new("log"),
        }
    }
}

#[async_trait::async_trait]
impl Handler for LogHandler {
    async fn handle(&self, file: &SelectedFile) -> Result<()> {
        let mut writer = self.writer.lock().await;
        writer
            .write_all(format!("{}\n", file.path).as_bytes())
            .await?;
        writer.flush().await?;
        self.stats.record(std::slice::from_ref(file)).await;
        Ok(())
    }

    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}

/// Apply handlers in vector order for each file, stopping on the first error.
/// Earlier operations are not rolled back if a later handler fails.
/// Buffered handlers defer I/O; vector order only orders acceptance of a path.
pub struct MixedHandler {
    handlers: Vec<Box<dyn Handler>>,
}

impl MixedHandler {
    pub fn new(handlers: Vec<Box<dyn Handler>>) -> Self {
        Self { handlers }
    }
}

#[async_trait::async_trait]
impl Handler for MixedHandler {
    async fn handle(&self, file: &SelectedFile) -> Result<()> {
        for handler in &self.handlers {
            handler.handle(file).await?;
        }
        Ok(())
    }

    async fn finish(&self) -> Result<()> {
        let mut result = Ok(());
        for handler in &self.handlers {
            let finished = handler.finish().await;
            if result.is_ok() {
                result = finished;
            }
        }
        result
    }

    /// Report children separately instead of counting each file multiple times.
    async fn summary(&self) -> Vec<HandlerSummary> {
        let mut summaries = Vec::new();
        for handler in &self.handlers {
            summaries.extend(handler.summary().await);
        }
        summaries
    }
}
