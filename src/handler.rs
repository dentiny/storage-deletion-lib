//! Operations applied to selected files.

use std::path::Path;

use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

use crate::Result;

mod fs;
mod s3;

pub use fs::{FsDeleteOptions, FsDeletionHandler};
pub use s3::{S3DeleteOptions, S3DeletionHandler};

/// An operation on a file path relative to the OpenDAL operator's root.
/// Implementations may be called concurrently for different files.
#[async_trait::async_trait]
pub trait Handler: Send + Sync {
    /// Accept a path. Buffered handlers may defer the operation until `finish`.
    async fn handle(&self, path: &str) -> Result<()>;

    /// Complete accepted operations. Call after all `handle` calls have ended.
    async fn finish(&self) -> Result<()> {
        Ok(())
    }
}

/// Write JSON-encoded paths, one per line, to a local file for dry runs.
/// Paths include the selected folder. Concurrent calls have no defined order.
pub struct LogHandler {
    file: Mutex<File>,
}

impl LogHandler {
    /// Create or truncate the output file. Keep it outside the selected folder.
    pub async fn new(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            file: Mutex::new(File::create(path).await?),
        })
    }
}

#[async_trait::async_trait]
impl Handler for LogHandler {
    async fn handle(&self, path: &str) -> Result<()> {
        let mut line = serde_json::to_vec(path)?;
        line.push(b'\n');
        let mut file = self.file.lock().await;
        file.write_all(&line).await?;
        file.flush().await?;
        Ok(())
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
    async fn handle(&self, path: &str) -> Result<()> {
        for handler in &self.handlers {
            handler.handle(path).await?;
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
}
