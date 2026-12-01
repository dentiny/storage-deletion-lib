//! Operations applied to selected files.

use std::path::Path;

use opendal::Operator;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

use crate::Result;

/// An operation on a file path relative to the OpenDAL operator's root.
/// Implementations may be called concurrently for different files.
#[async_trait::async_trait]
pub trait Handler: Send + Sync {
    async fn handle(&self, path: &str) -> Result<()>;
}

/// Delete each input file using the supplied operator.
pub struct DeletionHandler {
    operator: Operator,
}

impl DeletionHandler {
    pub fn new(operator: Operator) -> Self {
        Self { operator }
    }
}

#[async_trait::async_trait]
impl Handler for DeletionHandler {
    async fn handle(&self, path: &str) -> Result<()> {
        self.operator.delete(path).await?;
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
}
