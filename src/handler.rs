//! Operations applied to selected files.

use std::path::Path;

use tokio::fs::File;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;

use futures::future::try_join_all;
use tokio::sync::mpsc;

use crate::{DEFAULT_PROGRESS_INTERVAL, Error, FileQueue, Result};

mod fs;
mod phased;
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
    /// Consume the shared file queue until all list tasks finish.
    async fn handle(&self, files: FileQueue) -> Result<()>;

    /// Completed work so far. Call after `handle` for final statistics.
    async fn summary(&self) -> Vec<HandlerSummary> {
        Vec::new()
    }
}

/// Write paths, one per line, to a local file or stdout for dry runs.
/// Paths include the selected folder. Concurrent calls have no defined order.
pub struct LogHandler {
    writer: Mutex<Box<dyn AsyncWrite + Unpin + Send>>,
    stats: Stats,
    progress_interval: u64,
}

impl LogHandler {
    /// Create or truncate the output file. Keep it outside the selected folder.
    pub async fn new(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            writer: Mutex::new(Box::new(File::create(path).await?)),
            stats: Stats::new("log"),
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
        })
    }

    pub fn stdout() -> Self {
        Self {
            writer: Mutex::new(Box::new(tokio::io::stdout())),
            stats: Stats::new("log"),
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
        }
    }

    /// Set files between dry-run progress logs; defaults to 500, must be positive.
    pub fn with_progress_interval(mut self, interval: u64) -> Result<Self> {
        crate::validation::validate_progress_interval(interval)?;
        self.progress_interval = interval;
        Ok(self)
    }
}

#[async_trait::async_trait]
impl Handler for LogHandler {
    async fn handle(&self, mut files: FileQueue) -> Result<()> {
        let mut writer = self.writer.lock().await;
        while let Some(file) = files.recv().await? {
            writer
                .write_all(format!("{}\n", file.path).as_bytes())
                .await?;
            writer.flush().await?;
            self.stats
                .record(std::slice::from_ref(&file), self.progress_interval)
                .await;
        }
        Ok(())
    }

    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}

/// Fan out each file to bounded child queues in vector order.
/// Each child consumes independently; completed work is not rolled back.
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
    async fn handle(&self, mut files: FileQueue) -> Result<()> {
        let mut senders = Vec::new();
        let mut consumers = Vec::new();
        for handler in &self.handlers {
            let (sender, receiver) = mpsc::channel(files.capacity());
            senders.push(sender);
            consumers.push(handler.handle(FileQueue::new(receiver, None)));
        }
        let distribute = async move {
            while let Some(file) = files.recv().await? {
                for sender in &senders {
                    if sender.send(Ok(file.clone())).await.is_err() {
                        return Ok::<_, Error>(false);
                    }
                }
            }
            Ok(true)
        };
        let (complete, _) = futures::try_join!(distribute, try_join_all(consumers))?;
        if !complete {
            return Err(Error::handler_closed());
        }
        Ok(())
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
