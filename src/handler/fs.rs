use futures::TryStreamExt;
use opendal::Operator;

use super::stats::Stats;
use crate::{DEFAULT_PROGRESS_INTERVAL, FileQueue, Handler, HandlerSummary, Result};

#[derive(Clone, Debug)]
pub struct FsDeleteOptions {
    pub concurrency: usize,
    /// Confirmed deletions between progress logs; must be positive.
    pub progress_interval: u64,
}

impl Default for FsDeleteOptions {
    fn default() -> Self {
        Self {
            concurrency: 16,
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
        }
    }
}

/// Consume listed files through bounded concurrent filesystem deletes.
pub struct FsDeletionHandler {
    operator: Operator,
    options: FsDeleteOptions,
    stats: Stats,
}

impl FsDeletionHandler {
    pub fn new(operator: Operator, options: FsDeleteOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            operator,
            options,
            stats: Stats::new("fs_delete"),
        })
    }
}

#[async_trait::async_trait]
impl Handler for FsDeletionHandler {
    async fn handle(&self, files: FileQueue) -> Result<()> {
        files
            .into_stream()
            .try_for_each_concurrent(self.options.concurrency, |file| async move {
                self.operator.delete(&file.path).await?;
                self.stats
                    .record_deleted(std::slice::from_ref(&file), self.options.progress_interval)
                    .await;
                Ok(())
            })
            .await
    }

    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}
