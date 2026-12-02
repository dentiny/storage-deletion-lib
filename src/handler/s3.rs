use opendal::Operator;

use super::phased::{self, Phases, Remove};
use super::stats::Stats;
use crate::{DEFAULT_PROGRESS_INTERVAL, FileQueue, Handler, HandlerSummary, Result, SelectedFile};

#[derive(Clone, Debug)]
pub struct S3DeleteOptions {
    pub batch_size: usize,
    pub concurrency: usize,
    /// Confirmed deletions between progress logs; must be positive.
    pub progress_interval: u64,
}

impl S3DeleteOptions {
    pub const MAX_BATCH_SIZE: usize = 1000;
}

impl Default for S3DeleteOptions {
    fn default() -> Self {
        Self {
            batch_size: Self::MAX_BATCH_SIZE,
            concurrency: 4,
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
        }
    }
}

/// Group queued files into S3 batches; queue EOF flushes the final partial batch.
pub struct S3DeletionHandler {
    operator: Operator,
    options: S3DeleteOptions,
    stats: Stats,
}

impl S3DeletionHandler {
    pub fn new(operator: Operator, options: S3DeleteOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            operator,
            options,
            stats: Stats::new("s3_delete"),
        })
    }
}

#[async_trait::async_trait]
impl Remove for S3DeletionHandler {
    /// Directory entries delete `prefix/` marker objects, if any exist.
    async fn remove(&self, batch: &[SelectedFile]) -> Result<()> {
        let paths: Vec<_> = batch.iter().map(|file| file.path.clone()).collect();
        Ok(self.operator.delete_iter(paths).await?)
    }
}

#[async_trait::async_trait]
impl Handler for S3DeletionHandler {
    async fn handle(&self, files: FileQueue) -> Result<()> {
        let phases = Phases {
            batch_size: self.options.batch_size,
            concurrency: self.options.concurrency,
            progress_interval: self.options.progress_interval,
        };
        phased::delete(files, self, &phases, &self.stats).await
    }

    /// Only fully successful batches count; failed batches may have partial effects.
    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}
