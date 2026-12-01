use std::sync::Arc;

use futures::{StreamExt, TryStreamExt, stream};
use opendal::Operator;

use super::background::BackgroundQueue;
use super::stats::Stats;
use crate::{Error, Handler, HandlerSummary, Result, SelectedFile};

/// Options for S3 batch deletion.
#[derive(Clone, Debug)]
pub struct S3DeleteOptions {
    /// Number of paths per batch, from 1 to 1000.
    pub batch_size: usize,
    /// Maximum waiting paths, in addition to active batches.
    pub queue_size: usize,
    /// Maximum S3 batch requests in flight.
    pub concurrency: usize,
}

impl S3DeleteOptions {
    /// Maximum number of objects in one S3 delete batch.
    pub const MAX_BATCH_SIZE: usize = 1000;
}

impl Default for S3DeleteOptions {
    fn default() -> Self {
        Self {
            batch_size: Self::MAX_BATCH_SIZE,
            queue_size: 1024,
            concurrency: 4,
        }
    }
}

/// Collect and delete tunable batches through OpenDAL in a background task.
/// Use with an S3 operator. A single remaining path may use DeleteObject.
pub struct S3DeletionHandler {
    queue: BackgroundQueue,
    stats: Arc<Stats>,
}

impl S3DeletionHandler {
    /// Start the worker within a Tokio runtime.
    pub fn new(operator: Operator, options: S3DeleteOptions) -> Result<Self> {
        options.validate()?;
        let stats = Arc::new(Stats::new("s3_delete"));
        let worker_stats = stats.clone();
        Ok(Self {
            queue: BackgroundQueue::new(options.queue_size, move |receiver| async move {
                stream::unfold(receiver, |mut receiver| async move {
                    receiver.recv().await.map(|path| (path, receiver))
                })
                .chunks(options.batch_size)
                .map(Ok::<_, Error>)
                .try_for_each_concurrent(options.concurrency, |batch| {
                    let operator = operator.clone();
                    let stats = worker_stats.clone();
                    async move {
                        let paths: Vec<_> = batch.iter().map(|file| file.path.clone()).collect();
                        operator.delete_iter(paths).await?;
                        stats.record(&batch).await;
                        Ok(())
                    }
                })
                .await
            }),
            stats,
        })
    }
}

#[async_trait::async_trait]
impl Handler for S3DeletionHandler {
    async fn handle(&self, file: &SelectedFile) -> Result<()> {
        self.queue.handle(file).await
    }

    async fn finish(&self) -> Result<()> {
        self.queue.finish().await
    }

    /// Only fully successful batches count; failed batches may have partial effects.
    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}
