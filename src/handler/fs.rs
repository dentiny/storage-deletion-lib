use std::sync::Arc;

use futures::{StreamExt, TryStreamExt, stream};
use opendal::Operator;

use super::background::BackgroundQueue;
use super::stats::Stats;
use crate::{Error, Handler, HandlerSummary, Result, SelectedFile};

/// Options for individual filesystem deletes.
#[derive(Clone, Debug)]
pub struct FsDeleteOptions {
    /// Maximum waiting paths, in addition to active deletions.
    pub queue_size: usize,
    /// Maximum filesystem deletes in flight.
    pub concurrency: usize,
}

impl Default for FsDeleteOptions {
    fn default() -> Self {
        Self {
            queue_size: 1024,
            concurrency: 16,
        }
    }
}

/// Enqueue paths for concurrent individual deletes in a background task.
pub struct FsDeletionHandler {
    queue: BackgroundQueue,
    stats: Arc<Stats>,
}

impl FsDeletionHandler {
    /// Start the worker within a Tokio runtime.
    pub fn new(operator: Operator, options: FsDeleteOptions) -> Result<Self> {
        options.validate()?;
        let stats = Arc::new(Stats::new("fs_delete"));
        let worker_stats = stats.clone();
        Ok(Self {
            queue: BackgroundQueue::new(options.queue_size, move |receiver| async move {
                stream::unfold(receiver, |mut receiver| async move {
                    receiver.recv().await.map(|path| (path, receiver))
                })
                .map(Ok::<_, Error>)
                .try_for_each_concurrent(options.concurrency, |file| {
                    let operator = operator.clone();
                    let stats = worker_stats.clone();
                    async move {
                        operator.delete(&file.path).await?;
                        stats.record(std::slice::from_ref(&file)).await;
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
impl Handler for FsDeletionHandler {
    async fn handle(&self, file: &SelectedFile) -> Result<()> {
        self.queue.handle(file).await
    }

    async fn finish(&self) -> Result<()> {
        self.queue.finish().await
    }

    async fn summary(&self) -> Vec<HandlerSummary> {
        vec![self.stats.summary().await]
    }
}
