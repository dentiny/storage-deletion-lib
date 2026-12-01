use futures::{StreamExt, TryStreamExt, stream};
use opendal::Operator;

use super::background::BackgroundQueue;
use crate::{Error, Handler, Result};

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
}

impl FsDeletionHandler {
    /// Start the worker within a Tokio runtime.
    pub fn new(operator: Operator, options: FsDeleteOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            queue: BackgroundQueue::new(options.queue_size, move |receiver| async move {
                stream::unfold(receiver, |mut receiver| async move {
                    receiver.recv().await.map(|path| (path, receiver))
                })
                .map(Ok::<_, Error>)
                .try_for_each_concurrent(options.concurrency, |path| {
                    let operator = operator.clone();
                    async move {
                        operator.delete(&path).await?;
                        Ok(())
                    }
                })
                .await
            }),
        })
    }
}

#[async_trait::async_trait]
impl Handler for FsDeletionHandler {
    async fn handle(&self, path: &str) -> Result<()> {
        self.queue.handle(path).await
    }

    async fn finish(&self) -> Result<()> {
        self.queue.finish().await
    }
}
