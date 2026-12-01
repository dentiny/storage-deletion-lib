use futures::{TryStreamExt, stream};
use opendal::Operator;
use tokio::sync::Mutex;

use crate::{Error, Handler, Result};

/// Options for individual filesystem deletes.
#[derive(Clone, Debug)]
pub struct FsDeleteOptions {
    /// Maximum buffered paths before draining the queue.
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

/// Buffer paths in a bounded queue, then delete them individually in parallel.
/// A full queue blocks new input until drained; `finish` drains the remainder.
pub struct FsDeletionHandler {
    operator: Operator,
    options: FsDeleteOptions,
    queue: Mutex<Vec<String>>,
}

impl FsDeletionHandler {
    pub fn new(operator: Operator, options: FsDeleteOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            operator,
            options,
            queue: Mutex::new(Vec::new()),
        })
    }

    async fn drain(&self, queue: &mut Vec<String>) -> Result<()> {
        stream::iter(queue.drain(..).map(Ok::<_, Error>))
            .try_for_each_concurrent(self.options.concurrency, |path| async move {
                self.operator.delete(&path).await?;
                Ok(())
            })
            .await
    }
}

#[async_trait::async_trait]
impl Handler for FsDeletionHandler {
    async fn handle(&self, path: &str) -> Result<()> {
        let mut queue = self.queue.lock().await;
        queue.push(path.to_owned());
        if queue.len() >= self.options.queue_size {
            self.drain(&mut queue).await?;
        }
        Ok(())
    }

    async fn finish(&self) -> Result<()> {
        self.drain(&mut self.queue.lock().await).await
    }
}
