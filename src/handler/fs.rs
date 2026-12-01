use futures::{StreamExt, TryStreamExt, stream};
use opendal::Operator;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;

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

/// A bounded queue feeding concurrent individual deletes through an FS operator.
/// Dropping the handler aborts the worker; use `finish` to drain it first.
pub struct FsDeletionHandler {
    state: Mutex<Worker>,
}

struct Worker {
    sender: Option<mpsc::Sender<String>>,
    task: JoinHandle<Result<()>>,
    result: Option<Result<()>>,
}

impl Worker {
    async fn finish(&mut self) -> Result<()> {
        self.sender.take();
        if let Some(result) = &self.result {
            return result.clone();
        }
        let result = match (&mut self.task).await {
            Ok(result) => result,
            Err(source) => Err(Error::worker_with_source(source)),
        };
        self.result = Some(result.clone());
        result
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FsDeletionHandler {
    /// Start the worker within a Tokio runtime.
    pub fn new(operator: Operator, options: FsDeleteOptions) -> Result<Self> {
        options.validate()?;
        let (sender, receiver) = mpsc::channel::<String>(options.queue_size);
        let task = tokio::spawn(async move {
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
        });
        Ok(Self {
            state: Mutex::new(Worker {
                sender: Some(sender),
                task,
                result: None,
            }),
        })
    }
}

#[async_trait::async_trait]
impl Handler for FsDeletionHandler {
    async fn handle(&self, path: &str) -> Result<()> {
        let mut worker = self.state.lock().await;
        let Some(sender) = &worker.sender else {
            worker.finish().await?;
            return Err(Error::handler_closed());
        };
        if sender.send(path.to_owned()).await.is_err() {
            worker.finish().await?;
            return Err(Error::handler_closed());
        }
        Ok(())
    }

    async fn finish(&self) -> Result<()> {
        self.state.lock().await.finish().await
    }
}
