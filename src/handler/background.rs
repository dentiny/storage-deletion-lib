use std::future::Future;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use tokio::sync::{Mutex, mpsc};
use tokio::task::AbortHandle;

use crate::{Error, Handler, Result, SelectedFile};

/// Shared bounded input and completion handling for deletion workers.
pub(super) struct BackgroundQueue {
    sender: Mutex<Option<mpsc::Sender<SelectedFile>>>,
    completion: Shared<BoxFuture<'static, Result<()>>>,
    abort: AbortHandle,
}

impl BackgroundQueue {
    pub(super) fn new<F, Fut>(queue_size: usize, worker: F) -> Self
    where
        F: FnOnce(mpsc::Receiver<SelectedFile>) -> Fut,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let (sender, receiver) = mpsc::channel(queue_size);
        let task = tokio::spawn(worker(receiver));
        let abort = task.abort_handle();
        let completion = async move { task.await.map_err(Error::background_with_source)? }
            .boxed()
            .shared();
        Self {
            sender: Mutex::new(Some(sender)),
            completion,
            abort,
        }
    }
}

#[async_trait::async_trait]
impl Handler for BackgroundQueue {
    async fn handle(&self, file: &SelectedFile) -> Result<()> {
        let sender = self.sender.lock().await.clone();
        if let Some(sender) = sender {
            if sender.send(file.clone()).await.is_ok() {
                return Ok(());
            }
        }
        self.finish().await?;
        Err(Error::handler_closed())
    }

    async fn finish(&self) -> Result<()> {
        self.sender.lock().await.take();
        self.completion.clone().await
    }
}

impl Drop for BackgroundQueue {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    fn file(path: &str) -> SelectedFile {
        SelectedFile {
            path: path.to_owned(),
            size: 1,
        }
    }

    #[tokio::test]
    async fn background_progress_and_backpressure() -> Result<()> {
        let (started, started_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let queue = BackgroundQueue::new(1, move |mut receiver| async move {
            assert_eq!(receiver.recv().await.unwrap().path, "first");
            started.send(()).unwrap();
            release_rx.await.unwrap();
            let mut paths = Vec::new();
            while let Some(path) = receiver.recv().await {
                paths.push(path.path);
            }
            assert_eq!(paths, ["second", "third"]);
            Ok(())
        });
        queue.handle(&file("first")).await?;
        started_rx.await.unwrap();
        queue.handle(&file("second")).await?;
        let third = file("third");
        let pending = queue.handle(&third);
        tokio::pin!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        release.send(()).unwrap();
        pending.await?;
        queue.finish().await?;
        queue.finish().await?;
        assert!(matches!(
            queue.handle(&file("later")).await,
            Err(Error::Handler(_))
        ));
        Ok(())
    }
}
