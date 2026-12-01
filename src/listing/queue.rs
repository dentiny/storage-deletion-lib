use futures::{Stream, stream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::{Error, Result, SelectedFile};

/// Bounded output from concurrent list tasks. Paths are operator-relative.
/// Dropping the queue cancels its producer and outstanding list tasks.
pub struct FileQueue {
    receiver: mpsc::Receiver<Result<SelectedFile>>,
    producer: Option<JoinHandle<()>>,
}

impl FileQueue {
    /// Attach a caller-owned producer to a bounded file queue.
    pub fn from_receiver(receiver: mpsc::Receiver<Result<SelectedFile>>) -> Self {
        Self::new(receiver, None)
    }

    pub(crate) fn new(
        receiver: mpsc::Receiver<Result<SelectedFile>>,
        producer: Option<JoinHandle<()>>,
    ) -> Self {
        Self { receiver, producer }
    }

    pub fn capacity(&self) -> usize {
        self.receiver.max_capacity()
    }

    pub async fn recv(&mut self) -> Result<Option<SelectedFile>> {
        if let Some(file) = self.receiver.recv().await {
            return file.map(Some);
        }
        if let Some(task) = &mut self.producer {
            let result = task.await;
            self.producer = None;
            result.map_err(Error::background_with_source)?;
        }
        Ok(None)
    }

    pub fn into_stream(self) -> impl Stream<Item = Result<SelectedFile>> + Send {
        stream::try_unfold(self, |mut queue| async move {
            Ok(queue.recv().await?.map(|file| (file, queue)))
        })
    }
}

impl Drop for FileQueue {
    fn drop(&mut self) {
        if let Some(task) = &self.producer {
            task.abort();
        }
    }
}
