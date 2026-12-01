use opendal::Operator;
use tokio::sync::Mutex;

use crate::{Handler, Result};

/// Options for S3 batch deletion.
#[derive(Clone, Debug)]
pub struct S3DeleteOptions {
    /// Number of paths per batch, from 1 to 1000.
    pub batch_size: usize,
}

impl S3DeleteOptions {
    /// Maximum number of objects in one S3 delete batch.
    pub const MAX_BATCH_SIZE: usize = 1000;
}

impl Default for S3DeleteOptions {
    fn default() -> Self {
        Self {
            batch_size: Self::MAX_BATCH_SIZE,
        }
    }
}

/// Collect paths into tunable batches and delete them through OpenDAL.
/// Use with an S3 operator. A single remaining path may use DeleteObject.
pub struct S3DeletionHandler {
    operator: Operator,
    batch_size: usize,
    pending: Mutex<Vec<String>>,
}

impl S3DeletionHandler {
    pub fn new(operator: Operator, options: S3DeleteOptions) -> Result<Self> {
        options.validate()?;
        Ok(Self {
            operator,
            batch_size: options.batch_size,
            pending: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait::async_trait]
impl Handler for S3DeletionHandler {
    async fn handle(&self, path: &str) -> Result<()> {
        let batch = {
            let mut pending = self.pending.lock().await;
            pending.push(path.to_owned());
            if pending.len() < self.batch_size {
                return Ok(());
            }
            std::mem::take(&mut *pending)
        };
        self.operator.delete_iter(batch).await?;
        Ok(())
    }

    async fn finish(&self) -> Result<()> {
        let batch = std::mem::take(&mut *self.pending.lock().await);
        if !batch.is_empty() {
            self.operator.delete_iter(batch).await?;
        }
        Ok(())
    }
}
