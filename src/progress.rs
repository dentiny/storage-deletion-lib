use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// Default number of files between progress log messages.
pub const DEFAULT_PROGRESS_INTERVAL: u64 = 500;

/// Shared listing progress, available while a handler consumes the file queue.
#[derive(Clone, Debug)]
pub struct ListProgress {
    files: Arc<AtomicU64>,
    interval: u64,
}

impl ListProgress {
    pub(crate) fn new(interval: u64) -> Self {
        Self {
            files: Arc::new(AtomicU64::new(0)),
            interval,
        }
    }

    /// File entries examined, including files rejected by the selection glob.
    pub fn listed_files(&self) -> u64 {
        self.files.load(Ordering::Relaxed)
    }

    pub(crate) fn record(&self) {
        let listed_files = self.files.fetch_add(1, Ordering::Relaxed) + 1;
        if listed_files.is_multiple_of(self.interval) {
            tracing::info!(listed_files, "listing progress");
        }
    }
}
