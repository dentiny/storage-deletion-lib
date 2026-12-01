use tokio::sync::Mutex;

use crate::SelectedFile;

/// Confirmed completed operations and their sizes from listing metadata.
/// Byte totals describe the listed files, not storage space reclaimed.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct HandlerSummary {
    pub handler: &'static str,
    pub files: u64,
    pub total_bytes: u64,
}

pub(super) struct Stats(Mutex<HandlerSummary>);

impl Stats {
    pub(super) fn new(handler: &'static str) -> Self {
        Self(Mutex::new(HandlerSummary {
            handler,
            ..Default::default()
        }))
    }

    pub(super) async fn record_logged(&self, files: &[SelectedFile], interval: u64) {
        let mut summary = self.0.lock().await;
        for file in files {
            summary.files += 1;
            summary.total_bytes += file.size;
            if summary.files.is_multiple_of(interval) {
                tracing::info!(
                    logged_files = summary.files,
                    total_bytes = summary.total_bytes,
                    "dry-run progress"
                );
            }
        }
    }

    pub(super) async fn summary(&self) -> HandlerSummary {
        self.0.lock().await.clone()
    }

    pub(super) async fn record_deleted(&self, files: &[SelectedFile], interval: u64) {
        let mut summary = self.0.lock().await;
        // A completed S3 batch may cross several logging boundaries.
        for file in files {
            summary.files += 1;
            summary.total_bytes += file.size;
            if summary.files.is_multiple_of(interval) {
                tracing::info!(
                    handler = summary.handler,
                    deleted_files = summary.files,
                    total_bytes = summary.total_bytes,
                    "deletion progress"
                );
            }
        }
    }
}
