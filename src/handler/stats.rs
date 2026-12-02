use tokio::sync::Mutex;

use crate::{EntryKind, SelectedFile};

/// Confirmed completed operations and their sizes from listing metadata.
/// Byte totals describe the listed files, not storage space reclaimed.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct HandlerSummary {
    pub handler: &'static str,
    /// Non-directory entries: files, hard-link names, and symlinks.
    pub files: u64,
    pub directories: u64,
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

    pub(super) async fn summary(&self) -> HandlerSummary {
        self.0.lock().await.clone()
    }

    /// Count completed entries, logging each time `files` crosses `interval`.
    pub(super) async fn record(&self, entries: &[SelectedFile], interval: u64) {
        let mut summary = self.0.lock().await;
        // A completed S3 batch may cross several logging boundaries.
        for entry in entries {
            if entry.kind == EntryKind::Directory {
                summary.directories += 1;
                continue;
            }
            summary.files += 1;
            summary.total_bytes += entry.size;
            if summary.files.is_multiple_of(interval) {
                tracing::info!(
                    handler = summary.handler,
                    files = summary.files,
                    total_bytes = summary.total_bytes,
                    "handler progress"
                );
            }
        }
    }
}
