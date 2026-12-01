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

    pub(super) async fn record(&self, files: &[SelectedFile]) {
        let mut summary = self.0.lock().await;
        summary.files += files.len() as u64;
        summary.total_bytes += files.iter().map(|file| file.size).sum::<u64>();
    }

    pub(super) async fn summary(&self) -> HandlerSummary {
        self.0.lock().await.clone()
    }
}
