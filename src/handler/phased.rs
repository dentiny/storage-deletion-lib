//! Deletion shared by every backend: entries are deleted in batches while
//! listing runs, then directories are removed deepest first.

use std::cmp::Reverse;

use futures::{TryStreamExt, future, stream};

use super::stats::Stats;
use crate::{EntryKind, Error, FileQueue, Result, SelectedFile};

/// Backend-specific deletion of one batch. Missing paths count as deleted.
#[async_trait::async_trait]
pub(super) trait Remove: Send + Sync {
    async fn remove(&self, batch: &[SelectedFile]) -> Result<()>;
}

pub(super) struct Phases {
    pub batch_size: usize,
    pub concurrency: usize,
    pub progress_interval: u64,
}

/// Directories wait for queue EOF, so every listed descendant has been deleted
/// first. Levels run in order; batches within a level run concurrently.
/// The first error stops the run; completed work is not rolled back.
pub(super) async fn delete(
    files: FileQueue,
    backend: &dyn Remove,
    phases: &Phases,
    stats: &Stats,
) -> Result<()> {
    let interval = phases.progress_interval;
    let delete_batch = |batch: Vec<SelectedFile>| async move {
        backend.remove(&batch).await?;
        stats.record(&batch, interval).await;
        Ok::<_, Error>(())
    };

    let mut directories = Vec::new();
    files
        .into_stream()
        .try_filter(|file| {
            let keep = file.kind != EntryKind::Directory;
            if !keep {
                directories.push(file.clone());
            }
            future::ready(keep)
        })
        .try_chunks(phases.batch_size)
        .map_err(|error| error.1)
        .try_for_each_concurrent(phases.concurrency, delete_batch)
        .await?;

    directories.sort_unstable_by_key(|directory| Reverse(depth(&directory.path)));
    for level in directories.chunk_by(|a, b| depth(&a.path) == depth(&b.path)) {
        stream::iter(
            level
                .chunks(phases.batch_size)
                .map(|batch| Ok::<_, Error>(batch.to_vec())),
        )
        .try_for_each_concurrent(phases.concurrency, delete_batch)
        .await?;
    }
    Ok(())
}

fn depth(path: &str) -> usize {
    path.trim_end_matches('/').matches('/').count()
}
