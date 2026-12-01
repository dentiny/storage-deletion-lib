use std::sync::Arc;

use futures::TryStreamExt;
use globset::GlobMatcher;
use opendal::Operator;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::{FileQueue, ListOptions, compile_glob};
use crate::path_utils::folder_prefix;
use crate::validation::validate_entry;
use crate::{Error, Result, SelectedFile};

struct Selection {
    folder: String,
    matcher: Option<GlobMatcher>,
    directory_matcher: Option<GlobMatcher>,
    page_size: usize,
}

pub(super) fn start(operator: Operator, folder: String, options: ListOptions) -> FileQueue {
    let (sender, receiver) = mpsc::channel(options.queue_size);
    let producer = tokio::spawn(async move {
        if let Err(error) = traverse(operator, folder, options, sender.clone()).await {
            let _ = sender.send(Err(error)).await;
        }
    });
    FileQueue::new(receiver, Some(producer))
}

async fn traverse(
    operator: Operator,
    folder: String,
    options: ListOptions,
    files: mpsc::Sender<Result<SelectedFile>>,
) -> Result<()> {
    let directory_matcher = options
        .glob
        .as_deref()
        .and_then(|pattern| pattern.split_once('/'))
        .filter(|(prefix, _)| !prefix.contains("**"))
        .and_then(|(prefix, _)| compile_glob(prefix).ok());
    let selection = Arc::new(Selection {
        folder: folder.clone(),
        matcher: options.glob.as_deref().map(compile_glob).transpose()?,
        directory_matcher,
        page_size: options.backend_page_size,
    });
    // Directory discovery is separate from the bounded file queue: workers
    // never wait for an available task slot while holding all task slots.
    let (directories, mut pending) = mpsc::unbounded_channel();
    let mut tasks = JoinSet::new();
    tasks.spawn(list_directory(
        operator.clone(),
        folder,
        selection.clone(),
        files.clone(),
        directories.clone(),
    ));
    while !tasks.is_empty() || !pending.is_empty() {
        tokio::select! {
            Some(directory) = pending.recv(), if tasks.len() < options.list_concurrency => {
                tasks.spawn(list_directory(operator.clone(), directory, selection.clone(), files.clone(), directories.clone()));
            }
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                result.map_err(Error::background_with_source)??;
            }
        }
    }
    Ok(())
}

async fn list_directory(
    operator: Operator,
    directory: String,
    selection: Arc<Selection>,
    files: mpsc::Sender<Result<SelectedFile>>,
    directories: mpsc::UnboundedSender<String>,
) -> Result<()> {
    let mut lister = operator
        .lister_with(&directory)
        .recursive(false)
        .limit(selection.page_size)
        .await?;
    while let Some(entry) = lister.try_next().await? {
        if entry.path() == directory {
            continue;
        }
        if entry.metadata().mode().is_dir() {
            // Directory symlinks can be reported without the directory suffix.
            // Keep OpenDAL's existing behavior of not descending through them.
            if !entry.path().ends_with('/') {
                continue;
            }
            validate_entry(&selection.folder, &entry)?;
            if directory == selection.folder {
                let name = entry
                    .path()
                    .strip_prefix(folder_prefix(&selection.folder))
                    .expect("validated descendant")
                    .trim_end_matches('/');
                if selection
                    .directory_matcher
                    .as_ref()
                    .is_some_and(|glob| !glob.is_match(name))
                {
                    continue;
                }
            }
            if directories.send(entry.path().to_owned()).is_err() {
                return Ok(());
            }
        } else if entry.metadata().mode().is_file() {
            validate_entry(&selection.folder, &entry)?;
            let relative = entry
                .path()
                .strip_prefix(folder_prefix(&selection.folder))
                .expect("validated descendant");
            if selection
                .matcher
                .as_ref()
                .is_none_or(|glob| glob.is_match(relative))
            {
                let file = SelectedFile {
                    path: entry.path().to_owned(),
                    size: entry.metadata().content_length(),
                };
                if files.send(Ok(file)).await.is_err() {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}
