use futures::{TryStreamExt, stream};
use globset::{GlobBuilder, GlobMatcher};
use opendal::{Lister, Operator};

use crate::path_utils::{folder_prefix, normalize_folder};
use crate::validation::{validate_concurrency, validate_entry, validate_folder};
use crate::{Handler, Result};

/// Options for recursive file selection.
#[derive(Clone, Debug)]
pub struct ListOptions {
    /// Folder-relative glob. `*` matches one component; `**` includes subfolders.
    pub glob: Option<String>,
    /// Per-request backend page-size hint; backends may cap or ignore it.
    pub backend_page_size: usize,
}

impl Default for ListOptions {
    fn default() -> Self {
        Self {
            glob: None,
            backend_page_size: 1024,
        }
    }
}

/// A file selected beneath the requested folder.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct SelectedFile {
    /// Relative to the selected folder in listings, or the operator root
    /// when passed to a handler.
    pub path: String,
    /// File size in bytes, as reported by listing metadata.
    pub size: u64,
}

/// Incremental file selection over one OpenDAL recursive lister.
pub struct FileLister {
    folder: String,
    matcher: Option<GlobMatcher>,
    lister: Lister,
}

impl FileLister {
    /// Open a recursive listing beneath `folder`, relative to the operator root.
    /// Empty input or `/` selects the root. Folder names are literal.
    pub async fn new(operator: Operator, folder: &str, options: ListOptions) -> Result<Self> {
        validate_folder(folder)?;
        options.validate()?;
        let folder = normalize_folder(folder);
        let matcher = options
            .glob
            .as_deref()
            .map(|pattern| {
                GlobBuilder::new(pattern)
                    .literal_separator(true)
                    .backslash_escape(true)
                    .build()
                    .map(|glob| glob.compile_matcher())
            })
            .transpose()?;
        let lister = operator
            .lister_with(&folder)
            .recursive(true)
            .limit(options.backend_page_size)
            .await?;
        Ok(Self {
            folder,
            matcher,
            lister,
        })
    }

    /// Process remaining matching files with at most `concurrency` calls in flight.
    /// Handlers receive operator-relative paths, including the selected folder.
    /// Stops accepting files on error, then finishes accepted work. Completed
    /// operations are not rolled back. Cancellation may leave partial work;
    /// call `finish` to drain the handler, or drop it to abort its worker.
    pub async fn handle(&mut self, handler: &dyn Handler, concurrency: usize) -> Result<()> {
        validate_concurrency(concurrency)?;
        let prefix = folder_prefix(&self.folder).to_owned();
        let result = stream::try_unfold(self, |listing| async move {
            Ok(listing.next_file().await?.map(|file| (file, listing)))
        })
        .map_ok(|mut file| {
            file.path = format!("{prefix}{}", file.path);
            file
        })
        .try_for_each_concurrent(
            concurrency,
            |file| async move { handler.handle(&file).await },
        )
        .await;
        let finished = handler.finish().await;
        result.and(finished)
    }

    /// Return the next matching file, or `None` when listing is complete.
    pub async fn next_file(&mut self) -> Result<Option<SelectedFile>> {
        loop {
            let Some(entry) = self.lister.try_next().await? else {
                return Ok(None);
            };
            validate_entry(&self.folder, &entry)?;
            if !entry.metadata().mode().is_file() {
                continue;
            }
            let prefix = folder_prefix(&self.folder);
            let path = entry
                .path()
                .strip_prefix(prefix)
                .expect("validated descendant");
            if self.matcher.as_ref().is_none_or(|glob| glob.is_match(path)) {
                return Ok(Some(SelectedFile {
                    path: path.to_owned(),
                    size: entry.metadata().content_length(),
                }));
            }
        }
    }
}
