use futures::{TryStreamExt, stream};
use globset::{GlobBuilder, GlobMatcher};
use opendal::{Lister, Operator};

use crate::path_utils::normalize_folder;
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
    /// Path relative to the selected folder.
    pub path: String,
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
    /// drop the handler to abort its worker, or call `finish` to drain it.
    pub async fn handle(&mut self, handler: &dyn Handler, concurrency: usize) -> Result<()> {
        validate_concurrency(concurrency)?;
        let prefix = if self.folder == "/" {
            String::new()
        } else {
            self.folder.clone()
        };
        let result = stream::try_unfold(self, |listing| async move {
            Ok(listing.next_file().await?.map(|file| (file, listing)))
        })
        .map_ok(|file| format!("{prefix}{}", file.path))
        .try_for_each_concurrent(
            concurrency,
            |path| async move { handler.handle(&path).await },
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
            let prefix = if self.folder == "/" { "" } else { &self.folder };
            let path = entry
                .path()
                .strip_prefix(prefix)
                .expect("validated descendant");
            if self.matcher.as_ref().is_none_or(|glob| glob.is_match(path)) {
                return Ok(Some(SelectedFile {
                    path: path.to_owned(),
                }));
            }
        }
    }
}
