use futures::TryStreamExt;
use globset::{GlobBuilder, GlobMatcher};
use opendal::{Lister, Operator};

use crate::Result;
use crate::path_utils::normalize_folder;
use crate::validation::{validate_entry, validate_folder};

/// Options for recursive file selection.
#[derive(Clone, Debug)]
pub struct ListOptions {
    /// Folder-relative glob. `*` matches one component; `**` includes subfolders.
    pub glob: Option<String>,
    /// Maximum matching files returned by [`FileLister::next_page`].
    pub page_size: usize,
    /// Per-request backend page-size hint; backends may cap or ignore it.
    pub backend_page_size: usize,
}

impl Default for ListOptions {
    fn default() -> Self {
        Self {
            glob: None,
            page_size: 1_000,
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
    page_size: usize,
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
            page_size: options.page_size,
        })
    }

    /// Return up to `page_size` files, or `None` at the end.
    /// Errors propagate immediately. Dropping an in-progress page call may
    /// discard files already consumed by that call.
    pub async fn next_page(&mut self) -> Result<Option<Vec<SelectedFile>>> {
        let mut page = Vec::new();
        while page.len() < self.page_size {
            let Some(file) = self.next_file().await? else {
                break;
            };
            page.push(file);
        }
        Ok((!page.is_empty()).then_some(page))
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
