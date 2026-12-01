//! Validation for options, folder paths, and backend entries.

use opendal::Entry;

use crate::listing::ListOptions;
use crate::path_utils::folder_prefix;
use crate::{Error, FsDeleteOptions, Result, S3DeleteOptions};

impl S3DeleteOptions {
    pub fn validate(&self) -> Result<()> {
        if self.batch_size == 0 {
            return Err(Error::invalid_option("batch_size"));
        }
        if self.batch_size > Self::MAX_BATCH_SIZE {
            return Err(Error::invalid_option_with_reason(
                "batch_size",
                &format!("must not exceed {}", Self::MAX_BATCH_SIZE),
            ));
        }
        validate_concurrency(self.concurrency)?;
        validate_progress_interval(self.progress_interval)
    }
}

impl FsDeleteOptions {
    pub fn validate(&self) -> Result<()> {
        validate_concurrency(self.concurrency)?;
        validate_progress_interval(self.progress_interval)
    }
}

impl ListOptions {
    /// Validate numeric option limits.
    pub fn validate(&self) -> Result<()> {
        if self.backend_page_size == 0 {
            return Err(Error::invalid_option("backend_page_size"));
        }
        if self.list_concurrency == 0 {
            return Err(Error::invalid_option("list_concurrency"));
        }
        if self.queue_size == 0 {
            return Err(Error::invalid_option("queue_size"));
        }
        validate_progress_interval(self.progress_interval)
    }
}

pub(crate) fn validate_progress_interval(interval: u64) -> Result<()> {
    if interval == 0 {
        return Err(Error::invalid_option("progress_interval"));
    }
    Ok(())
}

pub(crate) fn validate_concurrency(concurrency: usize) -> Result<()> {
    if concurrency == 0 {
        return Err(Error::invalid_option("concurrency"));
    }
    Ok(())
}

fn valid_components(path: &str) -> bool {
    !path.contains(['\\', '\0']) && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

pub(crate) fn validate_folder(folder: &str) -> Result<()> {
    let path = folder.trim_matches('/');
    let reason = "expected a slash-separated path without empty, dot, or parent components, backslashes, NUL, or surrounding whitespace";
    if folder.trim() != folder {
        return Err(Error::invalid_folder(folder, reason));
    }
    if path.trim_start() != path {
        return Err(Error::invalid_folder(folder, reason));
    }
    if !path.is_empty() && !valid_components(path) {
        return Err(Error::invalid_folder(folder, reason));
    }
    Ok(())
}

pub(crate) fn validate_entry(directory: &str, entry: &Entry) -> Result<()> {
    let path = entry.path();
    if path == directory && entry.metadata().mode().is_dir() {
        return Ok(());
    }
    let prefix = folder_prefix(directory);
    let child = path.strip_prefix(prefix).unwrap_or("");
    let name = if entry.metadata().mode().is_dir() {
        child.strip_suffix('/').unwrap_or("")
    } else {
        child
    };
    if !valid_components(name) || opendal::raw::normalize_path(path) != path {
        return Err(Error::unexpected_entry(directory, path));
    }
    Ok(())
}
