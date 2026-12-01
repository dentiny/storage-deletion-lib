/// Normalize a validated folder to `/` or an operator-relative directory path.
pub(crate) fn normalize_folder(folder: &str) -> String {
    let path = folder.trim_matches('/');
    if path.is_empty() {
        "/".to_owned()
    } else {
        format!("{path}/")
    }
}

/// Prefix for operator-relative paths beneath a normalized folder.
pub(crate) fn folder_prefix(folder: &str) -> &str {
    if folder == "/" { "" } else { folder }
}
