/// Normalize a validated folder to `/` or an operator-relative directory path.
pub(crate) fn normalize_folder(folder: &str) -> String {
    let path = folder.trim_matches('/');
    if path.is_empty() {
        "/".to_owned()
    } else {
        format!("{path}/")
    }
}
