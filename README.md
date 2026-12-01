# storage-deletion-lib

Async recursive file selection, deletion, and dry-run logging using OpenDAL and
Tokio. Requires Rust 1.91.

Pass a configured OpenDAL `Operator` and a folder relative to its root:

```rust
use storage_deletion_lib::{DeletionHandler, FileLister, ListOptions, Result};

async fn delete(operator: opendal::Operator) -> Result<()> {
    let handler = DeletionHandler::new(operator.clone());
    let mut files = FileLister::new(operator, "logs", ListOptions {
        glob: Some("**/*.log".into()),
        ..Default::default()
    }).await?;
    files.handle(&handler, 16).await
}
```

Returned paths and globs are relative to the selected folder. `None` selects all
files; `*` matches one path component and `**` includes nested files.
`backend_page_size` defaults to 1024 and is a hint for OpenDAL's backend requests.
Ordering, continuation, path normalization, and symlink behavior follow OpenDAL.

`handle()` processes the remaining selected files with a positive concurrency
limit. It passes operator-relative paths, including the selected folder, to a
`Handler`. `next_file()` still returns folder-relative paths.

- `DeletionHandler::new(operator)` deletes each input file, leaving directories.
- `LogHandler::new("/tmp/selected.jsonl").await?` logs paths without deleting.
  Each line is a JSON string. The file is created or truncated; keep it outside
  the selected folder. All local log I/O uses `tokio::fs`.
- `MixedHandler::new(vec![Box::new(logger), Box::new(deletion)])` runs handlers in
  vector order for each file, such as logging before deletion.

Use only a `LogHandler` for a dry run. Concurrent file processing has no defined
order. The first error stops processing without rolling back completed work;
cancellation or errors can leave in-flight operations partially completed.

The library has no Cargo feature switches. FS and S3 backends
are enabled in OpenDAL. Before using HTTP storage, call
`opendal::install_default()` or supply a per-operator HTTP transport.

Two integration tests cover real local FS and a loopback
[s3s](https://github.com/s3s-project/s3s) service. They check recursion, glob
selection, folder boundaries, S3 backend paging, dry-run logs, and deletion
without cloud credentials.
Local filesystem setup and cleanup use `tokio::fs`.

```sh
cargo test --locked --test listing
```
