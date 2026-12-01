# storage-deletion-lib

Async recursive file selection, deletion, and dry-run logging using OpenDAL and
Tokio. Requires Rust 1.91.

Pass a configured OpenDAL `Operator` and a folder relative to its root:

```rust
use storage_deletion_lib::{FileLister, ListOptions, Result, S3DeleteOptions, S3DeletionHandler};

async fn delete(operator: opendal::Operator) -> Result<()> {
    let handler = S3DeletionHandler::new(operator.clone(), S3DeleteOptions {
        batch_size: 512,
    })?;
    let mut files = FileLister::new(operator, "logs", ListOptions {
        glob: Some("**/*.log".into()),
        ..Default::default()
    }).await?;
    files.handle(&handler, 4).await
}
```

Returned paths and globs are relative to the selected folder. `None` selects all
files; `*` matches one path component and `**` includes nested files.
`backend_page_size` defaults to 1024 and is a hint for OpenDAL's backend requests.
Ordering, continuation, path normalization, and symlink behavior follow OpenDAL.

`handle()` processes the remaining selected files with a positive concurrency
limit. It passes operator-relative paths, including the selected folder, to a
`Handler`. `next_file()` still returns folder-relative paths.

- `S3DeletionHandler::new(operator, S3DeleteOptions { batch_size: 512 })?` collects
  paths into S3 batches. `batch_size` defaults to 1000 and accepts 1 through 1000.
  Full batches can execute concurrently, bounded by `FileLister::handle`.
- `FsDeletionHandler::new(operator, FsDeleteOptions { queue_size: 1024,
  concurrency: 16 })?` uses a bounded queue with backpressure and concurrent
  individual deletes. Queue capacity and worker concurrency are independent;
  both must be positive. These values are also the defaults.
- `LogHandler::new("/tmp/selected.jsonl").await?` logs paths without deleting.
  Each line is a JSON string. The file is created or truncated; keep it outside
  the selected folder. All local log I/O uses `tokio::fs`.
- `MixedHandler::new(vec![Box::new(logger), Box::new(deletion)])` runs handlers in
  vector order for each file, such as logging before deletion.

Use only a `LogHandler` for a dry run. Concurrent file processing has no defined
order. Directories are preserved. `FileLister::handle()` calls `finish()` after
processing, including on errors, to submit the final partial S3 batch and wait
for queued FS work. Direct users of `Handler::handle()` must call `finish()`.
An FS handler closes its queue on finish; create a new one for another run.

Errors stop accepting files without rolling back completed operations. Buffered
deletions may finish after later handlers have accepted the same path; vector
order describes handler calls, not completion of deferred I/O. Cancellation can
leave partial work: drop an FS handler to abort its worker, or call `finish()`
to drain it. Backend failures, including during the final flush, are returned.

The library has no Cargo feature switches. FS and S3 backends
are enabled in OpenDAL. Before using HTTP storage, call
`opendal::install_default()` or supply a per-operator HTTP transport.

Two integration tests cover real local FS and a loopback
[s3s](https://github.com/s3s-project/s3s) service. They check recursion, glob
selection, folder boundaries, S3 backend paging, dry-run logs, tunable delete
batches, FS queues, and deletion errors without cloud credentials.
Local filesystem setup and cleanup use `tokio::fs`.

```sh
cargo test --locked --test listing
```
