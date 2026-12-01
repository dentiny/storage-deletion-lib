# storage-deletion-lib

Async recursive file selection, deletion, and dry-run logging using OpenDAL and
Tokio. Requires Rust 1.91.

The workspace contains two independently publishable crates:

- `storage-deletion-lib` at the repository root: selection and handlers.
- `storage-deletion-cli` in `cli/`: the `storage-deletion` binary.

The CLI defaults to dry run, using only `LogHandler`. Paths go to stdout unless
`--log-file` is supplied. Set `--dry-run=false` to use only the FS or S3 deletion
handler. The CLI does not use `MixedHandler`.
`--folder` is required and has no default.

```sh
storage-deletion fs /data --folder logs --glob '**/*.log'
storage-deletion s3 my-bucket --folder logs --log-file /tmp/selected.txt
storage-deletion fs /data --folder logs --glob '**/*.log' --dry-run=false
storage-deletion s3 my-bucket --folder logs --dry-run=false --batch-size 512 --queue-size 1024 --concurrency 4
```

S3 credentials use OpenDAL's default credential discovery. `--endpoint` supports
S3-compatible services, and `--region` defaults to `us-east-1`.

Publish the library first, then the CLI, which depends on its published version:

```sh
cargo publish -p storage-deletion-lib
cargo publish -p storage-deletion-cli
```

Pass a configured OpenDAL `Operator` and a folder relative to its root:

```rust
use storage_deletion_lib::{FileLister, ListOptions, Result, S3DeleteOptions, S3DeletionHandler};

async fn delete(operator: opendal::Operator) -> Result<()> {
    let handler = S3DeletionHandler::new(operator.clone(), S3DeleteOptions {
        batch_size: 512,
        ..Default::default()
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

Handlers receive operator-relative paths, including the selected folder:

- `S3DeletionHandler`: tunable `batch_size`, default 1000, valid from 1 to
  `S3DeleteOptions::MAX_BATCH_SIZE`. Background workers send up to `concurrency`
  batches at once (default 4), with a bounded `queue_size` (default 1024).
- `FsDeletionHandler`: tunable `queue_size` (default 1024) and `concurrency`
  (default 16). A background worker consumes the queue and deletes files in
  parallel. Queue capacity and concurrency must be positive for both backends.
- `LogHandler::new("/tmp/selected.txt").await?`: dry run, writing raw paths one
  per line through `tokio::fs`. Creates or truncates the file; keep it outside
  the selected folder.
- `MixedHandler::new(vec![Box::new(logger), Box::new(deletion)])`: calls handlers
  in vector order for each path; buffered I/O can finish later.

`FileLister::handle()` calls `finish()` after processing, including on errors,
to drain remaining paths and return deletion errors. Direct handler users must
call `finish()` themselves. Directories are preserved; file order is unspecified.
`handle()` only enqueues paths, waiting when the queue is full. Construct deletion
handlers inside a Tokio runtime. `finish()` closes the queue, flushes the last
partial S3 batch and waits for background work; create a new handler for another
run. Dropping a handler aborts its worker. Errors and cancellation can leave
partial work without rollback.

Listing metadata supplies `SelectedFile::size` in bytes, without extra per-file
stat requests for FS or S3. Handlers accept `&SelectedFile`, including an
operator-relative path and its listed size. After `finish()`, call
`handler.summary().await` to get file counts and total bytes for completed work.
The log handler counts successful writes; deletion handlers count confirmed
successful operations. S3 counts only fully successful batches, so partial
successes from a failed batch are excluded. Sizes are listing snapshots, not
measurements of reclaimed space. `MixedHandler` reports its children separately.

The CLI prints summaries to stderr on completion, including after processing
errors, keeping stdout available for dry-run paths:

```text
log: confirmed_files=4 total_bytes=16
```

The library has no Cargo feature switches. FS and S3 backends
are enabled in OpenDAL. Before using HTTP storage, call
`opendal::install_default()` or supply a per-operator HTTP transport.

Two integration tests cover real local FS and a loopback
[s3s](https://github.com/s3s-project/s3s) service. They check recursion, glob
selection, folder boundaries, S3 paging and batches, dry-run logs, FS queues,
and final-flush errors without cloud credentials.
One channel-based unit test checks background progress and queue backpressure.
Local filesystem setup and cleanup use `tokio::fs`.

```sh
cargo test --locked --test listing
cargo test --locked -p storage-deletion-cli
```
