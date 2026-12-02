# storage-deletion-lib

Async recursive file selection, deletion, and dry-run logging using OpenDAL and
Tokio. Requires Rust 1.91.

The workspace contains two independently publishable crates:

- `storage-deletion-lib` at the repository root: selection and handlers.
- `storage-deletion-cli` in `cli/`: the `storage-deletion` binary.

The CLI defaults to dry run, using only `LogHandler`. Paths go to stdout unless
`--log-file` is supplied. Set `--dry-run=false` to use only the FS or S3 deletion
handler. The CLI does not use `MixedHandler`. It sets `include_directories`, so
fully selected directories are removed after their contents (or listed with a
trailing `/` in a dry run).
`--root` defaults to `/` and configures OpenDAL's root: a filesystem directory
or a prefix within an S3 bucket. `--folder` is required and relative to that root.
Globs are relative to the selected folder. Discovered subdirectories retain
that same base when matching paths.

```sh
storage-deletion fs --root /data --folder logs --glob '**/*.log'
storage-deletion s3 my-bucket --folder logs --log-file /tmp/selected.txt
storage-deletion s3 my-bucket --root archive --folder logs --glob '**/*.log'
storage-deletion fs --root /data --folder logs --glob '**/*.log' --dry-run=false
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
use storage_deletion_lib::{FileLister, Handler, ListOptions, Result, S3DeleteOptions, S3DeletionHandler};

async fn delete(operator: opendal::Operator) -> Result<()> {
    let handler = S3DeletionHandler::new(operator.clone(), S3DeleteOptions {
        batch_size: 512,
        ..Default::default()
    })?;
    let files = FileLister::new(operator, "logs", ListOptions {
        glob: Some("**/*.log".into()),
        ..Default::default()
    }).await?;
    handler.handle(files.into_queue()).await
}
```

Returned paths and globs are relative to the selected folder. `None` selects all
files; `*` matches one path component and `**` includes nested files.
`backend_page_size` defaults to 1024 and is a hint for OpenDAL's backend requests.
Ordering, continuation, and path normalization follow OpenDAL.

Both backends use the same OpenDAL listing; `SelectedFile::kind` says what each
path is. Symbolic links are never followed, like `rm -r`:

- `File`: a regular file or object. Hard links are ordinary file names; deleting
  one removes that name and leaves other names and the data intact.
- `Other`: a local symlink (to a file, a directory, or nothing), or a special
  file. Deleting it removes the link itself; the target is never touched, even
  inside the folder or for link cycles.
- `Directory`: only emitted with `ListOptions::include_directories`, and only for
  directories below the folder whose whole subtree is selected (`All`). The
  selected folder itself is kept. On S3 this removes `prefix/` marker objects.

Each directory is listed non-recursively in its own Tokio task. Discovered
subdirectories are dispatched as task slots become available. `list_concurrency`
defaults to 128; `queue_size` defaults to 1024 and bounds files waiting for the
handler. Both are tunable and must be positive. Directory discovery uses a
separate pending-path queue so file backpressure cannot deadlock task dispatch.
One compiled glob automaton filters files and checks directory prefixes at every
depth. A directory is skipped only when its folder-relative path, including the
trailing `/`, reaches a dead state: no descendant can then match. The DFA is
minimized once; a state that accepts end of input and loops to itself for every
byte proves that every possible suffix matches. That directory and its
descendants inherit `All` and bypass further glob checks.
For example, `*w3*/**` selects every descendant of `3w3w/`, whereas
`*w3*/**/*.txt` still requires file matching. Directory listing, path validation,
and progress counting continue in either case. Other states are kept
conservatively. This uses globset's generated regex without parsing
glob strings or guessing from whether the directory itself matches. Choose
`--root` and `--folder` to limit the scan scope further.

These limits solve different problems: `list_concurrency` caps directory work
in flight; `queue_size` caps files already listed but not yet processed. A full
file queue applies backpressure instead of letting a slow handler exhaust memory.

The CLI exposes these as `--list-concurrency` and `--queue-size`, independently
of deletion `--concurrency`. Ensure the process file-descriptor limit has room
for the chosen directory concurrency, or use a lower list concurrency.

Handlers consume one `FileQueue` containing operator-relative paths and sizes:

- `S3DeletionHandler`: tunable `batch_size`, default 1000, valid from 1 to
  `S3DeleteOptions::MAX_BATCH_SIZE`. Processes up to `concurrency` batches at
  once (default 4); queue EOF flushes the final partial batch.
- `FsDeletionHandler`: individual unlinks with tunable `concurrency` (default 16),
  using the `fs` operator's root. It does not use OpenDAL's delete, which
  follows symlinks.

Both deletion handlers run in the same two phases: non-directory entries are
deleted while listing continues; directories are held until the queue closes,
then removed deepest first, one level at a time. A directory is removed only if
empty; already-missing paths count as deleted.
- `LogHandler::new("/tmp/selected.txt").await?`: dry run, writing raw paths one
  per line through `tokio::fs`. Creates or truncates the file; keep it outside
  the selected folder.
- `MixedHandler::new(vec![Box::new(logger), Box::new(deletion)])`: fans each file
  out to bounded child queues in vector order; children consume independently.

`handler.handle(files.into_queue()).await` waits for queue consumption and all
handler work. `files.handle(&handler).await` is equivalent. Queue closure means
all directory tasks are done; there is no separate `finish()` call. Dropping
the queue cancels outstanding list tasks. Without `include_directories`,
directories are preserved. The first error stops the handler. Errors or
cancellation can leave partial work without rollback. Output order is unspecified.

Listing metadata supplies `SelectedFile::size` in bytes, without extra per-file
stat requests for FS or S3. After queue consumption, call
`handler.summary().await` to get file, directory, and byte counts for completed
work; symlinks count as files of size zero.
The log handler counts successful writes; deletion handlers count confirmed
successful operations. S3 counts only fully successful batches, so partial
successes from a failed batch are excluded. Sizes are listing snapshots, not
measurements of reclaimed space. `MixedHandler` reports its children separately.

The CLI prints summaries to stderr on completion, including after processing
errors, keeping stdout available for dry-run paths:

```text
log: confirmed_files=4 confirmed_directories=0 total_bytes=16
```

Listing and deletion progress use `tracing`; library callers configure their own
subscriber. The CLI logs at INFO level to stderr. `--progress-interval` controls
how many files trigger a progress message (default 500, must be positive):

```sh
storage-deletion fs --root /data --folder logs --progress-interval 1000
```

Listing counts examined files, including those rejected by the glob; pruned
directories are never examined. Deletion counts confirmed successful deletes.
The same interval applies in dry run, logging `files` as paths are written.
Both listing and deletion options expose `progress_interval` to library callers;
use `LogHandler::with_progress_interval` to configure dry-run logging.
`FileLister::progress()` returns a shared handle to read the current listing count.

On completion, processing errors, or Ctrl+C, the CLI prints `listed_files` and `deleted_files`
to stderr. Dry runs always report zero deleted files. Ctrl+C cancels processing,
prints the current confirmed counts and exits with status 130; in-flight storage
operations can have effects that were not yet acknowledged.

The library has no Cargo feature switches. FS and S3 backends
are enabled in OpenDAL. Before using HTTP storage, call
`opendal::install_default()` or supply a per-operator HTTP transport.

Integration tests cover real local FS (including symlinks, hard links, and
directory cleanup) and a loopback
[s3s](https://github.com/s3s-project/s3s) service. They check recursion, glob
selection, folder boundaries, S3 paging and batches, dry-run logs, FS queues,
and final-flush errors without cloud credentials.
The fixtures use two directory task slots and a one-file queue to cover nested
discovery with backpressure. The S3 fixture checks non-recursive delimiter
requests and independent continuation tokens for each prefix.
Local filesystem setup and cleanup use `tokio::fs`.

```sh
cargo test --locked --workspace
```
