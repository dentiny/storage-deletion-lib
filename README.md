# storage-deletion-lib

Async recursive file selection, deletion, and dry-run logging for local
filesystems and S3, built on OpenDAL and Tokio. Requires Rust 1.91.

- `storage-deletion-lib` (repository root): listing and handlers.
- `storage-deletion-cli` (`cli/`): the `storage-deletion` binary.

## CLI

Install the `storage-deletion` binary from crates.io, or from a checkout:

```sh
cargo install storage-deletion-cli
cargo install --path cli
```

```sh
# Dry run (default): print selected paths to stdout.
storage-deletion fs --root /data --folder logs --filter-glob '**/*.log'
storage-deletion s3 my-bucket --folder logs --log-file /tmp/selected.txt
storage-deletion fs --root /data --folder runs --exclude-glob '{dflash2/drafts,*/keep-*}'
storage-deletion fs --root /data --folder models --folder hf-exports --folder dflash2

# Delete.
storage-deletion fs --root /data --folder logs --filter-glob '**/*.log' --dry-run=false
storage-deletion s3 my-bucket --root archive --folder logs --dry-run=false --batch-size 512
```

- `--root` (default `/`): OpenDAL root, a directory or a prefix in the bucket.
- `--folder` (required, repeatable): folder to scan, relative to the root.
  Several folders run one after another with the same options and one
  combined summary; the first error stops the rest. Globs are relative to
  each folder; `*` matches one path component, `**` any depth.
- `--exclude-glob`: folder-relative glob to skip (`{a,b}` for several). A
  matching directory (no `/**` needed) is skipped with everything below it. A
  directory that may contain excluded paths is kept, so a pattern like
  `**/*.log` keeps every directory.
- S3 uses OpenDAL's default credential discovery; `--endpoint` and `--region`
  (default `us-east-1`) support S3-compatible services.
- `--flat-s3-listing` uses one recursive pagination chain per fully selected S3
  subtree. It can reduce LIST requests for many small prefixes. Selective
  subtrees still use per-prefix listing with glob pruning.
- Tuning: `--list-concurrency` (128), `--queue-size` (1024),
  `--concurrency` (16), `--batch-size` (1000), `--progress-interval` (500).

Progress is logged to stderr at INFO. On completion, error, or Ctrl+C (exit
130) the CLI prints a summary to stderr:

```text
log: confirmed_files=4 confirmed_directories=0 total_bytes=16
```

## Library

```rust
use storage_deletion_lib::{FileLister, Handler, ListOptions, Result, S3DeleteOptions, S3DeletionHandler};

async fn delete(operator: opendal::Operator) -> Result<()> {
    let handler = S3DeletionHandler::new(operator.clone(), S3DeleteOptions {
        batch_size: 512,
        ..Default::default()
    })?;
    let files = FileLister::new(operator, "logs", ListOptions {
        filter_glob: Some("**/*.log".into()),
        ..Default::default()
    }).await?;
    handler.handle(files.into_queue()).await
}
```

`FileLister` lists each directory in its own task (`list_concurrency`) and
feeds a bounded `FileQueue` (`queue_size`), so a slow handler applies
backpressure instead of growing memory. Directories that cannot match the glob
are skipped; directories where every descendant matches skip further glob checks.
`FileLister::new_flat_s3` enables flat listing for those S3 subtrees. It tracks
their distinct directory paths to preserve directory selection and counts.

Handlers:

- `FsDeletionHandler`: concurrent deletes (default 16). Directories are removed
  after the queue closes, deepest first.
- `S3DeletionHandler`: batched deletes, up to 1000 paths per batch, 4 batches
  at a time by default.
- `LogHandler`: dry run, one path per line to a file or stdout.
- `MixedHandler`: fans each entry out to several handlers.

The first error stops a handler; completed work is not rolled back.
`handler.summary()` reports confirmed file, directory, and byte counts (sizes
come from listing metadata).

### Symlinks and directories

- Symlinks are never followed, like `rm -r`. They are listed as entries of size
  0, and deleting one removes only the link. Local directories are read
  natively because OpenDAL's `fs` operator follows links while listing.
- A directory whose whole subtree is selected (e.g. `sub/` for `sub/**`) is
  listed with a trailing `/` (`SelectedFile::is_dir`) and deleted after its
  contents. The selected folder itself is kept.

## Development

```sh
cargo test --locked --workspace
```

Tests run against a real local filesystem and a loopback
[s3s](https://github.com/s3s-project/s3s) server; no cloud credentials needed.

Publish the library before the CLI:

```sh
cargo publish -p storage-deletion-lib
cargo publish -p storage-deletion-cli
```
