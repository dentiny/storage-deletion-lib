# storage-deletion-lib

Async recursive file selection using OpenDAL and Tokio. Requires Rust 1.91.
Dry-run JSONL export and parallel deletion will follow in separate PRs.

Pass a configured OpenDAL `Operator` and a folder relative to its root:

```rust
use storage_deletion_lib::{FileLister, ListOptions, Result};

async fn select(operator: opendal::Operator) -> Result<()> {
    let mut files = FileLister::new(operator, "logs", ListOptions {
        glob: Some("**/*.log".into()),
        page_size: 100,
        ..Default::default()
    }).await?;
    while let Some(page) = files.next_page().await? {
        for file in page {
            println!("{}", file.path);
        }
    }
    Ok(())
}
```

Returned paths and globs are relative to the selected folder. `None` selects all
files; `*` matches one path component and `**` includes nested files.
`backend_page_size` defaults to 1024 and is a hint for OpenDAL's backend requests.
Ordering, continuation, path normalization, and symlink behavior follow OpenDAL.

`next_page()` groups matching files independently of backend pages. It propagates
listing errors immediately; cancelled or failed page calls can consume files.

The library has no Cargo feature switches. FS and S3 backends
are enabled in OpenDAL. Before using HTTP storage, call
`opendal::install_default()` or supply a per-operator HTTP transport.

Two integration tests cover real local FS and a loopback
[s3s](https://github.com/s3s-project/s3s) service. They check recursion, glob
selection, folder boundaries, and S3 backend paging without cloud credentials.
Local filesystem setup and cleanup use `tokio::fs`.

```sh
cargo test --locked --test listing
```
