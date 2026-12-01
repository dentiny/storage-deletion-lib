# storage-deletion-lib
Deletion library built on top of OpenDAL.

## Status

This repository currently contains the Rust crate and dependencies only. The
listing, optional glob selection, dry-run JSONL export, and parallel deletion
APIs will be added in follow-up PRs.

Requires Rust 1.91 or newer and a Tokio runtime. Storage operations will use
OpenDAL's async APIs; local manifest I/O will use `tokio::fs` and `tokio::io`.

## Storage features

| Feature | Backend | Enabled by default |
| --- | --- | --- |
| `fs` | Local filesystem | Yes |
| `s3` | Amazon S3 and compatible object stores | Yes |
| `gcs` | Google Cloud Storage | No |
| `azblob` | Azure Blob Storage | No |

OpenDAL default features are disabled. Object storage features explicitly enable
the reqwest transport with Rustls TLS. Tokio is the executor; the `futures`
dependency supplies stream combinators without its own executor. In-memory
storage and Tokio test macros/runtime are enabled as development dependencies.
`Cargo.lock` is committed for reproducible repository builds.

## Development

```sh
cargo fmt --all -- --check
cargo check --locked --no-default-features
cargo check --locked --all-targets --all-features
cargo test --locked --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
```
