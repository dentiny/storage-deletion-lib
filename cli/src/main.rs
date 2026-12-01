use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{ArgAction, Parser, ValueEnum};
use opendal::{Operator, services};
use storage_deletion_lib::{
    FileLister, FsDeleteOptions, FsDeletionHandler, Handler, ListOptions, LogHandler,
    S3DeleteOptions, S3DeletionHandler,
};
use tokio::io::AsyncWriteExt;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Backend {
    Fs,
    S3,
}

#[derive(Debug, Parser)]
#[command(
    name = "storage-deletion",
    version,
    about = "Select files; dry run is enabled by default"
)]
struct Args {
    #[arg(value_enum)]
    backend: Backend,
    /// Filesystem root directory or S3 bucket name.
    target: String,
    #[arg(long)]
    folder: String,
    #[arg(long)]
    glob: Option<String>,
    /// Set false to delete selected files.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    dry_run: bool,
    /// Dry-run output file; defaults to stdout. Keep outside the selected folder.
    #[arg(long)]
    log_file: Option<PathBuf>,
    #[arg(long, default_value_t = 1024)]
    backend_page_size: usize,
    /// Maximum listed files waiting for the handler; not file contents.
    #[arg(long, default_value_t = 1024)]
    queue_size: usize,
    /// Maximum concurrent directory-list tasks.
    #[arg(long, default_value_t = 128)]
    list_concurrency: usize,
    /// Background file or S3 batch deletion concurrency.
    #[arg(long, default_value_t = 16)]
    concurrency: usize,
    /// Paths per S3 delete batch.
    #[arg(long, default_value_t = S3DeleteOptions::MAX_BATCH_SIZE)]
    batch_size: usize,
    /// Optional S3-compatible endpoint.
    #[arg(long)]
    endpoint: Option<String>,
    #[arg(long, default_value = "us-east-1")]
    region: String,
}

impl Args {
    async fn operator(&self) -> Result<Operator> {
        match self.backend {
            Backend::Fs => {
                let root = tokio::fs::canonicalize(&self.target).await?;
                let builder = services::Fs::default().root(
                    root.to_str()
                        .context("filesystem root is not valid UTF-8")?,
                );
                Ok(tokio::task::spawn_blocking(move || Operator::new(builder)).await??)
            }
            Backend::S3 => {
                let mut builder = services::S3::default()
                    .bucket(&self.target)
                    .region(&self.region);
                if let Some(endpoint) = &self.endpoint {
                    builder = builder.endpoint(endpoint);
                }
                Ok(Operator::new(builder)?)
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    opendal::install_default();
    let operator = args.operator().await?;
    let files = FileLister::new(
        operator.clone(),
        &args.folder,
        ListOptions {
            glob: args.glob,
            backend_page_size: args.backend_page_size,
            list_concurrency: args.list_concurrency,
            queue_size: args.queue_size,
        },
    )
    .await?;
    let handler: Box<dyn Handler> = if args.dry_run {
        Box::new(match args.log_file {
            Some(path) => LogHandler::new(path).await?,
            None => LogHandler::stdout(),
        })
    } else {
        match args.backend {
            Backend::Fs => Box::new(FsDeletionHandler::new(
                operator,
                FsDeleteOptions {
                    concurrency: args.concurrency,
                },
            )?),
            Backend::S3 => Box::new(S3DeletionHandler::new(
                operator,
                S3DeleteOptions {
                    batch_size: args.batch_size,
                    concurrency: args.concurrency,
                },
            )?),
        }
    };
    let result = files.handle(handler.as_ref()).await;
    let mut stderr = tokio::io::stderr();
    for summary in handler.summary().await {
        stderr
            .write_all(
                format!(
                    "{}: confirmed_files={} total_bytes={}\n",
                    summary.handler, summary.files, summary.total_bytes
                )
                .as_bytes(),
            )
            .await?;
    }
    stderr.flush().await?;
    result?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_dry_run() {
        assert!(
            Args::try_parse_from(["storage-deletion", "fs", "/tmp", "--folder", "logs"])
                .unwrap()
                .dry_run
        );
    }

    #[test]
    fn deletion_requires_explicit_false() {
        assert!(
            !Args::try_parse_from([
                "storage-deletion",
                "s3",
                "bucket",
                "--folder",
                "logs",
                "--dry-run=false"
            ])
            .unwrap()
            .dry_run
        );
        assert!(
            Args::try_parse_from([
                "storage-deletion",
                "fs",
                "/tmp",
                "--folder",
                "logs",
                "--dry-run=invalid"
            ])
            .is_err()
        );
    }

    #[test]
    fn folder_is_required() {
        assert!(Args::try_parse_from(["storage-deletion", "fs", "/tmp"]).is_err());
    }
}
