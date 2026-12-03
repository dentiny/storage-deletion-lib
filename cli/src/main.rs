use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{ArgAction, Parser, ValueEnum};
use opendal::{Operator, services};
use storage_deletion_lib::{
    DEFAULT_PROGRESS_INTERVAL, FileLister, FsDeleteOptions, FsDeletionHandler, Handler,
    ListOptions, LogHandler, S3DeleteOptions, S3DeletionHandler,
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
    /// S3 bucket name; required for the S3 backend.
    #[arg(required_if_eq("backend", "s3"))]
    bucket: Option<String>,
    /// OpenDAL root: filesystem directory or prefix within the S3 bucket.
    #[arg(long, default_value = "/")]
    root: String,
    /// Directory to scan, relative to the OpenDAL root. Repeat to process
    /// several folders in order with the same options.
    #[arg(long, required = true)]
    folder: Vec<String>,
    /// Folder-relative glob selecting files; selects everything if omitted.
    #[arg(long)]
    filter_glob: Option<String>,
    /// Folder-relative glob to skip; use `{a,b}` for several patterns. A
    /// matching directory is skipped with everything below it.
    #[arg(long)]
    exclude_glob: Option<String>,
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
    /// List fully selected S3 subtrees without a delimiter.
    #[arg(long)]
    flat_s3_listing: bool,
    /// Files between listing, deletion, and dry-run progress logs.
    #[arg(long, default_value_t = DEFAULT_PROGRESS_INTERVAL, value_parser = clap::value_parser!(u64).range(1..))]
    progress_interval: u64,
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
                anyhow::ensure!(self.bucket.is_none(), "use --root for filesystem paths");
                let root = tokio::fs::canonicalize(&self.root).await?;
                let builder = services::Fs::default().root(
                    root.to_str()
                        .context("filesystem root is not valid UTF-8")?,
                );
                Ok(tokio::task::spawn_blocking(move || Operator::new(builder)).await??)
            }
            Backend::S3 => {
                let mut builder = services::S3::default()
                    .bucket(self.bucket.as_deref().context("S3 bucket is required")?)
                    .root(&self.root)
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
async fn main() -> Result<ExitCode> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_writer(std::io::stderr)
        .init();
    opendal::install_default();
    let operator = args.operator().await?;
    let options = ListOptions {
        filter_glob: args.filter_glob,
        exclude_glob: args.exclude_glob,
        backend_page_size: args.backend_page_size,
        list_concurrency: args.list_concurrency,
        queue_size: args.queue_size,
        progress_interval: args.progress_interval,
    };
    let handler: Box<dyn Handler> = if args.dry_run {
        let logger = match args.log_file {
            Some(path) => LogHandler::new(path).await?,
            None => LogHandler::stdout(),
        };
        Box::new(logger.with_progress_interval(args.progress_interval)?)
    } else {
        match args.backend {
            Backend::Fs => Box::new(FsDeletionHandler::new(
                operator.clone(),
                FsDeleteOptions {
                    concurrency: args.concurrency,
                    progress_interval: args.progress_interval,
                },
            )?),
            Backend::S3 => Box::new(S3DeletionHandler::new(
                operator.clone(),
                S3DeleteOptions {
                    batch_size: args.batch_size,
                    concurrency: args.concurrency,
                    progress_interval: args.progress_interval,
                },
            )?),
        }
    };
    // Folders run one at a time; the first error or Ctrl+C stops the rest.
    let mut listed_files = 0;
    let mut result = Ok(());
    let mut interrupted = false;
    for folder in &args.folder {
        let listing = if args.flat_s3_listing {
            FileLister::new_flat_s3(operator.clone(), folder, options.clone()).await
        } else {
            FileLister::new(operator.clone(), folder, options.clone()).await
        };
        let files = match listing {
            Ok(files) => files,
            Err(error) => {
                result = Err(error.into());
                break;
            }
        };
        let progress = files.progress();
        (result, interrupted) = tokio::select! {
            result = files.handle(handler.as_ref()) => (result.map_err(anyhow::Error::from), false),
            signal = tokio::signal::ctrl_c() => (signal.map_err(anyhow::Error::from), true),
        };
        listed_files += progress.listed_files();
        if result.is_err() || interrupted {
            break;
        }
    }
    let mut stderr = tokio::io::stderr();
    let summaries = handler.summary().await;
    let deleted_files = if args.dry_run {
        0
    } else {
        summaries.iter().map(|summary| summary.files).sum()
    };
    stderr
        .write_all(
            format!(
                "progress: listed_files={} deleted_files={} interrupted={}\n",
                listed_files, deleted_files, interrupted
            )
            .as_bytes(),
        )
        .await?;
    for summary in summaries {
        stderr
            .write_all(
                format!(
                    "{}: confirmed_files={} confirmed_directories={} total_bytes={}\n",
                    summary.handler, summary.files, summary.directories, summary.total_bytes
                )
                .as_bytes(),
            )
            .await?;
    }
    stderr.flush().await?;
    result?;
    Ok(if interrupted {
        ExitCode::from(130)
    } else {
        ExitCode::SUCCESS
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_dry_run() {
        let args = Args::try_parse_from(["storage-deletion", "fs", "--folder", "logs"]).unwrap();
        assert!(args.dry_run);
        assert_eq!(args.root, "/");
        assert_eq!(args.progress_interval, DEFAULT_PROGRESS_INTERVAL);
    }

    #[test]
    fn progress_interval_is_tunable_and_positive() {
        let parse = |interval| {
            Args::try_parse_from([
                "storage-deletion",
                "fs",
                "--folder",
                "/",
                "--progress-interval",
                interval,
            ])
        };
        assert_eq!(parse("7").unwrap().progress_interval, 7);
        assert!(parse("0").is_err());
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
                "--root",
                "/tmp",
                "--folder",
                "logs",
                "--dry-run=invalid"
            ])
            .is_err()
        );
    }

    #[test]
    fn folder_is_repeatable() {
        let args =
            Args::try_parse_from(["storage-deletion", "fs", "--folder", "a", "--folder", "b/c"])
                .unwrap();
        assert_eq!(args.folder, ["a", "b/c"]);
    }

    #[test]
    fn folder_is_required() {
        assert!(Args::try_parse_from(["storage-deletion", "fs", "--root", "/tmp"]).is_err());
    }
}
