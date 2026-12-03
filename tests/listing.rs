use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use opendal::{Operator, services};
use s3s::auth::SimpleAuth;
use s3s::dto::{
    CommonPrefix, DeleteObjectInput, DeleteObjectOutput, DeleteObjectsInput, DeleteObjectsOutput,
    ListObjectsV2Input, ListObjectsV2Output, Object,
};
use s3s::service::S3ServiceBuilder;
use s3s::{S3, S3Request, S3Response, S3Result};
use storage_deletion_lib::{
    Error, FileLister, FileQueue, FsDeleteOptions, FsDeletionHandler, Handler, ListOptions,
    LogHandler, MixedHandler, S3DeleteOptions, S3DeletionHandler, SelectedFile,
};
use tokio::{
    fs,
    net::TcpListener,
    sync::{Mutex, mpsc},
    task::{JoinHandle, JoinSet},
};

const KEYS: &[&str] = &[
    "target/a.txt",
    "target/c.json",
    "target/sub/b.txt",
    "target/sub/d.txt",
    "target/sub/deep/e.txt",
    "target/skip/ignore.json",
    "target2/skip.txt",
];

fn temp_path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "storage-deletion-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

async fn selected_files(operator: Operator) -> storage_deletion_lib::Result<FileLister> {
    FileLister::new(
        operator,
        "target",
        ListOptions {
            filter_glob: Some("**/*.txt".into()),
            backend_page_size: 1,
            list_concurrency: 2,
            queue_size: 1,
            progress_interval: 2,
            ..Default::default()
        },
    )
    .await
}

async fn logged_paths(path: &Path) -> anyhow::Result<BTreeSet<String>> {
    let log = fs::read_to_string(path).await?;
    assert_eq!(log.lines().count(), 4);
    Ok(log.lines().map(str::to_owned).collect())
}

async fn assert_glob_listing(
    operator: Operator,
    pattern: &str,
    expected: &[&str],
    examined: u64,
) -> anyhow::Result<()> {
    let mut files = FileLister::new(
        operator,
        "target",
        ListOptions {
            filter_glob: Some(pattern.into()),
            backend_page_size: 1,
            list_concurrency: 1,
            queue_size: 1,
            progress_interval: 2,
            ..Default::default()
        },
    )
    .await?;
    let progress = files.progress();
    let mut paths = BTreeSet::new();
    while let Some(file) = files.next_file().await? {
        paths.insert(file.path);
    }
    assert_eq!(
        paths,
        expected.iter().map(|path| (*path).to_owned()).collect()
    );
    assert_eq!(progress.listed_files(), examined);
    Ok(())
}

async fn assert_handlers(
    operator: Operator,
    log_path: &Path,
    deletion: Box<dyn Handler>,
) -> anyhow::Result<BTreeSet<String>> {
    let expected = [
        "target/a.txt",
        "target/sub/b.txt",
        "target/sub/d.txt",
        "target/sub/deep/e.txt",
    ]
    .map(str::to_owned)
    .into_iter()
    .collect();
    let logger = LogHandler::new(log_path).await?.with_progress_interval(2)?;
    let files = selected_files(operator.clone()).await?;
    let progress = files.progress();
    files.handle(&logger).await?;
    assert_eq!(progress.listed_files(), 6);
    let summary = logger.summary().await;
    assert_eq!((summary[0].files, summary[0].total_bytes), (4, 16));
    assert_eq!(logged_paths(log_path).await?, expected);

    // A dry run must leave the selected files available to next_file().
    let mut files = selected_files(operator.clone()).await?;
    let mut remaining = BTreeSet::new();
    while let Some(file) = files.next_file().await? {
        assert_eq!(file.size, 4);
        assert!(remaining.insert(format!("target/{}", file.path)));
    }
    assert_eq!(remaining, expected);
    drop(logger);

    let handler = MixedHandler::new(vec![Box::new(LogHandler::new(log_path).await?), deletion]);
    selected_files(operator).await?.handle(&handler).await?;
    let summaries = handler.summary().await;
    assert_eq!(summaries.len(), 2);
    for summary in summaries {
        assert_eq!((summary.files, summary.total_bytes), (4, 16));
    }
    assert_eq!(logged_paths(log_path).await?, expected);
    Ok(expected)
}

#[tokio::test]
async fn local_fs_listing_and_handlers() -> anyhow::Result<()> {
    let root = temp_path();
    for key in KEYS {
        let path = root.join(key);
        fs::create_dir_all(path.parent().unwrap()).await?;
        fs::write(path, b"data").await?;
    }
    let builder = services::Fs::default().root(root.to_str().unwrap());
    let operator = tokio::task::spawn_blocking(move || Operator::new(builder)).await??;
    assert_glob_listing(
        operator.clone(),
        "sub/*.txt",
        &["sub/b.txt", "sub/d.txt"],
        4,
    )
    .await?;
    assert_glob_listing(
        operator.clone(),
        "sub/**",
        &[
            "sub/",
            "sub/b.txt",
            "sub/d.txt",
            "sub/deep/",
            "sub/deep/e.txt",
        ],
        5,
    )
    .await?;
    let failed = FsDeletionHandler::new(operator.clone(), FsDeleteOptions::default())?;
    let (sender, receiver) = mpsc::channel(1);
    sender
        .send(Ok(SelectedFile {
            path: "target".to_owned(),
            size: 0,
        }))
        .await?;
    drop(sender);
    assert!(matches!(
        failed.handle(FileQueue::from_receiver(receiver)).await,
        Err(Error::Io(_))
    ));
    assert_eq!(failed.summary().await[0].files, 0);

    let deleted = assert_handlers(
        operator.clone(),
        &root.join("dry-run.txt"),
        Box::new(FsDeletionHandler::new(
            operator,
            FsDeleteOptions {
                concurrency: 2,
                progress_interval: 2,
            },
        )?),
    )
    .await?;
    for key in KEYS {
        assert_eq!(
            fs::try_exists(root.join(key)).await?,
            !deleted.contains(*key),
            "{key}"
        );
    }
    assert!(fs::try_exists(root.join("target/sub/deep")).await?);
    fs::remove_dir_all(root).await?;
    Ok(())
}

/// List a fixed snapshot and record each S3 delete request's keys.
struct S3Fixture {
    deleted: Arc<Mutex<Vec<Vec<String>>>>,
    listed: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl S3 for S3Fixture {
    async fn list_objects_v2(
        &self,
        request: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        let input = request.input;
        let prefix = input.prefix.as_deref().unwrap();
        self.listed.lock().await.push(prefix.to_owned());
        assert!(prefix.starts_with("target/"));
        assert_eq!(input.max_keys, Some(1));
        let hierarchical = input.delimiter.as_deref() == Some("/");
        assert!(hierarchical || input.delimiter.is_none());
        let index: usize = input
            .continuation_token
            .as_deref()
            .map_or(0, |token| token.parse().unwrap());
        let keys: BTreeSet<_> = KEYS
            .iter()
            .chain(["target/", "target/sub/"].iter())
            .filter_map(|key| {
                let relative = key.strip_prefix(prefix)?;
                if hierarchical && let Some((directory, _)) = relative.split_once('/') {
                    Some(format!("{prefix}{directory}/"))
                } else {
                    Some(key.to_string())
                }
            })
            .collect();
        let keys: Vec<_> = keys.into_iter().collect();
        let next = (index + 1 < keys.len()).then(|| (index + 1).to_string());
        let key = &keys[index];
        let directory = hierarchical && key != prefix && key.ends_with('/');
        Ok(S3Response::new(ListObjectsV2Output {
            common_prefixes: directory.then(|| {
                vec![CommonPrefix {
                    prefix: Some(key.clone()),
                }]
            }),
            contents: (!directory).then(|| {
                vec![Object {
                    key: Some(key.clone()),
                    size: Some(4),
                    last_modified: Some(UNIX_EPOCH.into()),
                    ..Default::default()
                }]
            }),
            is_truncated: Some(next.is_some()),
            next_continuation_token: next,
            ..Default::default()
        }))
    }

    async fn delete_object(
        &self,
        request: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        self.deleted.lock().await.push(vec![request.input.key]);
        Ok(S3Response::new(DeleteObjectOutput::default()))
    }

    async fn delete_objects(
        &self,
        request: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        assert_eq!(request.input.delete.quiet, Some(true));
        self.deleted.lock().await.push(
            request
                .input
                .delete
                .objects
                .into_iter()
                .map(|object| object.key)
                .collect(),
        );
        Ok(S3Response::new(DeleteObjectsOutput::default()))
    }
}

struct Server(JoinHandle<()>);
impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[tokio::test]
async fn s3_listing_and_handlers() -> anyhow::Result<()> {
    opendal::install_default();
    let deleted = Arc::new(Mutex::new(Vec::new()));
    let listed = Arc::new(Mutex::new(Vec::new()));
    let mut builder = S3ServiceBuilder::new(S3Fixture {
        deleted: deleted.clone(),
        listed: listed.clone(),
    });
    builder.set_auth(SimpleAuth::from_single(
        "test-access-key",
        "test-secret-key",
    ));
    let service = builder.build().into_shared();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let _server = Server(tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            connections.spawn(
                Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(socket), service.clone())
                    .into_owned(),
            );
        }
    }));
    let operator = Operator::new(
        services::S3::default()
            .bucket("test-bucket")
            .endpoint(&endpoint)
            .region("us-east-1")
            .access_key_id("test-access-key")
            .secret_access_key("test-secret-key")
            .disable_config_load()
            .disable_ec2_metadata(),
    )?;
    assert_glob_listing(
        operator.clone(),
        "sub/*.txt",
        &["sub/b.txt", "sub/d.txt"],
        4,
    )
    .await?;
    assert_eq!(
        listed.lock().await.iter().cloned().collect::<BTreeSet<_>>(),
        ["target/", "target/sub/"]
            .map(str::to_owned)
            .into_iter()
            .collect()
    );
    listed.lock().await.clear();
    assert_glob_listing(
        operator.clone(),
        "sub/**",
        &[
            "sub/",
            "sub/b.txt",
            "sub/d.txt",
            "sub/deep/",
            "sub/deep/e.txt",
        ],
        5,
    )
    .await?;
    let hierarchical = listed.lock().await.len();
    listed.lock().await.clear();
    let mut files = FileLister::new_flat_s3(
        operator.clone(),
        "target",
        ListOptions {
            filter_glob: Some("sub/**".into()),
            backend_page_size: 1,
            queue_size: 1,
            ..Default::default()
        },
    )
    .await?;
    let mut flat = Vec::new();
    while let Some(file) = files.next_file().await? {
        flat.push((file.path, file.size));
    }
    flat.sort();
    let flat: Vec<_> = flat
        .iter()
        .map(|(path, size)| (path.as_str(), *size))
        .collect();
    assert_eq!(
        flat,
        [
            ("sub/", 0),
            ("sub/b.txt", 4),
            ("sub/d.txt", 4),
            ("sub/deep/", 0),
            ("sub/deep/e.txt", 4)
        ]
    );
    assert_eq!(files.progress().listed_files(), 5);
    let flat_requests = listed.lock().await.clone();
    assert!(flat_requests.len() < hierarchical);
    assert_eq!(
        flat_requests.into_iter().collect::<BTreeSet<_>>(),
        ["target/", "target/sub/"]
            .map(str::to_owned)
            .into_iter()
            .collect()
    );
    listed.lock().await.clear();
    assert_glob_listing(
        operator.clone(),
        "**",
        &[
            "a.txt",
            "c.json",
            "skip/",
            "skip/ignore.json",
            "sub/",
            "sub/b.txt",
            "sub/d.txt",
            "sub/deep/",
            "sub/deep/e.txt",
        ],
        6,
    )
    .await?;
    let mut prefixes = listed.lock().await.clone();
    prefixes.dedup();
    assert_eq!(
        prefixes,
        ["target/", "target/sub/", "target/sub/deep/", "target/skip/"]
    );
    let log_path = temp_path();
    let expected = assert_handlers(
        operator.clone(),
        &log_path,
        Box::new(S3DeletionHandler::new(
            operator,
            S3DeleteOptions {
                batch_size: 3,
                progress_interval: 2,
                ..Default::default()
            },
        )?),
    )
    .await?;
    let batches = deleted.lock().await;
    let mut sizes: Vec<_> = batches.iter().map(Vec::len).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [1, 3]);
    assert_eq!(
        batches.iter().flatten().cloned().collect::<BTreeSet<_>>(),
        expected
    );
    fs::remove_file(log_path).await?;
    Ok(())
}
