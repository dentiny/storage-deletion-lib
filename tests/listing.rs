use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};

use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use opendal::{Operator, services};
use s3s::auth::SimpleAuth;
use s3s::dto::{
    DeleteObjectInput, DeleteObjectOutput, DeleteObjectsInput, DeleteObjectsOutput, DeletedObject,
    ListObjectsV2Input, ListObjectsV2Output, Object,
};
use s3s::service::S3ServiceBuilder;
use s3s::{S3, S3Request, S3Response, S3Result};
use storage_deletion_lib::{
    Error, FileLister, FsDeleteOptions, FsDeletionHandler, Handler, ListOptions, LogHandler,
    MixedHandler, S3DeleteOptions, S3DeletionHandler,
};
use tokio::{
    fs,
    net::TcpListener,
    sync::Mutex,
    task::{JoinHandle, JoinSet},
};

const KEYS: &[&str] = &[
    "target/a.txt",
    "target/c.json",
    "target/sub/b.txt",
    "target/sub/d.txt",
    "target/sub/deep/e.txt",
    "target2/skip.txt",
];

async fn assert_listing(operator: Operator) {
    let mut listing = selected_files(operator).await.unwrap();
    let mut paths = BTreeSet::new();
    while let Some(file) = listing.next_file().await.unwrap() {
        assert!(paths.insert(file.path), "duplicate file");
    }
    assert_eq!(
        paths,
        ["a.txt", "sub/b.txt", "sub/d.txt", "sub/deep/e.txt"]
            .map(str::to_owned)
            .into_iter()
            .collect()
    );
}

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
            glob: Some("**/*.txt".into()),
            backend_page_size: 1,
        },
    )
    .await
}

async fn logged_paths(path: &Path) -> anyhow::Result<BTreeSet<String>> {
    let log = fs::read_to_string(path).await?;
    let paths: Vec<String> = log
        .lines()
        .map(serde_json::from_str)
        .collect::<std::result::Result<_, _>>()?;
    assert_eq!(paths.len(), 4);
    Ok(paths.into_iter().collect())
}

async fn assert_handlers(
    operator: Operator,
    log_path: &Path,
    deletion: Box<dyn Handler>,
) -> anyhow::Result<()> {
    let logger = LogHandler::new(log_path).await?;
    let mut files = selected_files(operator.clone()).await?;
    assert!(matches!(
        files.handle(&logger, 0).await,
        Err(Error::InvalidOption(_))
    ));
    files.handle(&logger, 2).await?;
    let expected = logged_paths(log_path).await?;
    assert_eq!(
        expected,
        [
            "target/a.txt",
            "target/sub/b.txt",
            "target/sub/d.txt",
            "target/sub/deep/e.txt"
        ]
        .map(str::to_owned)
        .into_iter()
        .collect()
    );
    // Logging and rejected concurrency must not remove any files.
    assert_listing(operator.clone()).await;
    drop(logger);

    let handler = MixedHandler::new(vec![Box::new(LogHandler::new(log_path).await?), deletion]);
    selected_files(operator).await?.handle(&handler, 2).await?;
    assert_eq!(logged_paths(log_path).await?, expected);
    Ok(())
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
    let failed = FsDeletionHandler::new(operator.clone(), FsDeleteOptions::default())?;
    failed.handle("target").await?;
    assert!(matches!(failed.finish().await, Err(Error::Storage(_))));
    assert!(matches!(failed.finish().await, Err(Error::Storage(_))));
    assert_listing(operator.clone()).await;
    assert_handlers(
        operator.clone(),
        &root.join("dry-run.jsonl"),
        Box::new(FsDeletionHandler::new(
            operator.clone(),
            FsDeleteOptions {
                queue_size: 1,
                concurrency: 2,
            },
        )?),
    )
    .await?;
    for key in KEYS {
        let deleted = key.starts_with("target/") && key.ends_with(".txt");
        assert_eq!(fs::try_exists(root.join(key)).await?, !deleted, "{key}");
    }
    let mut files = FileLister::new(operator.clone(), "/", ListOptions::default()).await?;
    let handler = FsDeletionHandler::new(operator, FsDeleteOptions::default())?;
    files.handle(&handler, 1).await?;
    handler.finish().await?;
    assert!(matches!(
        handler.handle("unused").await,
        Err(Error::Handler(_))
    ));
    for key in KEYS {
        assert!(!fs::try_exists(root.join(key)).await?, "{key}");
    }
    assert!(fs::try_exists(root.join("target/sub/deep")).await?);
    fs::remove_dir_all(root).await?;
    Ok(())
}

/// List a fixed snapshot and record S3 batch and individual deletes.
struct S3Fixture {
    calls: Arc<AtomicUsize>,
    deleted: Arc<Mutex<BTreeSet<String>>>,
    batches: Arc<Mutex<Vec<usize>>>,
    fail_batch: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl S3 for S3Fixture {
    async fn list_objects_v2(
        &self,
        request: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        let input = request.input;
        assert_eq!(input.prefix.as_deref(), Some("target/"));
        assert_eq!(input.max_keys, Some(1));
        assert!(input.delimiter.as_deref().is_none_or(str::is_empty));
        self.calls.fetch_add(1, Ordering::SeqCst);
        let index: usize = input
            .continuation_token
            .as_deref()
            .map_or(0, |token| token.parse().unwrap());
        let keys: Vec<_> = KEYS
            .iter()
            .filter(|key| key.starts_with("target/"))
            .collect();
        let next = (index + 1 < keys.len()).then(|| (index + 1).to_string());
        Ok(S3Response::new(ListObjectsV2Output {
            contents: Some(vec![Object {
                key: Some(keys[index].to_string()),
                size: Some(4),
                last_modified: Some(UNIX_EPOCH.into()),
                ..Default::default()
            }]),
            is_truncated: Some(next.is_some()),
            next_continuation_token: next,
            ..Default::default()
        }))
    }

    async fn delete_object(
        &self,
        request: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        assert!(self.deleted.lock().await.insert(request.input.key));
        self.batches.lock().await.push(1);
        Ok(S3Response::new(DeleteObjectOutput::default()))
    }

    async fn delete_objects(
        &self,
        request: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        if self.fail_batch.swap(false, Ordering::SeqCst) {
            return Err(s3s::s3_error!(AccessDenied));
        }
        let objects = request.input.delete.objects;
        self.batches.lock().await.push(objects.len());
        let mut deleted = self.deleted.lock().await;
        for object in &objects {
            assert!(deleted.insert(object.key.clone()));
        }
        Ok(S3Response::new(DeleteObjectsOutput {
            deleted: Some(
                objects
                    .into_iter()
                    .map(|object| DeletedObject {
                        key: Some(object.key),
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..Default::default()
        }))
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
    let calls = Arc::new(AtomicUsize::new(0));
    let deleted = Arc::new(Mutex::new(BTreeSet::new()));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let fail_batch = Arc::new(AtomicBool::new(false));
    let mut builder = S3ServiceBuilder::new(S3Fixture {
        calls: calls.clone(),
        deleted: deleted.clone(),
        batches: batches.clone(),
        fail_batch: fail_batch.clone(),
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
    assert_listing(operator.clone()).await;
    assert!(deleted.lock().await.is_empty());
    let log_path = temp_path();
    assert_handlers(
        operator.clone(),
        &log_path,
        Box::new(S3DeletionHandler::new(
            operator.clone(),
            S3DeleteOptions { batch_size: 3 },
        )?),
    )
    .await?;
    let expected = logged_paths(&log_path).await?;
    assert_eq!(*deleted.lock().await, expected);
    assert_eq!(*batches.lock().await, [3, 1]);
    assert_eq!(calls.load(Ordering::SeqCst), 20);

    deleted.lock().await.clear();
    batches.lock().await.clear();
    let handler = S3DeletionHandler::new(operator.clone(), S3DeleteOptions { batch_size: 2 })?;
    selected_files(operator.clone())
        .await?
        .handle(&handler, 2)
        .await?;
    assert_eq!(*deleted.lock().await, expected);
    assert_eq!(*batches.lock().await, [2, 2]);

    // A final, partially filled batch must return its backend error.
    fail_batch.store(true, Ordering::SeqCst);
    let handler = S3DeletionHandler::new(operator.clone(), S3DeleteOptions { batch_size: 10 })?;
    assert!(matches!(
        selected_files(operator).await?.handle(&handler, 2).await,
        Err(Error::Storage(_))
    ));
    fs::remove_file(log_path).await?;
    Ok(())
}

#[test]
fn deletion_option_limits() {
    assert!(S3DeleteOptions { batch_size: 0 }.validate().is_err());
    assert!(S3DeleteOptions { batch_size: 1001 }.validate().is_err());
    assert!(S3DeleteOptions { batch_size: 1 }.validate().is_ok());
    assert!(S3DeleteOptions { batch_size: 1000 }.validate().is_ok());
    assert!(
        FsDeleteOptions {
            queue_size: 0,
            concurrency: 1
        }
        .validate()
        .is_err()
    );
    assert!(
        FsDeleteOptions {
            queue_size: 1,
            concurrency: 0
        }
        .validate()
        .is_err()
    );
}
