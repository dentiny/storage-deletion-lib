use std::collections::BTreeSet;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};

use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use opendal::{Operator, services};
use s3s::auth::SimpleAuth;
use s3s::dto::{ListObjectsV2Input, ListObjectsV2Output, Object};
use s3s::service::S3ServiceBuilder;
use s3s::{S3, S3Request, S3Response, S3Result};
use storage_deletion_lib::{FileLister, ListOptions};
use tokio::{
    fs,
    net::TcpListener,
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
    let mut listing = FileLister::new(
        operator,
        "target",
        ListOptions {
            glob: Some("**/*.txt".into()),
            page_size: 3,
            backend_page_size: 1,
        },
    )
    .await
    .unwrap();
    let mut paths = BTreeSet::new();
    let mut sizes = Vec::new();
    while let Some(page) = listing.next_page().await.unwrap() {
        sizes.push(page.len());
        for file in page {
            assert!(paths.insert(file.path), "duplicate file");
        }
    }
    assert_eq!(sizes, [3, 1]);
    assert_eq!(
        paths,
        ["a.txt", "sub/b.txt", "sub/d.txt", "sub/deep/e.txt"]
            .map(str::to_owned)
            .into_iter()
            .collect()
    );
}

#[tokio::test]
async fn local_fs_listing() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!(
        "storage-deletion-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    for key in KEYS {
        let path = root.join(key);
        fs::create_dir_all(path.parent().unwrap()).await?;
        fs::write(path, b"data").await?;
    }
    let builder = services::Fs::default().root(root.to_str().unwrap());
    let operator = tokio::task::spawn_blocking(move || Operator::new(builder)).await??;
    assert_listing(operator).await;
    fs::remove_dir_all(root).await?;
    Ok(())
}

/// A listing-only S3 fixture serving one object per HTTP request.
struct S3Fixture(Arc<AtomicUsize>);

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
        self.0.fetch_add(1, Ordering::SeqCst);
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
}

struct Server(JoinHandle<()>);
impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[tokio::test]
async fn s3_listing() -> anyhow::Result<()> {
    opendal::install_default();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut builder = S3ServiceBuilder::new(S3Fixture(calls.clone()));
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
    assert_listing(operator).await;
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    Ok(())
}
