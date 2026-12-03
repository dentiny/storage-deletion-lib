#![cfg(unix)]

use std::collections::BTreeSet;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use opendal::{Operator, services};
use storage_deletion_lib::{FileLister, FsDeleteOptions, FsDeletionHandler, Handler, ListOptions};
use tokio::fs;

fn options(filter_glob: Option<&str>) -> ListOptions {
    ListOptions {
        filter_glob: filter_glob.map(str::to_owned),
        list_concurrency: 2,
        queue_size: 1,
        ..Default::default()
    }
}

async fn delete(operator: &Operator, filter_glob: Option<&str>) -> anyhow::Result<(u64, u64, u64)> {
    let handler = FsDeletionHandler::new(
        operator.clone(),
        FsDeleteOptions {
            concurrency: 2,
            ..Default::default()
        },
    )?;
    FileLister::new(operator.clone(), "target", options(filter_glob))
        .await?
        .handle(&handler)
        .await?;
    let summary = handler.summary().await.remove(0);
    Ok((summary.files, summary.directories, summary.total_bytes))
}

async fn exists(path: impl AsRef<Path>) -> bool {
    fs::symlink_metadata(path).await.is_ok()
}

#[tokio::test]
async fn deletes_links_without_following_them() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!(
        "storage-deletion-links-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    for dir in ["target/sub/deep", "outside/dir"] {
        fs::create_dir_all(root.join(dir)).await?;
    }
    for file in [
        "target/a.txt",
        "target/sub/b.txt",
        "target/sub/deep/c.txt",
        "outside/file",
        "outside/dir/data",
        "outside/hard",
    ] {
        fs::write(root.join(file), b"data").await?;
    }
    fs::hard_link(root.join("outside/hard"), root.join("target/hard")).await?;
    for (target, link) in [
        ("../outside/file", "target/file-link"),
        ("../outside/dir", "target/dir-link"),
        ("../missing", "target/dangling"),
        ("..", "target/sub/loop"),
    ] {
        fs::symlink(target, root.join(link)).await?;
    }
    let builder = services::Fs::default().root(root.to_str().unwrap());
    let operator = tokio::task::spawn_blocking(move || Operator::new(builder)).await??;

    // Links are listed as entries and never traversed.
    let mut lister = FileLister::new(operator.clone(), "target", options(None)).await?;
    let mut listed = BTreeSet::new();
    while let Some(entry) = lister.next_file().await? {
        assert!(listed.insert((entry.path, entry.size)));
    }
    let expected: BTreeSet<_> = [
        ("a.txt", 4),
        ("hard", 4),
        ("file-link", 0),
        ("dir-link", 0),
        ("dangling", 0),
        ("sub/", 0),
        ("sub/b.txt", 4),
        ("sub/loop", 0),
        ("sub/deep/", 0),
        ("sub/deep/c.txt", 4),
    ]
    .into_iter()
    .map(|(path, size)| (path.to_owned(), size))
    .collect();
    assert_eq!(listed, expected);

    // A fully selected subtree is removed bottom-up; siblings stay.
    assert_eq!(delete(&operator, Some("sub/**")).await?, (3, 2, 8));
    assert!(!exists(root.join("target/sub")).await);
    assert!(exists(root.join("target/a.txt")).await);
    assert!(exists(root.join("target/dangling")).await);

    // Everything else: links are unlinked, their targets survive.
    assert_eq!(delete(&operator, None).await?, (5, 0, 8));
    let mut remaining = fs::read_dir(root.join("target")).await?;
    assert!(
        remaining.next_entry().await?.is_none(),
        "selected folder is kept, empty"
    );
    assert!(exists(root.join("outside/file")).await);
    assert!(exists(root.join("outside/dir/data")).await);
    let hard = fs::metadata(root.join("outside/hard")).await?;
    assert_eq!(hard.nlink(), 1);

    fs::remove_dir_all(root).await?;
    Ok(())
}
