use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

use opendal::{Operator, services};
use storage_deletion_lib::{FileLister, FsDeleteOptions, FsDeletionHandler, ListOptions};
use tokio::fs;

fn options(glob: Option<&str>, exclude: &[&str]) -> ListOptions {
    ListOptions {
        glob: glob.map(str::to_owned),
        exclude: exclude
            .iter()
            .map(|pattern| (*pattern).to_owned())
            .collect(),
        list_concurrency: 2,
        queue_size: 1,
        ..Default::default()
    }
}

async fn list(operator: &Operator, options: ListOptions) -> anyhow::Result<BTreeSet<String>> {
    let mut lister = FileLister::new(operator.clone(), "target", options).await?;
    let mut listed = BTreeSet::new();
    while let Some(entry) = lister.next_file().await? {
        assert!(listed.insert(entry.path));
    }
    Ok(listed)
}

fn set(paths: &[&str]) -> BTreeSet<String> {
    paths.iter().map(|path| (*path).to_owned()).collect()
}

#[tokio::test]
async fn excluded_paths_are_kept() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!(
        "storage-deletion-exclude-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    for dir in [
        "target/models",
        "target/dflash2/drafts/deep",
        "target/dflash2/run1",
    ] {
        fs::create_dir_all(root.join(dir)).await?;
    }
    for file in [
        "target/models/a.bin",
        "target/dflash2/top.bin",
        "target/dflash2/drafts/deep/d.bin",
        "target/dflash2/run1/r.bin",
        "target/dflash2/run1/train.log",
        "target/x.log",
    ] {
        fs::write(root.join(file), b"data").await?;
    }
    let builder = services::Fs::default().root(root.to_str().unwrap());
    let operator = tokio::task::spawn_blocking(move || Operator::new(builder)).await??;

    // A directory name excludes its subtree; a parent with excluded
    // descendants is not selected as a directory. `*.log` matches only
    // top-level files, so other directories stay fully selected.
    let excluded = ["dflash2/drafts", "*.log"];
    assert_eq!(
        list(&operator, options(None, &excluded)).await?,
        set(&[
            "models/",
            "models/a.bin",
            "dflash2/top.bin",
            "dflash2/run1/",
            "dflash2/run1/r.bin",
            "dflash2/run1/train.log",
        ])
    );
    // A pattern that can match at any depth keeps every directory.
    assert_eq!(
        list(&operator, options(Some("models/**"), &["**/*.log"])).await?,
        set(&["models/a.bin"])
    );
    // Excludes also apply inside a glob selection.
    assert_eq!(
        list(&operator, options(Some("dflash2/**"), &excluded)).await?,
        set(&[
            "dflash2/top.bin",
            "dflash2/run1/",
            "dflash2/run1/r.bin",
            "dflash2/run1/train.log"
        ])
    );
    // Excluding the selection root selects nothing.
    assert!(list(&operator, options(None, &["**"])).await?.is_empty());

    let handler = FsDeletionHandler::new(operator.clone(), FsDeleteOptions::default())?;
    FileLister::new(operator.clone(), "target", options(None, &excluded))
        .await?
        .handle(&handler)
        .await?;
    let mut remaining = Vec::new();
    for path in [
        "models",
        "dflash2",
        "dflash2/top.bin",
        "dflash2/run1",
        "dflash2/drafts/deep/d.bin",
        "dflash2/run1/train.log",
        "x.log",
    ] {
        if fs::symlink_metadata(root.join("target").join(path))
            .await
            .is_ok()
        {
            remaining.push(path);
        }
    }
    assert_eq!(remaining, ["dflash2", "dflash2/drafts/deep/d.bin", "x.log"]);

    fs::remove_dir_all(root).await?;
    Ok(())
}
