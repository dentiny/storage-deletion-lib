use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

use opendal::{Operator, services};
use storage_deletion_lib::{FileLister, FsDeleteOptions, FsDeletionHandler, ListOptions};
use tokio::fs;

fn options(filter_glob: Option<&str>, exclude_glob: &str) -> ListOptions {
    ListOptions {
        filter_glob: filter_glob.map(str::to_owned),
        exclude_glob: Some(exclude_glob.to_owned()),
        ..Default::default()
    }
}

async fn list(operator: &Operator, options: ListOptions) -> anyhow::Result<BTreeSet<String>> {
    let mut lister = FileLister::new(operator.clone(), "target", options).await?;
    let mut listed = BTreeSet::new();
    while let Some(entry) = lister.next_file().await? {
        listed.insert(entry.path);
    }
    Ok(listed)
}

#[tokio::test]
async fn excluded_paths_are_kept() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!(
        "storage-deletion-exclude-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    let target = root.join("target");
    for file in [
        "models/a.bin",
        "dflash2/top.bin",
        "dflash2/drafts/d.bin",
        "x.log",
    ] {
        let path = target.join(file);
        fs::create_dir_all(path.parent().unwrap()).await?;
        fs::write(path, b"data").await?;
    }
    let builder = services::Fs::default().root(root.to_str().unwrap());
    let operator = tokio::task::spawn_blocking(move || Operator::new(builder)).await??;

    // A matching directory name skips its subtree, and its parent is not
    // selected as a whole. `*.log` only matches top-level files.
    let exclude_glob = "{dflash2/drafts,*.log}";
    assert_eq!(
        list(&operator, options(None, exclude_glob)).await?,
        BTreeSet::from(["models/", "models/a.bin", "dflash2/top.bin"].map(String::from))
    );
    // A pattern that can match at any depth keeps every directory.
    assert_eq!(
        list(&operator, options(Some("models/**"), "**/*.log")).await?,
        BTreeSet::from(["models/a.bin".to_owned()])
    );

    let handler = FsDeletionHandler::new(operator.clone(), FsDeleteOptions::default())?;
    FileLister::new(operator, "target", options(None, exclude_glob))
        .await?
        .handle(&handler)
        .await?;
    assert!(!fs::try_exists(target.join("models")).await?);
    assert!(!fs::try_exists(target.join("dflash2/top.bin")).await?);
    assert!(fs::try_exists(target.join("dflash2/drafts/d.bin")).await?);
    assert!(fs::try_exists(target.join("x.log")).await?);

    fs::remove_dir_all(root).await?;
    Ok(())
}
