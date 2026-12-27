use super::*;
use crate::torrent::Metainfo;
use sha1::{Digest, Sha1};
use std::path::Path;

#[tokio::test]
async fn match_outbox_is_atomic_coalesced_and_fenced_on_restart() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let root = tmp.path().join("root");
    fs::create_dir(&root)?;
    for n in 0..70 {
        fs::write(root.join(n.to_string()), [n; 16384])?;
    }
    fs::write(root.join("wrong-size"), b"short")?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect(&database).await?;
    let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    raw.extend(Sha1::digest([1; 16384]));
    raw.extend(b"ee");
    db.register_manifest(&Metainfo::parse(&raw)?, &[1; 20], None, None)
        .await?;
    let scan = DirectoryScan::new(FileStore::new(db.clone()));
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    sqlx::query("CREATE TRIGGER interrupt_queue BEFORE INSERT ON scan_matches BEGIN SELECT RAISE(ABORT,'match enqueue rejected'); END").execute(&db.pool).await?;
    let Err(error) = scan.run(&roots, false, &progress, Some(tx), false).await else {
        panic!("expected queue failure")
    };
    assert!(
        format!("{error:#}").contains("match enqueue rejected"),
        "{error:#}"
    );
    assert_eq!(db.count_managed_files().await?, 0);
    sqlx::query("DROP TRIGGER interrupt_queue")
        .execute(&db.pool)
        .await?;
    let (tx, _) = mpsc::channel(1);
    let result = scan.run(&roots, false, &progress, Some(tx), false).await?;
    assert_eq!(result.seen_files.len(), 71);
    let run = result.pending.unwrap();
    let first = run.match_page().await?.unwrap();
    assert_eq!(first.files.len(), 32);
    // A same-path refresh racing the reader gets a higher id and must
    // survive acknowledgement of the old prefix.
    let path = &first.files[0].1;
    let mut files: Vec<_> = run.start().1.try_collect().await?;
    let (_, _, row) = files
        .drain(..)
        .find(|(p, _, _)| p.canonicalize().unwrap() == Path::new(path))
        .unwrap();
    let store = FileStore::new(db.clone());
    let file = store.prepare_observed(Path::new(path), None, row).await?;
    store.commit_batch(vec![file]).await?.remove(0)?;
    let replaced = path.clone();
    first.acknowledge().await?;
    let stale = run.match_page().await?.unwrap();
    let successor = db.discovery(&roots, false).await?;
    assert!(stale.acknowledge().await.is_err());
    assert!(run.match_page().await?.is_none());
    assert_eq!(successor.match_page().await?.unwrap().files.len(), 32);
    db.pool.close().await;
    let db = OwnDb::connect(&database).await?;
    let resumed = db
        .interrupted_scans()
        .await?
        .pop()
        .unwrap()
        .reopen()
        .await?;
    let mut seen = std::collections::HashSet::new();
    while let Some(page) = resumed.match_page().await? {
        assert!(page.files.len() <= 32);
        for (_, path) in &page.files {
            assert!(seen.insert(path.clone()));
        }
        page.acknowledge().await?;
    }
    assert_eq!(seen.len(), 39);
    assert!(seen.contains(&replaced));
    resumed.finish().await?;
    Ok(())
}
