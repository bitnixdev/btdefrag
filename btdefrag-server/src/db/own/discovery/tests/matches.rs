use super::*;
use crate::torrent::Metainfo;
use sha1::{Digest, Sha1};
use std::path::Path;

#[tokio::test]
async fn refresh_pages_coalesce_and_never_skip_the_next_generation() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let run = db
        .discovery(&[tmp.path().display().to_string()], false)
        .await?;
    let mut topics = Vec::new();
    for n in 0..69u8 {
        let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
        raw.extend(Sha1::digest([n; 16384]));
        raw.extend(b"ee");
        let meta = Metainfo::parse(&raw)?;
        db.register_torrent(&meta, &[1; 20], None).await?;
        topics.push(meta.info_hash);
    }
    let mut tx = db.pool.begin().await?;
    sqlx::query("INSERT INTO deferred_piece_checks(info_hash) VALUES(?)")
        .bind(topics[0].as_slice())
        .execute(&mut *tx)
        .await?;
    for &topic in &topics {
        run.queue_refresh(&mut tx, topic).await?;
    }
    tx.commit().await?;
    assert!(
        crate::db::own::matching::Deferred::status(&db)
            .await?
            .is_none()
    );
    let (cursor, page) = run.refresh_page(None).await?;
    assert_eq!(page.len(), 32);
    let mut tx = db.pool.begin().await?;
    run.queue_refresh(&mut tx, topics[4]).await?;
    run.queue_refresh(&mut tx, topics[45]).await?;
    tx.commit().await?;
    for refresh in page {
        refresh.acknowledge().await?;
    }
    let (cursor, second) = run.refresh_page(cursor).await?;
    assert_eq!(second.len(), 32);
    let (_, last) = run.refresh_page(cursor).await?;
    let mut expected = topics[32..].to_vec();
    expected.retain(|&topic| topic != topics[45]);
    expected.extend([topics[4], topics[45]]);
    let mut seen = Vec::new();
    for refresh in second.into_iter().chain(last) {
        seen.push(refresh.topic);
        refresh.acknowledge().await?;
    }
    assert_eq!(seen, expected);
    run.finish().await?;
    Ok(())
}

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
    let (leases, mut runs) = mpsc::channel(1);
    let scan = DirectoryScan::new(FileStore::new(db.clone())).with_matching(leases);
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
    let failed = runs.try_recv()?;
    assert!(futures::poll!(Box::pin(failed.first_match())).is_pending());
    assert_eq!(db.count_managed_files().await?, 0);
    sqlx::query("DROP TRIGGER interrupt_queue")
        .execute(&db.pool)
        .await?;
    let (tx, _) = mpsc::channel(1);
    let result = scan.run(&roots, false, &progress, Some(tx), false).await?;
    assert_eq!(result.seen_files.len(), 71);
    let run = result.pending.unwrap();
    assert!(futures::poll!(Box::pin(run.first_match())).is_ready());
    assert!(futures::poll!(Box::pin(run.first_match())).is_pending());
    assert!(futures::poll!(Box::pin(failed.first_match())).is_pending());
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
