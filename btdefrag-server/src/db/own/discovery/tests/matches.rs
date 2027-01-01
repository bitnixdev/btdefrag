use super::*;
use crate::torrent::Metainfo;
use sha1::{Digest, Sha1};
use std::path::Path;

#[tokio::test]
async fn changed_slots_coalesce_across_leases_and_cannot_narrow_full_refreshes() -> Result<()> {
    use crate::bep::bep_0052::metainfo::TorrentVersion;
    use crate::db::own::matching::Deferred;
    let temp = tempfile::tempdir()?;
    let roots = [temp.path().display().to_string()];
    let database = temp.path().join("refresh.sqlite");
    let db = OwnDb::connect(&database).await?;
    let topic = [51; 20];
    db.upsert_torrent(
        &topic,
        "queued",
        1 << 20,
        512 << 20,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let run = db.discovery_with_mode(&roots, false, true).await?;
    let mut tx = db.pool.begin().await?;
    sqlx::query("INSERT INTO deferred_piece_checks(info_hash,next_piece) VALUES(?,30)")
        .bind(topic.as_slice())
        .execute(&mut *tx)
        .await?;
    run.queue_binding(&mut tx, topic, 0, None).await?;
    tx.commit().await?;
    let stale = run.refresh_page(None).await?.1.pop().unwrap();
    assert_eq!(stale.files.as_ref(), &[0]);
    let mut tx = db.pool.begin().await?;
    let selected = (0..512).step_by(2).collect::<Vec<_>>();
    for &file in selected.iter().rev().chain(&selected) {
        run.queue_binding(&mut tx, topic, file, None).await?;
    }
    tx.commit().await?;
    assert!(stale.before_fallback().await.is_err());
    stale.acknowledge().await?;
    let prior = run.refresh_page(None).await?.1.pop().unwrap();
    assert_eq!(prior.files.as_ref(), selected);
    assert!(Deferred::next(&db).await?.is_none());
    let db = OwnDb::connect(&database).await?;
    let next = db.discovery_with_mode(&roots, false, true).await?;
    assert!(prior.acknowledge().await.is_err());
    let page = next.refresh_page(None).await?.1;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].files.as_ref(), selected);
    assert_eq!(Deferred::status(&db).await?.unwrap().pieces_remaining, 482);

    // A relocation requires a full recheck even when another binding
    // arrives before that recheck has run.
    let mut tx = db.pool.begin().await?;
    next.queue_refresh(&mut tx, topic).await?;
    next.queue_binding(&mut tx, topic, 1, None).await?;
    tx.commit().await?;
    assert!(page[0].before_fallback().await.is_err());
    let current = next.refresh_page(None).await?.1.pop().unwrap();
    assert!(current.files.is_empty());
    assert!(Deferred::status(&db).await?.is_none());
    current.acknowledge().await?;
    assert!(next.refresh_page(None).await?.1.is_empty());
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM scan_refresh_files")
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(left, 0);
    Ok(())
}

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
