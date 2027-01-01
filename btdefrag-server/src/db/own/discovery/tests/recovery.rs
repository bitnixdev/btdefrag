mod startup;

use super::*;
use crate::storage::file_store::PreparedFile;
use std::path::Path;

#[tokio::test]
async fn fast_scan_mode_survives_pause_retry_and_reopen_without_a_second_request() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let db_path = temp.path().join("index.db");
    let file = temp.path().join("input");
    std::fs::write(&file, b"data")?;
    let roots = [file.display().to_string()];
    let db = OwnDb::connect(&db_path).await?;
    let run = db.discovery_with_mode(&roots, false, true).await?;
    assert!(run.fast);
    assert!(run.pause(run.id, run.lease).await?);
    assert!(db.discovery(&roots, false).await.is_err());
    db.pool.close().await;
    let db = OwnDb::connect(&db_path).await?;
    let page = db.unfinished_scans(None, None).await?;
    assert_eq!(page.runs.len(), 1);
    let saved = &page.runs[0];
    assert!(saved.fast && saved.paused);
    let pending = db.saved_scan(saved.id, saved.lease).await?.unwrap();
    let resumed = pending.with_read_retry().reopen().await?;
    assert!(resumed.fast);
    let default = db.discovery(&roots, false).await?;
    assert_eq!(default.id, resumed.id);
    assert!(!default.fast);
    let mut upgrade = db.interrupted_scans().await?.pop().unwrap();
    upgrade.request_fast();
    assert!(upgrade.reopen().await?.fast);
    assert!(
        db.interrupted_scans()
            .await?
            .pop()
            .unwrap()
            .reopen()
            .await?
            .fast
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_scan_survives_interrupted_cleanup_and_allows_fresh_request() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let db_path = temp.path().join("catalog.db");
    let file = temp.path().join("input");
    std::fs::write(&file, b"not registered")?;
    let roots = [file.display().to_string()];
    let db = OwnDb::connect(&db_path).await?;
    let run = db.discovery(&roots, false).await?;
    let mut rows = run.start().1.try_collect::<Vec<_>>().await?;
    let (path, _, observation) = rows.pop().unwrap();
    let store = crate::storage::file_store::FileStore::new(db.clone());
    let prepared = store.prepare_observed(&path, None, observation).await?;
    db.execute_raw("CREATE TRIGGER hold_cleanup BEFORE DELETE ON scan_observations BEGIN SELECT RAISE(ABORT,'interrupted cleanup'); END").await?;
    assert!(run.cancel(run.id, run.lease()).await?);
    assert!(store.stage(&[prepared]).await.is_err());
    let id = run.id;
    assert!(run.finish().await.is_err());
    db.pool.close().await;
    let db = OwnDb::connect(&db_path).await?;
    assert!(db.interrupted_scans().await?.is_empty());
    assert!(db.unfinished_scans(None, None).await?.runs.is_empty());
    assert_eq!(db.count_managed_files().await?, 0);
    assert_eq!(std::fs::read(&file)?, b"not registered");
    db.execute_raw("DROP TRIGGER hold_cleanup").await?;
    let fresh = db.discovery(&roots, false).await?;
    assert_ne!(fresh.id, id);
    assert_eq!(fresh.start().1.try_collect::<Vec<_>>().await?.len(), 1);
    fresh.finish().await?;
    Ok(())
}

/// Exercise the full-size SQLite queue without allocating half a million files.
#[tokio::test]
#[ignore = "manual library scale check; temporary SQLite database"]
async fn library_scale_scan_recovery() -> Result<()> {
    const FILES: i64 = 567_347;
    let temp = tempfile::tempdir()?;
    let db_path = temp.path().join("index.db");
    let roots = [temp.path().join("offline").display().to_string()];
    let mut db = OwnDb::connect(&db_path).await?;
    let mut run = db.discovery(&roots, false).await?;
    for (first, last) in [(1, FILES / 2), (FILES / 2 + 1, FILES)] {
        sqlx::query(
            "WITH RECURSIVE files(n) AS (SELECT ? UNION ALL SELECT n+1 FROM files WHERE n<?)
             INSERT INTO scan_observations(run_id,path,device,inode,size,mtime_ns)
             SELECT ?,printf('/library/collection-%d/episode-%d.mkv',n/500,n),23,n,n*200,1700000000 FROM files"
        ).bind(first).bind(last).bind(run.id).execute(&db.pool).await?;
        db.pool.close().await;
        db = OwnDb::connect(&db_path).await?;
        let reopened = db.discovery(&roots, false).await?;
        assert_eq!(run.id, reopened.id);
        run = reopened;
    }
    let start = std::time::Instant::now();
    let (totals, stream) = run.start();
    tokio::pin!(stream);
    let mut count = 0;
    while let Some((_, size, _)) = stream.try_next().await? {
        count += 1;
        assert_eq!(size, count * 200);
    }
    assert_eq!(count, FILES as u64);
    assert_eq!(totals.borrow().files, count);
    eprintln!("drained {count} observations in {:?}", start.elapsed());
    let start = std::time::Instant::now();
    let errors = run.finish().await?;
    assert_eq!(errors.len(), 1, "unfinished root is deliberately offline");
    eprintln!("retired queue in {:?}", start.elapsed());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scan_inputs")
            .fetch_one(&db.pool)
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_cannot_resume_retired_work() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let path = tmp.path().join("data");
    fs::write(&path, b"pending")?;
    let roots = [path.display().to_string()];
    let queued = interrupt(&db, &path, false).await?;
    let run = db.discovery(&roots, false).await?;
    let old = run.id;
    sqlx::query(
        "CREATE TRIGGER fail_cleanup BEFORE DELETE ON scan_observations
        BEGIN SELECT RAISE(ABORT,'interrupted cleanup'); END",
    )
    .execute(&db.pool)
    .await?;
    assert!(run.finish().await.is_err());
    assert!(
        FileStore::new(db.clone())
            .commit_batch(vec![queued])
            .await?[0]
            .is_err()
    );
    sqlx::query("DROP TRIGGER fail_cleanup")
        .execute(&db.pool)
        .await?;
    assert_ne!(db.discovery(&roots, false).await?.id, old);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scan_inputs")
            .fetch_one(&db.pool)
            .await?,
        0
    );
    Ok(())
}

/// Stop after durable staging, before the independent consumer takes the receipt.
async fn interrupt(db: &OwnDb, root: &Path, hidden: bool) -> Result<PreparedFile> {
    let store = FileStore::new(db.clone());
    let run = db.discovery(&[root.display().to_string()], hidden).await?;
    let mut files: Vec<_> = run.start().1.try_collect().await?;
    assert_eq!(files.len(), 1);
    let (path, _, row) = files.pop().unwrap();
    let prepared = store.prepare_observed(&path, None, row).await?;
    store.stage(std::slice::from_ref(&prepared)).await?;
    Ok(prepared)
}

#[tokio::test]
async fn paused_lease_fences_late_work_and_survives_reopen_until_explicit_resume() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("files");
    fs::create_dir(&root)?;
    fs::write(root.join("one"), [7; 16384])?;
    let database = tmp.path().join("db");
    let db = OwnDb::connect(&database).await?;
    let roots = [root.display().to_string()];
    let run = db.discovery(&roots, false).await?;
    let store = FileStore::new(db.clone());
    let (path, _, row) = run.start().1.try_collect::<Vec<_>>().await?.pop().unwrap();
    let prepared = store.prepare_observed(&path, None, row).await?;
    let range = store.stage(std::slice::from_ref(&prepared)).await?;
    let old = db.interrupted_scans().await?.pop().unwrap();
    assert!(db.oldest_receipt_ms(run.id, run.lease).await?.is_some());
    sqlx::query("UPDATE scan_ready SET staged_at_us=?")
        .bind(i64::MAX)
        .execute(&db.pool)
        .await?;
    assert_eq!(db.oldest_receipt_ms(run.id, run.lease).await?, None);
    sqlx::query("UPDATE scan_ready SET staged_at_us=?")
        .bind(chrono::Utc::now().timestamp_micros() - 6_000_000)
        .execute(&db.pool)
        .await?;
    assert!(db.oldest_receipt_ms(run.id, run.lease).await?.unwrap() >= 6000);
    assert!(!run.pause(run.id, run.lease + 1).await?);
    assert!(run.pause(run.id, run.lease).await?);
    assert!(!run.pause(run.id, run.lease).await?);
    assert_eq!(db.oldest_receipt_ms(run.id, run.lease).await?, None);
    let receipts = run.receipts(range).await?;
    assert_eq!(receipts.len(), 1);
    let mut tx = db.begin_scan_batch().await?;
    assert!(Receipt::take_additions(&mut tx, &receipts).await.is_err());
    tx.rollback().await?;
    assert!(store.stage(&[prepared]).await.is_err());
    assert!(old.reopen().await.is_err());
    assert!(run.finish().await.is_err());
    db.pool.close().await;
    let db = OwnDb::connect(&database).await?;
    assert!(db.interrupted_scans().await?.is_empty());
    assert!(db.discovery(&roots, false).await.is_err());
    let paused = db.unfinished_scans(None, None).await?.runs.remove(0);
    assert!(paused.paused && paused.registration_pending);
    let pending = db.saved_scan(paused.id, paused.lease).await?.unwrap();
    let hidden = tmp.path().join("offline");
    fs::rename(&root, &hidden)?;
    assert!(pending.reopen().await.is_err());
    assert!(db.unfinished_scans(None, None).await?.runs[0].paused);
    fs::rename(&hidden, &root)?;
    let pending = db.saved_scan(paused.id, paused.lease).await?.unwrap();
    let (tx, _edits) = mpsc::channel(1);
    let (progress, mut rx) = mpsc::channel(16);
    let result = DirectoryScan::new(FileStore::new(db.clone()))
        .resume(pending, &progress, tx)
        .await?;
    drop(progress);
    let mut hashed = None;
    while let Some(event) = rx.recv().await {
        if let crate::storage::scan::ScanProgress::Registering { rates, .. } = event {
            hashed = Some(rates.hashed);
        }
    }
    assert_eq!(hashed, Some(0));
    assert!(!db.unfinished_scans(None, None).await?.runs[0].paused);
    assert_eq!(db.interrupted_scans().await?.len(), 1);
    result.reconciled().await?;
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}

#[tokio::test]
async fn digest_survives_reopen_and_is_shared_until_the_last_run_finishes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("library.sqlite");
    let root = tmp.path().join("library");
    fs::create_dir(&root)?;
    let path = root.join("未完.part");
    let bytes = vec![29; 3 * 16_384 + 5];
    fs::write(&path, &bytes)?;
    let db = OwnDb::connect(&database).await?;
    let first = interrupt(&db, &root, false).await?;
    assert_eq!(first.hashed_bytes(), bytes.len() as u64);
    assert_eq!(db.count_managed_files().await?, 0);
    drop(first);
    db.pool.close().await;

    let db = OwnDb::connect(&database).await?;
    let recovered = interrupt(&db, &root, false).await?;
    assert_eq!(recovered.hashed_bytes(), 0);
    let overlapping = interrupt(&db, &path, true).await?;
    assert_eq!(overlapping.hashed_bytes(), 0);
    let first_run = db.discovery(&[root.display().to_string()], false).await?;
    first_run.finish().await?;
    let store = FileStore::new(db.clone());
    let mut results = store.commit_batch(vec![recovered, overlapping]).await?;
    assert!(results.remove(0).is_err(), "retired run cannot publish");
    results.remove(0)?;
    let expected = crate::storage::file_store::FileDigest::new(&path).hashes_checked()?;
    let row: (Vec<u8>, Vec<u8>) =
        sqlx::query_as("SELECT content_sha256,v2_pieces_root FROM managed_files")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(row.0, expected.0);
    assert_eq!(row.1, expected.1.unwrap());
    db.discovery(&[path.display().to_string()], true)
        .await?
        .finish()
        .await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scan_inputs")
            .fetch_one(&db.pool)
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn replacement_then_original_inode_cannot_revive_a_stale_claim() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("episode");
    let backup = tmp.path().join("saved");
    fs::write(&path, [1; 4096])?;
    let original = interrupt(&db, &path, false).await?;
    fs::rename(&path, &backup)?;
    fs::write(&path, [2; 4096])?;
    let replacement = interrupt(&db, &path, false).await?;
    assert_eq!(replacement.hashed_bytes(), 4096);
    fs::rename(&backup, &path)?;
    let latest = interrupt(&db, &path, false).await?;
    assert_eq!(latest.hashed_bytes(), 4096);
    let store = FileStore::new(db.clone());
    let mut rows = store
        .commit_batch(vec![original, replacement, latest])
        .await?;
    assert!(rows.remove(0).is_err());
    assert!(rows.remove(0).is_err());
    rows.remove(0)?;
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}

#[tokio::test]
async fn unregister_fences_a_queued_new_digest_and_replay_but_not_a_new_scan() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let store = FileStore::new(db.clone());
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("movie");
    fs::write(&path, b"old version")?;
    store.register_file(&path).await?;
    fs::write(&path, b"new and longer version")?;
    let waiting = interrupt(&db, &path, false).await?;
    assert!(
        db.unregister_file_by_path(&path.canonicalize()?.display().to_string())
            .await?
    );
    assert!(store.commit_batch(vec![waiting]).await?[0].is_err());
    let scan = DirectoryScan::new(store.clone());
    let (progress, _) = mpsc::channel(1);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let roots = [path.display().to_string()];
    let (result, ()) = tokio::join!(scan.run(&roots, false, &progress, Some(tx), false), async {
        while let Some(batch) = rx.recv().await {
            let _ = batch.reply.send(store.commit_batch(batch.files).await);
        }
    });
    let result = result?.reconciled().await?;
    assert_eq!(result.files_registered, 0);
    assert!(result.errors.iter().any(|e| e.contains("detached")));
    assert_eq!(db.count_managed_files().await?, 0);
    let new_scan = interrupt(&db, &path, false).await?;
    store.commit_batch(vec![new_scan]).await?.pop().unwrap()?;
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}

#[tokio::test]
async fn directory_detach_covers_unregistered_descendants_not_prefix_neighbors() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let tmp = tempfile::tempdir()?;
    let mut pending = Vec::new();
    for folder in ["disc%_1", "disc%_10"] {
        let root = tmp.path().join(folder);
        fs::create_dir(&root)?;
        fs::write(root.join("track"), folder)?;
        pending.push(interrupt(&db, &root, false).await?);
    }
    db.detach_locations(None, &[tmp.path().join("disc%_1").display().to_string()])
        .await?;
    let mut results = FileStore::new(db.clone()).commit_batch(pending).await?;
    assert!(results.remove(0).is_err());
    results.remove(0)?;
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}
