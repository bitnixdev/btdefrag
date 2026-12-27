use super::*;
use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
use crate::tracker::TrackerClient;
use crate::web::ScanTracker;

/// No HTTP listener and no submitted commands: all work must come from SQLite.
async fn boot(db: &OwnDb) -> Result<btdefrag_web_types::ScanStatusSummary> {
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        std::sync::Arc::new(TrackerClient::new()),
    );
    let (tx, rx) = mpsc::channel(4);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let tracker = ScanTracker::default();
    let actor = SeedingLoop::new(catalog, rx, events)
        .with_scan_recovery(db, tracker.clone())
        .await?;
    assert!(tracker.snapshot().unwrap().active);
    assert!(tracker.try_start("duplicate".into()).is_err());
    drop(tx);
    timeout(Duration::from_secs(10), actor.run()).await?;
    let result = tracker.snapshot().unwrap();
    assert!(!result.active);
    Ok(result)
}

#[tokio::test]
async fn crash_after_registration_keeps_reconciliation_pending_without_receipts() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let root = tmp.path().join("library");
    fs::create_dir(&root)?;
    fs::write(root.join("file"), [19; 32768])?;
    let db = OwnDb::connect(&database).await?;
    let scan = DirectoryScan::new(FileStore::new(db.clone()));
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    let result = scan
        .run(
            &[root.display().to_string()],
            false,
            &progress,
            Some(tx),
            false,
        )
        .await?;
    assert_eq!(result.files_registered, 1);
    drop(result); // no reconciliation acknowledgement
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scan_ready")
            .fetch_one(&db.pool)
            .await?,
        0
    );
    db.pool.close().await;
    let db = OwnDb::connect(&database).await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.files_found, 1);
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 1);
    assert!(db.interrupted_scans().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn scoped_detach_survives_recovery_but_not_a_new_scan() -> Result<()> {
    use crate::torrent::Metainfo;
    use sha1::{Digest, Sha1};

    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let root = tmp.path().canonicalize()?.join("library");
    let subtree = root.join("disc%_1");
    let neighbor = root.join("disc%_10");
    fs::create_dir_all(&subtree)?;
    fs::create_dir_all(&neighbor)?;
    let complete = subtree.join("full");
    let partial = neighbor.join("short");
    fs::write(&complete, [7; 32768])?;
    fs::write(&partial, [7; 16384])?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect(&database).await?;
    let scan = DirectoryScan::new(FileStore::new(db.clone()));
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    let result = scan.run(&roots, false, &progress, Some(tx), false).await?;
    let first = result.pending.as_ref().unwrap();
    let second = db.discovery(&roots, true).await?;
    let full = db
        .find_managed_files_for_scanned(&result.seen_files)
        .await?
        .into_iter()
        .find(|c| c.size == 32768)
        .unwrap();

    let torrent = |name: u8| {
        let mut raw = b"d4:infod6:lengthi32768e4:name1:".to_vec();
        raw.push(name);
        raw.extend(b"12:piece lengthi16384e6:pieces40:");
        raw.extend(Sha1::digest([7; 16384]).repeat(2));
        raw.extend(b"ee");
        Metainfo::parse(&raw)
    };
    let detached = torrent(b'x')?;
    let keeper = torrent(b'y')?;
    for meta in [&detached, &keeper] {
        db.register_manifest(meta, &[1; 20], None, None).await?;
        db.replace_torrent_file_binding(
            &meta.info_hash,
            0,
            full.file_id,
            &full.disk_path,
            &meta.name,
        )
        .await?;
    }
    let paths = [subtree.display().to_string()];
    let topic = &detached.info_hash;
    let failed = db
        .detach_and_prepare(Some(topic), &paths, |_, _, _, _| -> Result<()> {
            anyhow::bail!("reject projection")
        })
        .await;
    assert!(
        failed
            .err()
            .unwrap()
            .to_string()
            .contains("reject projection")
    );
    assert!(first.detached_paths().await?.is_empty());
    assert_eq!(
        db.find_torrents_by_disk_path(&full.disk_path).await?.len(),
        2
    );

    db.detach_locations(Some(topic), &paths).await?;
    for run in [first, &second] {
        assert_eq!(
            run.detached_paths().await?,
            vec![(*topic, paths[0].clone())]
        );
    }
    // Even evidence using the new unbound slot cannot overwrite the detach.
    let slots = db.list_matchable_torrent_files().await?;
    let slot = slots.iter().find(|s| s.info_hash == *topic).unwrap();
    assert!(full.bind(&db, slot, Some(first), None).await.is_err());
    let replacement = db.discovery(&roots, false).await?;
    assert!(first.detached_paths().await.is_err());
    let other = slots
        .iter()
        .find(|s| s.info_hash == keeper.info_hash)
        .unwrap();
    assert!(full.bind(&db, other, Some(first), None).await.is_err());
    assert_eq!(
        replacement.detached_paths().await?,
        second.detached_paths().await?
    );
    db.pool.close().await;

    // Both the registered run and the as-yet-unwalked run recover. The
    // prefix neighbor remains eligible and the other topic keeps the bytes.
    let db = OwnDb::connect(&database).await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert!(db.interrupted_scans().await?.is_empty());
    assert_eq!(
        db.find_torrents_by_disk_path(&full.disk_path).await?,
        vec![keeper.info_hash.to_vec()]
    );
    assert_eq!(
        db.find_torrents_by_disk_path(partial.to_str().unwrap())
            .await?,
        vec![topic.to_vec()]
    );
    assert_eq!(db.count_have_pieces(topic).await?, (1, 2));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM scan_topic_exclusions")
            .fetch_one(&db.pool)
            .await?,
        0
    );

    db.discovery(&roots, false).await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(db.count_have_pieces(topic).await?, (2, 2));
    assert_eq!(
        db.find_torrents_by_disk_path(&full.disk_path).await?.len(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn failed_addition_rolls_back_receipt_and_restarts_without_rehash() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let root = tmp.path().join("library");
    fs::create_dir(&root)?;
    fs::write(root.join("file"), [7; 8192])?;
    let db = OwnDb::connect(&database).await?;
    sqlx::query(
        "CREATE TRIGGER fail_location BEFORE INSERT ON file_locations
                 BEGIN SELECT RAISE(ABORT,'location fault'); END",
    )
    .execute(&db.pool)
    .await?;
    let scan = DirectoryScan::new(FileStore::new(db.clone()));
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    let Err(error) = scan
        .run(
            &[root.display().to_string()],
            false,
            &progress,
            Some(tx),
            false,
        )
        .await
    else {
        panic!("injected fault was ignored");
    };
    assert!(format!("{error:#}").contains("location fault"), "{error:#}");
    db.pool.close().await;
    let db = OwnDb::connect(&database).await?;
    assert_eq!(db.count_managed_files().await?, 0);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scan_ready JOIN scan_inputs USING(path) WHERE sha256 IS NOT NULL",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(count, 1);
    sqlx::query("DROP TRIGGER fail_location")
        .execute(&db.pool)
        .await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.files_registered, 1);
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}

#[tokio::test]
async fn restart_resumes_unwalked_and_prepared_runs_without_a_command() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let first = tmp.path().join("incomplete");
    let second = tmp.path().join("ready");
    fs::create_dir(&first)?;
    fs::create_dir(&second)?;
    fs::write(first.join(".hidden"), b"dotfile input")?;
    fs::write(second.join("prepared"), [4; 65536])?;
    let db = OwnDb::connect(&database).await?;
    db.discovery(&[first.display().to_string()], true).await?;
    let queued = interrupt(&db, &second, false).await?;
    assert_eq!(queued.hashed_bytes(), 65536);
    db.pool.close().await;
    // A fresh traversal would also find this file.
    fs::write(second.join("not-in-checkpoint"), b"new")?;
    let db = OwnDb::connect(&database).await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.path, second.display().to_string());
    assert_eq!(status.files_found, 1);
    assert_eq!(status.files_registered, 1);
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 2);
    assert!(db.interrupted_scans().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn missing_or_replaced_mount_retains_work_until_original_returns() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("mount");
    let offline = tmp.path().join("offline");
    fs::create_dir(&root)?;
    fs::write(root.join("movie"), [9; 1024])?;
    let db = OwnDb::connect_in_memory().await?;
    interrupt(&db, &root, false).await?;
    fs::rename(&root, &offline)?;
    for replaced in [false, true] {
        if replaced {
            fs::create_dir(&root)?;
            fs::write(root.join("movie"), b"other device")?;
        }
        let status = boot(&db).await?;
        assert_eq!(status.phase, "error");
        assert!(status.error.unwrap().contains("retained"));
        assert_eq!(db.count_managed_files().await?, 0);
        assert_eq!(db.interrupted_scans().await?.len(), 1);
    }
    fs::rename(&root, tmp.path().join("replacement"))?;
    fs::rename(&offline, &root)?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done");
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}
