use super::*;
use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
use crate::tracker::TrackerClient;
use crate::web::ScanTracker;

/// No HTTP listener and no submitted commands: all work must come from SQLite.
async fn boot(db: &OwnDb) -> Result<btdefrag_web_types::ScanStatusSummary> {
    boot_with_mode(db, None).await
}

async fn boot_with_mode(
    db: &OwnDb,
    fast: Option<i64>,
) -> Result<btdefrag_web_types::ScanStatusSummary> {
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
        .await?
        .fast_scan_recovery(fast);
    assert!(tracker.snapshot().unwrap().active);
    assert!(tracker.try_start("duplicate".into()).is_err());
    drop(tx);
    timeout(Duration::from_secs(10), actor.run()).await?;
    let result = tracker.snapshot().unwrap();
    assert!(!result.active);
    Ok(result)
}

#[tokio::test]
async fn startup_can_limit_one_interrupted_run_without_changing_the_default() -> Result<()> {
    use crate::{db::own::TorrentState, torrent::Metainfo};
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    fs::write(root.join("truncated"), [7; 16384])?;
    let db = OwnDb::connect_in_memory().await?;
    let roots = [root.display().to_string()];
    let mut raw = b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
    raw.extend(Sha1::digest([7; 16384]).repeat(2));
    raw.extend(b"ee");
    let meta = Metainfo::parse(&raw)?;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    db.update_torrent_state(&meta.info_hash, TorrentState::Stopped)
        .await?;
    let old = db.discovery(&roots, false).await?;
    let first = boot_with_mode(&db, Some(old.id)).await?;
    assert!(first.error.is_none(), "{first:?}");
    assert!(db.get_have_piece_indices(&meta.info_hash).await?.is_empty());
    let fresh = db.discovery(&roots, false).await?;
    assert_ne!(fresh.id, old.id);
    let second = boot_with_mode(&db, Some(old.id)).await?;
    assert!(second.error.is_none(), "{second:?}");
    assert_eq!(db.get_have_piece_indices(&meta.info_hash).await?, [0]);
    Ok(())
}

/// A failed binding transaction has no refresh receipt. Keep its scan,
/// but drain the other topic's committed receipt before surfacing the error.
#[tokio::test]
async fn failed_winner_replays_without_rehash_after_healthy_sibling_verifies() -> Result<()> {
    use crate::db::own::TorrentState;
    use crate::torrent::Metainfo;
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let wal = tmp.path().join("catalog.db");
    let root = tmp.path().join("library");
    fs::create_dir(&root)?;
    fs::write(root.join("truncated"), [7; 16384])?;
    let db = OwnDb::connect(&wal).await?;
    let roots = [root.display().to_string()];
    db.discovery(&roots, false).await?;
    let mut topics = Vec::new();
    for name in [b'x', b'y'] {
        let mut raw = b"d4:infod6:lengthi32768e4:name1:".to_vec();
        raw.push(name);
        raw.extend(b"12:piece lengthi16384e6:pieces40:");
        raw.extend(Sha1::digest([7; 16384]).repeat(2));
        raw.extend(b"ee");
        let meta = Metainfo::parse(&raw)?;
        db.register_manifest(&meta, &[1; 20], None, None).await?;
        // Stopped topics are not restored by startup or eligible for early
        // publication, but the full scan still verifies their local pieces.
        db.update_torrent_state(&meta.info_hash, TorrentState::Stopped)
            .await?;
        topics.push(meta.info_hash);
    }
    db.execute_raw(&format!(
        "CREATE TRIGGER deny_winner BEFORE INSERT ON scan_refreshes
        WHEN NEW.info_hash=X'{}' BEGIN SELECT RAISE(ABORT,'receipt failure'); END",
        hex::encode(topics[0])
    ))
    .await?;
    let failed = boot(&db).await?;
    assert!(
        failed
            .error
            .as_deref()
            .is_some_and(|e| e.contains("receipt failure")),
        "{failed:?}"
    );
    assert_eq!(db.count_have_pieces(&topics[0]).await?.0, 0);
    assert_eq!(db.count_have_pieces(&topics[1]).await?.0, 1);
    assert_eq!(db.interrupted_scans().await?.len(), 1);
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM scan_refreshes")
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(queued, 0);
    db.execute_raw("DROP TRIGGER deny_winner").await?;
    db.pool.close().await;
    let db = OwnDb::connect(&wal).await?;
    let done = boot(&db).await?;
    assert_eq!(done.phase, "done", "{done:?}");
    assert_eq!(done.rates.unwrap().bytes_hashed, 0);
    for topic in topics {
        assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0]);
        assert_eq!(
            db.get_torrent_info(&topic).await?.unwrap().state,
            TorrentState::Stopped
        );
    }
    assert!(db.interrupted_scans().await?.is_empty());
    Ok(())
}

/// Replay with an empty discovery set: the winner is already bound, and
/// neither a new hit nor automatic seed restoration can repair this stopped
/// layout. Only the receipt from the binding transaction can finish it.
#[tokio::test]
async fn restart_retries_committed_binding_without_rediscovery() -> Result<()> {
    use crate::db::own::{TorrentState, matching::Rechecked};
    use crate::storage::file_store::RegisterResult;
    use crate::torrent::Metainfo;
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let wal = root.join("catalog.db");
    let empty = root.join("empty");
    fs::create_dir(&empty)?;
    let roots = [empty.display().to_string()];
    let db = OwnDb::connect(&wal).await?;
    let run = db.discovery(&roots, false).await?;
    let mut raw = b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
    raw.extend(Sha1::digest([7; 16384]).repeat(2));
    raw.extend(b"ee");
    let meta = Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    let mut files = Vec::new();
    for n in 0..2 {
        let path = root.join(format!("partial-{n}"));
        let mut data = [0; 32768];
        data[n * 16384..(n + 1) * 16384].fill(7);
        fs::write(&path, data)?;
        let RegisterResult::Registered(id) =
            FileStore::new(db.clone()).register_file(&path).await?
        else {
            panic!()
        };
        files.push((id, path.display().to_string()));
    }
    db.replace_torrent_file_binding(&topic, 0, files[0].0, &files[0].1, &meta.name)
        .await?;
    db.mark_pieces_have(&topic, &[0]).await?;
    db.update_torrent_state(&topic, TorrentState::Seeding)
        .await?;
    let candidate = db
        .find_managed_files_for_scanned(&files[1..])
        .await?
        .pop()
        .unwrap();
    let slot = db.list_matchable_torrent_files().await?.remove(0);
    db.execute_raw("CREATE TRIGGER reject_refresh BEFORE INSERT ON scan_refreshes BEGIN SELECT RAISE(ABORT,'refresh fault'); END").await?;
    assert!(candidate.bind(&db, &slot, Some(&run)).await.is_err());
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0]);
    assert_eq!(db.list_matchable_torrent_files().await?.remove(0), slot);
    db.execute_raw("DROP TRIGGER reject_refresh").await?;
    let (first, empty_seed) = candidate.bind(&db, &slot, Some(&run)).await?;
    assert!(empty_seed);
    assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
    assert_eq!(
        db.get_torrent_info(&topic).await?.unwrap().state,
        TorrentState::Registered
    );
    let slot = db.list_matchable_torrent_files().await?.remove(0);
    let capacity = crate::storage::capacity::IngestCapacity::configured(Some(2));
    let checked = Rechecked::evaluate(db.clone(), topic, capacity.clone())
        .await?
        .unwrap();
    let (second, _) = candidate.bind(&db, &slot, Some(&run)).await?;
    assert!(checked.publish_for(&db, &first).await.is_err());
    first.acknowledge().await?;
    assert_eq!(run.refresh_page(None).await?.1.len(), 1);
    let takeover = db.discovery(&roots, false).await?;
    let checked = Rechecked::evaluate(db.clone(), topic, capacity)
        .await?
        .unwrap();
    assert!(checked.publish_for(&db, &second).await.is_err());
    assert!(second.before_fallback().await.is_err());
    assert!(second.acknowledge().await.is_err());
    assert!(takeover.finish().await.is_err());
    db.update_torrent_state(&topic, TorrentState::Stopped)
        .await?;
    db.execute_raw(
        "CREATE TRIGGER reject_credit BEFORE UPDATE OF have ON torrent_pieces
        WHEN NEW.have=1 BEGIN SELECT RAISE(ABORT,'credit fault'); END",
    )
    .await?;
    db.pool.close().await;
    let db = OwnDb::connect(&wal).await?;
    let failure = boot(&db).await?;
    assert!(
        failure
            .error
            .as_deref()
            .is_some_and(|e| e.contains("verification pending for 1")),
        "{failure:?}"
    );
    assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
    assert_eq!(db.interrupted_scans().await?.len(), 1);
    db.execute_raw("DROP TRIGGER reject_credit").await?;
    db.pool.close().await;
    let db = OwnDb::connect(&wal).await?;
    let done = boot(&db).await?;
    assert_eq!(done.phase, "done", "{done:?}");
    assert_eq!(done.files_found, 0);
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![1]);
    assert_eq!(
        db.get_torrent_info(&topic).await?.unwrap().state,
        TorrentState::Stopped
    );
    assert!(db.interrupted_scans().await?.is_empty());
    Ok(())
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
    assert!(full.bind(&db, slot, Some(first)).await.is_err());
    let replacement = db.discovery(&roots, false).await?;
    assert!(first.detached_paths().await.is_err());
    let other = slots
        .iter()
        .find(|s| s.info_hash == keeper.info_hash)
        .unwrap();
    assert!(full.bind(&db, other, Some(first)).await.is_err());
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
async fn removed_roots_require_global_coverage_and_the_current_unpaused_lease() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path().canonicalize()?;
    let first = base.join("disc%_1");
    let second = base.join("disc%_10");
    for path in [&first, &second] {
        fs::create_dir(path)?;
    }
    let db = OwnDb::connect_in_memory().await?;
    let roots = [first.display().to_string(), second.display().to_string()];
    let run = db.discovery(&roots, false).await?;
    let stale = db.interrupted_scans().await?.remove(0);
    assert!(run.pause(run.id, run.lease).await?);
    db.detach_locations(None, &roots[..1]).await?;
    fs::rename(&first, base.join("offline"))?;
    fs::write(second.join("wanted"), b"still wanted")?;
    let paused = db.unfinished_scans(None, None).await?.runs.remove(0);
    let scan = DirectoryScan::new(FileStore::new(db.clone()));
    let (progress, _) = mpsc::channel(1);
    let resume = |pending| scan.resume(pending, &progress, mpsc::channel(1).0);
    // A prefix neighbor and a topic-specific exclusion cannot stand in
    // for global removal of the second root.
    sqlx::query(
        "INSERT INTO scan_topic_exclusions(run_id,info_hash,path) VALUES(?,zeroblob(20),?)",
    )
    .bind(run.id)
    .bind(&roots[1])
    .execute(&db.pool)
    .await?;
    let pending = db.saved_scan(paused.id, paused.lease).await?.unwrap();
    assert!(resume(pending).await.is_err());
    db.detach_locations(None, &roots[1..]).await?;
    assert!(resume(stale).await.is_err());
    assert!(db.interrupted_scans().await?.is_empty());
    assert!(db.unfinished_scans(None, None).await?.runs[0].paused);
    let pending = db.saved_scan(paused.id, paused.lease).await?.unwrap();
    let result = resume(pending).await?;
    assert_eq!(result.files_found, 0);
    assert!(result.reconciled().await?.errors.is_empty());
    assert!(db.unfinished_scans(None, None).await?.runs.is_empty());
    assert_eq!(db.count_managed_files().await?, 0);
    Ok(())
}

#[tokio::test]
async fn removed_file_root_does_not_authorize_the_replacement() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path().canonicalize()?;
    let path = base.join("single");
    fs::write(&path, b"old")?;
    let db = OwnDb::connect_in_memory().await?;
    FileStore::new(db.clone()).register_file(&path).await?;
    fs::write(&path, b"changed")?;
    interrupt(&db, &path, false).await?;
    assert!(db.unregister_file_by_path(path.to_str().unwrap()).await?);
    fs::rename(&path, base.join("old"))?;
    fs::create_dir(&path)?;
    fs::write(path.join("different"), b"not requested")?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.files_found, 0);
    assert_eq!(db.count_managed_files().await?, 0);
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
        let run = db.unfinished_scans(None, None).await?.runs.remove(0);
        use btdefrag_web_types::ScanRootIssue;
        assert_eq!(
            run.recovery_issue,
            Some(if replaced {
                ScanRootIssue::Changed
            } else {
                ScanRootIssue::Unavailable
            })
        );
        assert!(!run.discovery_pending);
    }
    fs::rename(&root, tmp.path().join("replacement"))?;
    fs::rename(&offline, &root)?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done");
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}
