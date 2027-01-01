use super::*;
use crate::db::own::discovery::Refresh;
use crate::swarm::commands::FileRef;
use std::time::Duration;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(5);

/// A read error inside a measured piece is not evidence of bad content.
/// Publish healthy pieces now, but only consume the receipt after a
/// complete pass. Recovery must work without another candidate match.
#[tokio::test]
async fn interrupted_piece_read_withdraws_only_that_piece_and_replays_on_reopen()
-> anyhow::Result<()> {
    interrupted_read(true).await
}

#[tokio::test]
async fn transient_read_retries_in_process_and_serves_inbox_during_backoff() -> anyhow::Result<()> {
    interrupted_read(false).await
}

async fn interrupted_read(exhaust: bool) -> anyhow::Result<()> {
    use crate::db::own::matching::Rechecked;
    use crate::storage::file_store::RegisterResult;
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let wal = root.join("catalog.db");
    let empty = root.join("empty");
    std::fs::create_dir(&empty)?;
    let roots = [empty.display().to_string()];
    let db = OwnDb::connect(&wal).await?;
    let routes = SwarmRoutes::default();
    let mut catalog = SeedCatalog::new(
        db.clone(),
        routes.clone(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .http_seeding(true);
    let mut raw = b"d4:infod6:lengthi49152e4:name1:x12:piece lengthi16384e6:pieces60:".to_vec();
    raw.extend(Sha1::digest([7; 16384]).repeat(3));
    raw.extend(b"ee");
    let meta = crate::torrent::Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    catalog.register_metainfo(meta, None, None, None).await?;
    let path = root.join("partial");
    let mut bytes = vec![7; 49152];
    bytes[32768] = 1; // deterministic mismatch even after recovery
    std::fs::write(&path, bytes)?;
    let RegisterResult::Registered(id) = catalog.register_file(&path).await? else {
        panic!()
    };
    let candidate = db
        .find_managed_files_for_scanned(&[(id, path.display().to_string())])
        .await?
        .pop()
        .unwrap();
    let run = db.discovery(&roots, false).await?;
    let slot = db.list_matchable_torrent_files().await?.remove(0);
    candidate.bind(&db, &slot, Some(&run)).await?;
    db.mark_pieces_have(&topic, &[0, 1, 2]).await?;
    let (progress, _) = mpsc::channel(1);
    let pass = catalog
        .begin_reconciliation(
            ScanResult {
                pending: Some(run),
                ..Default::default()
            },
            &progress,
        )
        .await?;
    let mut pending = catalog.apply_scan(pass, Ok(()), Ok(0));
    let mut start = tokio::time::Instant::now();
    for _ in 0..if exhaust { 2 } else { 1 } {
        let check = pending.next().await?.unwrap();
        let checked = Rechecked::evaluate_with(
            db.clone(),
            topic,
            crate::storage::capacity::IngestCapacity::configured(Some(2)),
            |layout, i, extent| {
                if i == 1 {
                    return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
                }
                layout.read_available_piece(i, extent)
            },
            Default::default(),
        )
        .await?;
        let confirmed = checked.unwrap().confirm().await?;
        let outcome = catalog.publish_check(&check.refresh, Some(confirmed)).await;
        assert_eq!(outcome.as_ref().unwrap(), &VerificationRead::Interrupted);
        start = tokio::time::Instant::now();
        pending.record(check, outcome).await?;
    }
    if !exhaust {
        let check = pending.next().await?.unwrap();
        let (tx, rx) = CommandQueue::channel(1);
        let (events, _) = tokio::sync::broadcast::channel(8);
        let mut actor = SeedingLoop::new(catalog, rx, events);
        let (reply, mut busy) = oneshot::channel();
        tx.send(Command::Scan {
            paths: roots.to_vec(),
            include_dotfiles: false,
            fast: false,
            include_paths: false,
            progress_tx: progress,
            reply,
        })
        .await
        .unwrap();
        let mut retry = Box::pin(actor.refresh_scan_topic(&check, Default::default()));
        assert!(futures::poll!(&mut retry).is_pending());
        assert!(busy.try_recv()?.is_err());
        drop(tx);
        let outcome = timeout(LIMIT, retry).await?;
        assert!(start.elapsed() >= Duration::from_millis(250));
        assert_eq!(outcome.as_ref().unwrap(), &VerificationRead::Complete);
        pending.record(check, outcome).await?;
        assert!(pending.next().await?.is_none());
        let done = pending.finish()?.reconciled().await?;
        assert!(done.errors.is_empty(), "{:?}", done.errors);
        assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 1]);
        assert!(db.interrupted_scans().await?.is_empty());
        return Ok(());
    }
    assert!(pending.next().await?.is_none());
    assert!(pending.finish()?.reconciled().await.is_err());
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0]);
    assert!(routes.http_seed(&topic).await.is_some());
    assert_eq!(db.interrupted_scans().await?.len(), 1);
    catalog.stop_torrent(&topic).await?;
    drop(catalog);
    drop(db);

    let db = OwnDb::connect(&wal).await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        routes.clone(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .http_seeding(true);
    let run = db.discovery(&roots, false).await?;
    let pass = catalog
        .begin_reconciliation(
            ScanResult {
                pending: Some(run),
                ..Default::default()
            },
            &progress,
        )
        .await?;
    let done = catalog
        .finish_scan(pass, Ok(()))
        .await?
        .reconciled()
        .await?;
    assert!(done.errors.is_empty(), "{:?}", done.errors);
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 1]);
    assert!(db.interrupted_scans().await?.is_empty());
    assert!(routes.http_seed(&topic).await.is_none());
    Ok(())
}

/// A complete leading file and zero-length middle slot are absent from
/// the probe list. Recheck by file index, not compressed probe position.
#[tokio::test]
async fn sparse_target_recheck_rejects_new_binding_and_active_download() -> anyhow::Result<()> {
    use crate::db::own::DownloadInput;
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let path = root.join("copy");
    std::fs::write(&path, [7; 16384])?;
    let db = OwnDb::connect_in_memory().await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    catalog.register_file(&path).await?;
    let (id, disk_path) = db.find_managed_files_by_size(16384).await?.remove(0);
    let mut topics = Vec::new();
    for name in ['x', 'y'] {
        let mut raw = b"d4:infod5:filesl".to_vec();
        for (i, size) in [16384, 16384, 0, 16384].into_iter().enumerate() {
            raw.extend(format!("d6:lengthi{size}e4:pathl1:{i}ee").as_bytes());
        }
        raw.extend(format!("e4:name1:{name}12:piece lengthi16384e6:pieces60:").as_bytes());
        raw.extend(Sha1::digest([7; 16384]).repeat(3));
        raw.extend(b"ee");
        let meta = crate::torrent::Metainfo::parse(&raw)?;
        let topic = meta.info_hash;
        db.register_manifest(&meta, &[1; 20], None, None).await?;
        db.replace_torrent_file_binding(&topic, 0, id, &disk_path, "0")
            .await?;
        db.mark_pieces_have(&topic, &[0]).await?;
        topics.push(topic);
    }
    let (progress, _) = mpsc::channel(1);
    let result = catalog
        .directory_scan()
        .scan_directories(&[root.display().to_string()], false, &progress)
        .await?;
    let mut pass = catalog.begin_reconciliation(result, &progress).await?;
    let search = catalog.prepare_scan_search(&mut pass).await?.unwrap();
    let checked = search.evaluate().await?;
    let checked = catalog
        .search_current(&pass, checked)
        .await?
        .expect("unchanged sparse layouts");
    db.replace_torrent_file_binding(&topics[1], 3, id, &disk_path, "3")
        .await?;
    assert!(catalog.search_current(&pass, checked).await?.is_none());
    let search = catalog.prepare_scan_search(&mut pass).await?.unwrap();
    let checked = search.evaluate().await?;
    let all = db.list_matchable_torrent_files().await?;
    let expected = topics
        .iter()
        .map(|topic| all.iter().find(|s| s.info_hash == *topic).unwrap())
        .collect::<Vec<_>>();
    let download = db
        .create_download(
            "target",
            16384,
            &[DownloadInput {
                info_hash: topics[0],
                file_index: 1,
                file_offset: 16384,
                torrent: None,
                direct: None,
            }],
        )
        .await?;
    assert!(catalog.search_current(&pass, checked).await?.is_none());
    assert!(db.matchable_topic(expected[0]).await?.is_empty());
    assert_eq!(
        db.matchable_topic(expected[1]).await?,
        db.list_matchable_torrent_files().await?
    );
    assert!(db.cancel_resumable_download(download).await?);
    assert_eq!(db.matchable_topic(expected[0]).await?.len(), 4);
    db.update_torrent_state(&topics[0], crate::db::own::TorrentState::Stopped)
        .await?;
    assert!(db.matchable_topic(expected[0]).await?.is_empty());
    Ok(())
}

/// A miss belongs to one target fingerprint, not to the file forever.
#[tokio::test]
async fn new_target_reconsiders_a_cached_miss() -> anyhow::Result<()> {
    use sha1::{Digest, Sha1};
    let db = OwnDb::connect_in_memory().await?;
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("same-input");
    std::fs::write(&path, [8; 16384])?;
    let (progress, _) = mpsc::channel(1);
    let roots = [path.display().to_string()];
    let (tx, rx) = CommandQueue::channel(1);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    for byte in [7, 8] {
        let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
        raw.extend(Sha1::digest([byte; 16384]));
        raw.extend(b"ee");
        let meta = crate::torrent::Metainfo::parse(&raw)?;
        db.register_manifest(&meta, &[1; 20], None, None).await?;
        let result = actor
            .catalog
            .directory_scan()
            .scan_directories(&roots, false, &progress)
            .await?;
        let mut pass = actor
            .catalog
            .begin_reconciliation(result, &progress)
            .await?;
        let evidence = actor.match_scan(&mut pass).await;
        let done = actor.catalog.finish_scan(pass, evidence).await?;
        assert!(done.errors.is_empty(), "{:?}", done.errors);
        assert_eq!(
            db.count_have_pieces(&meta.info_hash).await?.0,
            u32::from(byte == 8)
        );
    }
    drop(tx);
    Ok(())
}

/// A continuously toggled *target* cannot use a mixed snapshot. Each
/// fresh worker starts with another command ready on the current-thread
/// runtime. Exhaustion must leave a recoverable run, not a false success.
#[tokio::test]
async fn continuous_target_changes_defer_matching_without_losing_the_scan() -> anyhow::Result<()> {
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let partial = root.join("partial");
    std::fs::write(&partial, [7; 16384])?;
    let mut raw = b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
    raw.extend(Sha1::digest([7; 16384]).repeat(2));
    raw.extend(b"ee");
    let meta = crate::torrent::Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    let db = OwnDb::connect_in_memory().await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    catalog.register_file(&partial).await?;
    catalog.register_metainfo(meta, None, None, None).await?;
    assert_eq!(db.count_have_pieces(&topic).await?, (1, 2));
    let complete = root.join("complete");
    std::fs::write(&complete, [7; 32768])?;
    let roots = [complete.display().to_string()];
    let (progress, _) = mpsc::channel(1);
    let (tx, rx) = CommandQueue::channel(16);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    for churn in [true, false] {
        let (edits, _) = mpsc::channel(1);
        let result = actor
            .catalog
            .directory_scan()
            .run(&roots, false, &progress, Some(edits), false)
            .await?;
        let mut pass = actor
            .catalog
            .begin_reconciliation(result, &progress)
            .await?;
        if churn {
            let controls = async {
                loop {
                    let (reply, _) = oneshot::channel();
                    tx.send(Command::StopTorrent {
                        info_hash: topic,
                        reply,
                    })
                    .await
                    .unwrap();
                    let (reply, _) = oneshot::channel();
                    tx.send(Command::StartTorrent {
                        info_hash: topic,
                        reply,
                    })
                    .await
                    .unwrap();
                }
            };
            let failed = tokio::select! {
                biased;
                _=controls=>unreachable!(),
                result=timeout(LIMIT,actor.match_scan(&mut pass))=>result?,
            };
            let Err(error) = failed else {
                panic!("accepted a constantly changing target")
            };
            assert!(error.to_string().contains("kept changing"), "{error:#}");
            assert_eq!(pass.activity.sample().1.attempt, 4);
            assert!(actor.catalog.finish_scan(pass, Err(error)).await.is_err());
            assert_eq!(db.interrupted_scans().await?.len(), 1);
            assert_eq!(db.count_have_pieces(&topic).await?, (1, 2));
            while let Ok(command) = actor.rx.try_recv() {
                actor.handle_command(command).await;
            }
        } else {
            let evidence = actor.match_scan(&mut pass).await;
            let done = actor
                .catalog
                .finish_scan(pass, evidence)
                .await?
                .reconciled()
                .await?;
            assert!(done.errors.is_empty(), "{:?}", done.errors);
            assert_eq!(db.count_have_pieces(&topic).await?, (2, 2));
            assert!(db.interrupted_scans().await?.is_empty());
        }
    }
    Ok(())
}

/// The recheck may span thousands of SQL reads. Hold its first checkout
/// and force a control to be dispatched while that read is still pending.
#[tokio::test]
async fn revalidation_keeps_unrelated_seeding_controls_but_rejects_removal() -> anyhow::Result<()> {
    use sha1::{Digest, Sha1};
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    let db = OwnDb::new(pool.clone());
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let meta = |byte: u8| {
        let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
        raw.extend(Sha1::digest([byte; 16384]));
        raw.extend(b"ee");
        crate::torrent::Metainfo::parse(&raw)
    };
    let old = meta(8)?;
    let topic = old.info_hash;
    let old_path = root.join("already-complete");
    std::fs::write(&old_path, [8; 16384])?;
    catalog.register_file(&old_path).await?;
    catalog.register_metainfo(old, None, None, None).await?;
    let next = meta(7)?;
    db.register_manifest(&next, &[1; 20], None, None).await?;
    let path = root.join("new-candidate");
    std::fs::write(&path, [7; 16384])?;
    let (progress, _) = mpsc::channel(1);
    let roots = vec![root.display().to_string()];
    let scan = catalog
        .directory_scan()
        .scan_directories(&roots, false, &progress)
        .await?;
    let mut pass = catalog.begin_reconciliation(scan, &progress).await?;
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let snapshot = actor.catalog.scan_snapshot(&pass).await?;
    assert!(!snapshot.affected(&[topic].into_iter().collect()));
    assert!(snapshot.affected(&[next.info_hash].into_iter().collect()));
    let search = actor
        .catalog
        .prepare_snapshot(&mut pass, snapshot)?
        .unwrap();
    let mut evidence = search.evaluate().await?;
    for turn in 0..8 {
        let held = pool.acquire().await?;
        let (reply, changed) = oneshot::channel();
        tx.send(if turn % 2 == 0 {
            Command::StopTorrent {
                info_hash: topic,
                reply,
            }
        } else {
            Command::StartTorrent {
                info_hash: topic,
                reply,
            }
        })
        .await
        .unwrap();
        let mut check = Box::pin(actor.revalidate_scan(&mut pass, evidence));
        assert!(futures::poll!(&mut check).is_pending());
        drop(held);
        evidence = timeout(LIMIT, check)
            .await??
            .expect("unrelated seeding invalidated search");
        timeout(LIMIT, changed).await???;
    }

    let held = pool.acquire().await?;
    let (reply, busy) = oneshot::channel();
    tx.send(Command::Scan {
        paths: roots,
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx: progress,
        reply,
    })
    .await
    .unwrap();
    let mut check = Box::pin(actor.revalidate_scan(&mut pass, evidence));
    assert!(futures::poll!(&mut check).is_pending());
    assert!(timeout(LIMIT, busy).await??.is_err());
    let (reply, removed) = oneshot::channel();
    tx.send(Command::UnregisterFile {
        file: FileRef::Path(path),
        reply,
    })
    .await
    .unwrap();
    assert!(futures::poll!(&mut check).is_pending());
    drop(held);
    assert!(timeout(LIMIT, check).await??.is_none());
    assert!(timeout(LIMIT, removed).await???.0);
    let fresh = actor.match_scan(&mut pass).await;
    let done = actor.catalog.finish_scan(pass, fresh).await?;
    assert!(done.errors.is_empty(), "{:?}", done.errors);
    assert_eq!(db.count_have_pieces(&next.info_hash).await?.0, 0);
    assert_eq!(db.count_have_pieces(&topic).await?.0, 1);
    Ok(())
}

/// Hold the only SQLite connection after registration. An unrelated scan
/// admission must still receive its busy reply before even the first lookup
/// can finish. The path list must survive the worker round-trip intact.
#[tokio::test]
async fn repair_lookup_yields_the_command_inbox_with_the_only_reader_held() -> anyhow::Result<()> {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    let db = OwnDb::new(pool.clone());
    let catalog = SeedCatalog::new(
        db,
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let held = pool.acquire().await?;
    let task = tokio::spawn(async move { actor.repair_memberships(&Default::default()).await });
    let (reply, busy) = oneshot::channel();
    let (progress_tx, _) = mpsc::channel(1);
    tx.send(Command::Scan {
        paths: vec![".".into()],
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx,
        reply,
    })
    .await
    .unwrap();
    let Err(error) = timeout(LIMIT, busy).await?? else {
        panic!("second scan admitted")
    };
    assert!(error.to_string().contains("already running"));
    assert!(!task.is_finished());
    drop(held);
    assert_eq!(timeout(LIMIT, task).await???, 0);
    Ok(())
}

#[tokio::test]
async fn waiting_for_scan_inputs_does_not_block_the_command_inbox() -> anyhow::Result<()> {
    use sha1::{Digest, Sha1};
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    let db = OwnDb::new(pool.clone());
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    std::fs::write(root.join("renamed"), [7; 16384])?;
    let mut raw = b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
    raw.extend(Sha1::digest([7; 16384]).repeat(2));
    raw.extend(b"ee");
    let meta = crate::torrent::Metainfo::parse(&raw)?;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let (progress, _) = mpsc::channel(1);
    let roots = vec![root.display().to_string()];
    let scan = catalog
        .directory_scan()
        .scan_directories(&roots, false, &progress)
        .await?;
    let seen = scan.seen_files.clone();
    let mut pass = catalog.begin_reconciliation(scan, &progress).await?;
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let held = pool.acquire().await?;
    let task = tokio::spawn(async move {
        let evidence = actor.match_scan(&mut pass).await;
        actor.catalog.finish_scan(pass, evidence).await
    });
    let (reply, busy) = oneshot::channel();
    tx.send(Command::Scan {
        paths: roots,
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx: progress,
        reply,
    })
    .await
    .unwrap();
    let Err(error) = timeout(LIMIT, busy).await?? else {
        panic!("concurrent scan admitted")
    };
    assert!(error.to_string().contains("already running"));
    assert!(!task.is_finished());
    drop(held);
    let result = timeout(LIMIT, task).await???;
    assert_eq!(result.seen_files, seen);
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(db.get_have_piece_indices(&meta.info_hash).await?, vec![0]);
    Ok(())
}

#[tokio::test]
async fn interrupted_search_retains_run_but_a_disappeared_candidate_does_not() -> anyhow::Result<()>
{
    use std::fs;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let file = root.join("candidate");
    use sha1::{Digest, Sha1};
    fs::write(&file, [7; 16384])?;
    let db = OwnDb::connect_in_memory().await?;
    let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    raw.extend(Sha1::digest([7; 16384]));
    raw.extend(b"ee");
    let meta = crate::torrent::Metainfo::parse(&raw)?;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        std::sync::Arc::new(TrackerClient::new()),
    );
    let roots = [root.display().to_string()];
    let (progress, _) = mpsc::channel(1);
    for fail in [true, false] {
        let (tx, _) = mpsc::channel(1);
        let result = catalog
            .directory_scan()
            .run(&roots, false, &progress, Some(tx), false)
            .await?;
        let mut pass = catalog.begin_reconciliation(result, &progress).await?;
        if fail {
            let failed = catalog
                .finish_scan(pass, Err(anyhow::anyhow!("worker interrupted")))
                .await;
            assert!(failed.is_err());
            assert_eq!(db.interrupted_scans().await?.len(), 1);
        } else {
            let search = catalog.prepare_scan_search(&mut pass).await?.unwrap();
            fs::remove_file(&file)?;
            let mut evidence = search.evaluate().await?;
            catalog.apply_search(&mut pass, &mut evidence).await;
            let result = catalog
                .finish_scan(pass, Ok(()))
                .await?
                .reconciled()
                .await?;
            assert!(!result.errors.is_empty());
            assert!(db.interrupted_scans().await?.is_empty());
        }
    }
    Ok(())
}

/// Saturate the blocking pool before the final pass. Publication must not
/// clear persisted credit early, and stop must not queue behind piece reads.
#[test]
fn final_verification_serves_controls_and_never_reopens_a_stopped_view() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    for before_stamps in [false, true] {
        runtime.block_on(stop_during_verification(before_stamps))?;
    }
    Ok(())
}
async fn stop_during_verification(before_stamps: bool) -> anyhow::Result<()> {
    use crate::db::own::TorrentState;
    use sha1::{Digest, Sha1};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("renamed");
    std::fs::write(&path, [7; 32768])?;
    let mut raw = b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
    raw.extend(Sha1::digest([7; 16384]).repeat(2));
    raw.extend(b"ee");
    let meta = crate::torrent::Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    let db = OwnDb::connect_in_memory().await?;
    let routes = SwarmRoutes::default();
    let mut catalog = SeedCatalog::new(
        db.clone(),
        routes.clone(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .http_seeding(true);
    catalog.register_file(&path).await?;
    catalog.register_metainfo(meta, None, None, None).await?;
    assert!(routes.http_seed(&topic).await.is_some());
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let prepared = if before_stamps {
        Some(
            actor
                .catalog
                .final_check(&Refresh::inline(topic), Default::default())
                .await?
                .expect("eligible proof"),
        )
    } else {
        None
    };
    let (release, held) = oneshot::channel::<()>();
    let (ready, started) = oneshot::channel();
    let block = tokio::task::spawn_blocking(move || {
        let _ = ready.send(());
        let _ = held.blocking_recv();
    });
    timeout(LIMIT, started).await??;
    let task = tokio::spawn(async move {
        let ticket = Refresh::inline(topic);
        match prepared {
            Some(evidence) => {
                actor
                    .finish_verification(
                        &ticket,
                        Some(evidence),
                        Overlap::default(),
                        Default::default(),
                    )
                    .await
            }
            None => {
                actor
                    .refresh_scan_topic(&Check::from(ticket), Default::default())
                    .await
            }
        }
    });
    let (reply, removed) = oneshot::channel();
    tx.send(Command::UnregisterFile {
        file: FileRef::Id(i64::MAX),
        reply,
    })
    .await
    .unwrap();
    assert!(!timeout(LIMIT, removed).await???.0);
    assert_eq!(db.count_have_pieces(&topic).await?.0, 2);
    assert!(routes.http_seed(&topic).await.is_some());
    let (reply, stopped) = oneshot::channel();
    tx.send(Command::StopTorrent {
        info_hash: topic,
        reply,
    })
    .await
    .unwrap();
    timeout(LIMIT, stopped).await???;
    assert!(!task.is_finished());
    assert!(routes.http_seed(&topic).await.is_none());
    std::fs::write(&path, [7; 16384])?;
    release.send(()).unwrap();
    block.await?;
    timeout(LIMIT, task).await???;
    assert!(routes.http_seed(&topic).await.is_none());
    assert_eq!(
        db.get_torrent_info(&topic).await?.unwrap().state,
        TorrentState::Stopped
    );
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0]);
    Ok(())
}

/// Freeze only the blocking pool after registration. A command can finish
/// before the search returns, and a removed winner cannot be re-imported.
#[test]
fn partial_final_publication_rebuilds_after_a_control_without_losing_receipts() -> anyhow::Result<()>
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(interrupt_final_binding())
}

async fn interrupt_final_binding() -> anyhow::Result<()> {
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let db = OwnDb::connect_in_memory().await?;
    let mut topics = Vec::new();
    for byte in [7u8, 8, 9] {
        let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
        let bytes = [byte; 16384];
        raw.extend(Sha1::digest(bytes));
        raw.extend(b"ee");
        let meta = crate::torrent::Metainfo::parse(&raw)?;
        topics.push(meta.info_hash);
        db.register_manifest(&meta, &[1; 20], None, None).await?;
        std::fs::write(root.join(byte.to_string()), bytes)?;
    }
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    let result = catalog
        .directory_scan()
        .run(
            &[root.display().to_string()],
            false,
            &progress,
            Some(tx),
            false,
        )
        .await?;
    let run = result.pending.clone().unwrap();
    let mut pass = catalog.begin_reconciliation(result, &progress).await?;
    let mut evidence = catalog
        .prepare_scan_search(&mut pass)
        .await?
        .unwrap()
        .evaluate()
        .await?;
    let progress = pass.activity.sample().1;
    assert_eq!(progress.candidates_total, 3);
    assert_eq!(progress.candidates_checked, 3);
    assert_eq!(progress.active_probes, 0);
    let first = evidence.bindings(&mut pass).next().unwrap();
    let checked = first.check().await?;
    first
        .publish(&catalog, &mut pass, checked, &mut Default::default())
        .await;
    let tickets = run.refresh_page(None).await?.1;
    assert_eq!(tickets.len(), 1);
    // Removing an unrelated identity invalidates the whole search. The
    // remaining two candidates still exist, so writer guards alone would
    // not prevent stale publication.
    let unrelated = root.join("other");
    std::fs::write(&unrelated, b"other")?;
    catalog.register_file(&unrelated).await?;
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let (release, held) = oneshot::channel::<()>();
    let (ready, started) = oneshot::channel();
    let block = tokio::task::spawn_blocking(move || {
        let _ = ready.send(());
        let _ = held.blocking_recv();
    });
    timeout(LIMIT, started).await??;
    let task = tokio::spawn(async move {
        let current = actor.bind_scan(&mut pass, evidence).await?;
        anyhow::Ok((actor, pass, current))
    });
    let (reply, removed) = oneshot::channel();
    tx.send(Command::UnregisterFile {
        file: FileRef::Path(unrelated),
        reply,
    })
    .await
    .unwrap();
    assert!(timeout(LIMIT, removed).await???.0);
    assert!(!task.is_finished());
    release.send(()).unwrap();
    block.await?;
    let (mut actor, mut pass, current) = timeout(LIMIT, task).await???;
    assert!(!current);
    let after = run.refresh_page(None).await?.1;
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].topic, tickets[0].topic);
    let matching = actor.match_scan(&mut pass).await;
    assert_eq!(run.refresh_page(None).await?.1.len(), 3);
    let done = actor
        .catalog
        .finish_scan(pass, matching)
        .await?
        .reconciled()
        .await?;
    assert!(done.errors.is_empty(), "{:?}", done.errors);
    for topic in topics {
        assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0]);
    }
    Ok(())
}

#[test]
fn relocation_serves_controls_and_rolls_back_a_failed_prune() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    for remove in [true, false] {
        runtime.block_on(relocate_during_control(remove))?;
    }
    Ok(())
}

async fn relocate_during_control(remove: bool) -> anyhow::Result<()> {
    use sha1::{Digest, Sha1};
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let old = root.join("old");
    let moved = root.join("new");
    std::fs::write(&old, [9; 16384])?;
    let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    raw.extend(Sha1::digest([9; 16384]));
    raw.extend(b"ee");
    let meta = crate::torrent::Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    let db = OwnDb::connect_in_memory().await?;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    catalog.register_file(&old).await?;
    let (id, path) = db.find_managed_files_by_size(16384).await?.remove(0);
    db.replace_torrent_file_binding(&topic, 0, id, &path, &meta.name)
        .await?;
    db.mark_pieces_have(&topic, &[0]).await?;
    std::fs::rename(&old, &moved)?;
    let (progress, _) = mpsc::channel(1);
    // Use the durable registration lane, not the inline catalog scan.
    // A same-identity move is additive and needs no edit acknowledgement.
    let (edits, _rx) = mpsc::channel(1);
    let scan = catalog.directory_scan();
    let roots = [root.display().to_string()];
    let result = timeout(
        LIMIT,
        scan.run(&roots, false, &progress, Some(edits.clone()), false),
    )
    .await??;
    let run = result.pending.clone().unwrap();
    let mut pass = catalog.begin_reconciliation(result, &progress).await?;
    let mut snapshot = catalog.scan_snapshot(&pass).await?;
    if !remove {
        db.execute_raw("CREATE TRIGGER refuse_prune BEFORE DELETE ON file_locations BEGIN SELECT RAISE(ABORT,'prune failed'); END").await?;
    }
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let (release, held) = oneshot::channel::<()>();
    let (ready, started) = oneshot::channel();
    let block = tokio::task::spawn_blocking(move || {
        let _ = ready.send(());
        let _ = held.blocking_recv();
    });
    timeout(LIMIT, started).await??;
    let task = tokio::spawn(async move {
        let current = actor.relocate_scan(&mut pass, &mut snapshot).await?;
        anyhow::Ok((actor, pass, current))
    });
    let (reply, removed) = oneshot::channel();
    tx.send(Command::UnregisterFile {
        file: if remove {
            FileRef::Path(moved.clone())
        } else {
            FileRef::Id(i64::MAX)
        },
        reply,
    })
    .await
    .unwrap();
    assert_eq!(timeout(LIMIT, removed).await???.0, remove);
    assert!(!task.is_finished());
    release.send(()).unwrap();
    block.await?;
    let (mut actor, pass, current) = timeout(LIMIT, task).await???;
    assert_eq!(current, !remove);
    assert!(run.refresh_page(None).await?.1.is_empty());
    if remove {
        assert!(
            db.find_managed_files_by_size(16384)
                .await?
                .iter()
                .all(|(_, p)| p != moved.to_str().unwrap())
        );
        return Ok(());
    }
    assert_eq!(
        db.list_matchable_torrent_files().await?[0]
            .current_disk_path
            .as_deref(),
        old.to_str()
    );
    assert_eq!(db.find_managed_files_by_size(16384).await?.len(), 2);
    assert!(actor.catalog.finish_scan(pass, Ok(())).await.is_err());
    db.execute_raw("DROP TRIGGER refuse_prune").await?;
    let retry = timeout(
        LIMIT,
        scan.run(&roots, false, &progress, Some(edits), false),
    )
    .await??;
    let mut pass = actor.catalog.begin_reconciliation(retry, &progress).await?;
    let checked = actor.match_scan(&mut pass).await;
    actor.catalog.finish_scan(pass, checked).await?;
    assert_eq!(
        db.find_managed_files_by_size(16384).await?,
        vec![(id, moved.display().to_string())]
    );
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0]);
    Ok(())
}

#[test]
fn scan_probe_services_removal_and_reselects_surviving_partial() -> anyhow::Result<()> {
    use sha1::{Digest, Sha1};
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            for scoped in [false, true] {
                let dir = tempfile::tempdir()?;
                let root = dir.path().canonicalize()?;
                let complete = root.join("complete");
                let short = root.join("partial");
                std::fs::write(&complete, [7; 32768])?;
                std::fs::write(&short, [7; 16384])?;
                let mut raw =
                    b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
                raw.extend(Sha1::digest([7; 16384]).repeat(2));
                raw.extend(b"ee");
                let meta = crate::torrent::Metainfo::parse(&raw)?;
                let db = OwnDb::connect_in_memory().await?;
                db.register_manifest(&meta, &[1; 20], None, None).await?;
                let mut catalog = SeedCatalog::new(
                    db.clone(),
                    SwarmRoutes::default(),
                    [1; 20],
                    None,
                    Arc::new(TrackerClient::new()),
                );
                let (progress, _rx) = mpsc::channel(64);
                let result = catalog
                    .directory_scan()
                    .scan_directories(&[root.display().to_string()], false, &progress)
                    .await?;
                assert_eq!(result.seen_files.len(), 2);
                let mut retained = Vec::new();
                if scoped {
                    // The other topic keeps the exact location registered.
                    // Only this scan's per-topic exclusion prevents rebinding it.
                    let pos = raw.windows(7).position(|s| s == b"name1:x").unwrap();
                    raw[pos + 6] = b'y';
                    let other = crate::torrent::Metainfo::parse(&raw)?;
                    db.register_manifest(&other, &[1; 20], None, None).await?;
                    let (id, path) = db.find_managed_files_by_size(32768).await?.remove(0);
                    for torrent in [&meta, &other] {
                        db.replace_torrent_file_binding(
                            &torrent.info_hash,
                            0,
                            id,
                            &path,
                            &torrent.name,
                        )
                        .await?;
                    }
                    db.mark_pieces_have(&other.info_hash, &[0, 1]).await?;
                    retained.push(other.info_hash.to_vec());
                }
                let mut pass = catalog.begin_reconciliation(result, &progress).await?;
                let (tx, rx) = CommandQueue::channel(2);
                let (events, _) = tokio::sync::broadcast::channel(8);
                let mut actor = SeedingLoop::new(catalog, rx, events);
                let (release, held) = oneshot::channel::<()>();
                let (ready, started) = oneshot::channel();
                let block = tokio::task::spawn_blocking(move || {
                    let _ = ready.send(());
                    let _ = held.blocking_recv();
                });
                timeout(LIMIT, started).await??;
                let task = tokio::spawn(async move {
                    let evidence = actor.match_scan(&mut pass).await;
                    actor.catalog.finish_scan(pass, evidence).await
                });
                if scoped {
                    let (reply, detached) = oneshot::channel();
                    tx.send(Command::DetachPaths {
                        info_hash: Some(meta.info_hash),
                        paths: vec![complete.display().to_string()],
                        reply,
                    })
                    .await
                    .unwrap();
                    timeout(LIMIT, detached).await???;
                } else {
                    let (reply, removed) = oneshot::channel();
                    tx.send(Command::UnregisterFile {
                        file: FileRef::Path(complete.clone()),
                        reply,
                    })
                    .await
                    .unwrap();
                    assert!(timeout(LIMIT, removed).await???.0);
                }
                assert!(!task.is_finished());
                release.send(()).unwrap();
                block.await?;
                let result = timeout(LIMIT, task).await???;
                assert!(result.errors.is_empty(), "{:?}", result.errors);
                assert_eq!(db.count_have_pieces(&meta.info_hash).await?, (1, 2));
                assert_eq!(
                    db.find_torrents_by_disk_path(complete.to_str().unwrap())
                        .await?,
                    retained
                );
                assert_eq!(
                    db.find_torrents_by_disk_path(short.to_str().unwrap())
                        .await?,
                    vec![meta.info_hash.to_vec()]
                );
                assert_eq!(
                    db.find_managed_files_by_size(32768).await?.len(),
                    usize::from(scoped)
                );
            }
            Ok(())
        })
}

/// Hold Tokio's sole blocking slot. A two-piece target with only one
/// piece on disk requires the non-exact index even if the path disappears.
/// No clock-based assumptions about the cost of hashing small fixtures.
#[test]
fn removal_and_shutdown_during_blocked_candidate_evaluation() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            for (explicit, workers) in [false, true]
                .into_iter()
                .flat_map(|explicit| [1, 24].map(|workers| (explicit, workers)))
            {
                let dir = tempfile::tempdir()?;
                let root = dir.path().canonicalize()?;
                let path = root.join("x");
                let bytes = vec![7; 16384];
                std::fs::write(&path, &bytes)?;
                use sha1::{Digest, Sha1};
                let mut raw =
                    b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
                raw.extend(Sha1::digest(&bytes));
                raw.extend(Sha1::digest(&bytes));
                raw.extend(b"ee");
                let torrent = root.join("x.torrent");
                std::fs::write(&torrent, &raw)?;
                let db = OwnDb::connect_in_memory().await?;
                let catalog = SeedCatalog::new(
                    db.clone(),
                    SwarmRoutes::default(),
                    [1; 20],
                    None,
                    Arc::new(TrackerClient::new()),
                )
                .with_scan_workers(Some(workers));
                catalog.register_file(&path).await?;
                let (tx, rx) = CommandQueue::channel(2);
                let (events, _) = tokio::sync::broadcast::channel(8);
                let actor = tokio::spawn(SeedingLoop::new(catalog, rx, events).run());
                let (release, held) = oneshot::channel::<()>();
                let (ready, started) = oneshot::channel();
                let block = tokio::task::spawn_blocking(move || {
                    let _ = ready.send(());
                    let _ = held.blocking_recv();
                });
                timeout(LIMIT, started).await??;
                let (progress_tx, mut progress) = mpsc::channel(16);
                let (reply, mut added) = tx.manifest_reply().await;
                tx.send(Command::AddTorrent {
                    torrent_path: torrent.display().to_string(),
                    data_directory: explicit.then(|| root.display().to_string()),
                    progress_tx,
                    reply,
                })
                .await
                .unwrap();
                for phase in ["parsing", "resolving"] {
                    assert_eq!(timeout(LIMIT, progress.recv()).await?.unwrap().phase, phase);
                }

                // A second upload can search ahead with spare probe capacity.
                // Publication waits for the first, and neither blocks removal.
                let second = root.join("y.torrent");
                let pos = raw.windows(7).position(|s| s == b"name1:x").unwrap();
                raw[pos + 6] = b'y';
                std::fs::write(&second, raw)?;
                let (reply, mut queued) = tx.manifest_reply().await;
                let (reply, admitted) = reply.with_admission();
                let (progress_tx, mut later) = mpsc::channel(16);
                tx.send(Command::AddTorrent {
                    torrent_path: second.display().to_string(),
                    data_directory: None,
                    progress_tx,
                    reply,
                })
                .await
                .unwrap();
                assert_eq!(
                    timeout(LIMIT, later.recv()).await?.unwrap().phase,
                    "parsing"
                );
                let reads = timeout(LIMIT, admitted).await??;
                assert_eq!(reads.checks(), 0);
                assert!(futures::poll!(&mut queued).is_pending());
                if workers > 1 {
                    assert_eq!(
                        timeout(LIMIT, later.recv()).await?.unwrap().phase,
                        "resolving"
                    );
                }
                assert!(later.try_recv().is_err());
                // Both slots are occupied. An additional producer must wait
                // outside the command queue while unrelated controls run.
                let waiting = tx.clone();
                let mut third = Box::pin(waiting.manifest_reply());
                assert!(futures::poll!(&mut third).is_pending());
                let (reply, removed) = oneshot::channel();
                tx.send(Command::UnregisterFile {
                    file: FileRef::Path(path),
                    reply,
                })
                .await
                .unwrap();
                assert!(timeout(LIMIT, removed).await???.0);
                assert!(matches!(
                    added.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                assert!(matches!(
                    queued.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                assert!(matches!(
                    later.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ));
                assert!(futures::poll!(&mut third).is_pending());
                drop(third);
                drop(waiting);
                drop(tx);
                release.send(()).unwrap();
                block.await?;
                let result = timeout(LIMIT, added).await??;
                if explicit {
                    assert!(matches!(result,Err(e) if e.to_string().contains("library changed")));
                } else {
                    assert_eq!(result?.pieces_have, 0);
                }
                assert_eq!(timeout(LIMIT, queued).await???.pieces_have, 0);
                timeout(LIMIT, actor).await??;
                assert_eq!(db.count_managed_files().await?, 0);
            }
            Ok(())
        })
}
