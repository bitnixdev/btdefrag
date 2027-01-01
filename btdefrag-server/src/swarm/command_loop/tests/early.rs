use super::*;
use crate::torrent::Metainfo;
use sha1::{Digest, Sha1};

pub(super) fn target(name: u8, byte: u8) -> anyhow::Result<Metainfo> {
    let mut raw = b"d4:infod6:lengthi32768e4:name1:".to_vec();
    raw.push(name);
    raw.extend(b"12:piece lengthi16384e6:pieces40:");
    raw.extend(Sha1::digest([byte; 16384]).repeat(2));
    raw.extend(b"ee");
    Metainfo::parse(&raw)
}

#[tokio::test]
async fn only_confirmed_absent_removals_keep_scan_evidence() -> anyhow::Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let id = db.upsert_managed_file(&[5; 32], 1).await?;
    let catalog = SeedCatalog::new(
        db,
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let (_, rx) = CommandQueue::channel(1);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    for expected in [true, false] {
        let (reply, result) = oneshot::channel();
        let effect = actor
            .dispatch(Command::UnregisterFile {
                file: crate::swarm::commands::FileRef::Id(id),
                reply,
            })
            .await;
        assert_eq!(result.await??.0, expected);
        assert!(matches!(
            (effect, expected),
            (ScanEffect::Recheck, true) | (ScanEffect::Unchanged, false)
        ));
    }
    Ok(())
}

#[tokio::test]
async fn blocked_early_lookup_serves_controls_and_discards_an_invalidated_empty_snapshot()
-> anyhow::Result<()> {
    use crate::db::own::TorrentState;
    use crate::swarm::commands::FileRef;
    use tokio::time::{Duration, timeout};
    let limit = Duration::from_secs(5);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    let db = OwnDb::new(pool.clone());
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let tmp = tempfile::tempdir()?;
    let roots = [tmp.path().display().to_string()];
    std::fs::write(tmp.path().join("renamed"), [7; 32768])?;
    let meta = target(b'a', 7)?;
    let topic = meta.info_hash;
    catalog.register_metainfo(meta, None, None, None).await?;
    let (progress, _) = mpsc::channel(1);
    let (edits, _) = mpsc::channel(1);
    let run = catalog
        .directory_scan()
        .run(&roots, false, &progress, Some(edits), false)
        .await?
        .pending
        .unwrap();
    assert!(run.match_page().await?.is_some());
    db.update_torrent_state(&topic, TorrentState::Stopped)
        .await?;
    let orphan = db.upsert_managed_file(&[1; 32], 1).await?;
    let (_, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(4);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let mut early = super::super::early::Early::default();
    early.start(run.clone());
    let mut detached = Vec::new();
    let held = pool.acquire().await?;
    early.schedule(&actor.catalog);
    let (reply, busy) = oneshot::channel();
    actor
        .scan_command(
            Command::Scan {
                paths: roots.to_vec(),
                include_dotfiles: false,
                fast: false,
                include_paths: false,
                progress_tx: progress,
                reply,
            },
            &mut early,
            &mut detached,
        )
        .await;
    let Err(e) = timeout(limit, busy).await?? else {
        panic!("second scan admitted")
    };
    assert!(e.to_string().contains("already running"));
    assert!(futures::poll!(Box::pin(early.completed())).is_pending());
    drop(held);
    let empty = timeout(limit, early.completed()).await?;
    db.update_torrent_state(&topic, TorrentState::Registered)
        .await?;
    let (reply, removed) = oneshot::channel();
    actor
        .scan_command(
            Command::UnregisterFile {
                file: FileRef::Id(orphan),
                reply,
            },
            &mut early,
            &mut detached,
        )
        .await;
    assert!(removed.await??.0);
    actor.publish_turn(&mut early, empty, &mut detached).await;
    assert!(early.ready() && run.match_page().await?.is_some());
    early.schedule(&actor.catalog);
    for _ in 0..3 {
        let done = timeout(limit, early.completed()).await?;
        actor.publish_turn(&mut early, done, &mut detached).await;
    }
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 1]);
    assert!(early.ready() && run.match_page().await?.is_none());
    early.schedule(&actor.catalog);
    let idle = timeout(limit, early.completed()).await?;
    actor.publish_turn(&mut early, idle, &mut detached).await;
    assert!(early.ready());
    Ok(())
}

#[test]
fn blocked_early_confirmation_services_controls_and_preserves_the_outbox() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(early_confirmation())
}

async fn early_confirmation() -> anyhow::Result<()> {
    use crate::swarm::commands::FileRef;
    use tokio::time::{Duration, timeout};
    let limit = Duration::from_secs(5);
    let db = OwnDb::connect_in_memory().await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let tmp = tempfile::tempdir()?;
    let roots = [tmp.path().display().to_string()];
    let path = tmp.path().join("renamed");
    std::fs::write(&path, [7; 32768])?;
    let meta = target(b'a', 7)?;
    let topic = meta.info_hash;
    catalog.register_metainfo(meta, None, None, None).await?;
    let (progress, _) = mpsc::channel(1);
    let (edits, _) = mpsc::channel(1);
    let run = catalog
        .directory_scan()
        .run(&roots, false, &progress, Some(edits), false)
        .await?
        .pending
        .unwrap();
    let (_, rx) = CommandQueue::channel(2);
    let (events, _) = tokio::sync::broadcast::channel(4);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let mut early = super::super::early::Early::default();
    early.start(run.clone());
    early.schedule(&actor.catalog);
    let inputs = early.completed().await;
    let mut detached = Vec::new();
    actor.publish_turn(&mut early, inputs, &mut detached).await;
    let probed = early.completed().await;
    let (release, held) = oneshot::channel::<()>();
    let (ready, started) = oneshot::channel();
    let block = tokio::task::spawn_blocking(move || {
        let _ = ready.send(());
        let _ = held.blocking_recv();
    });
    timeout(limit, started).await??;
    timeout(limit, actor.publish_turn(&mut early, probed, &mut detached)).await?;
    assert!(early.busy());
    assert!(futures::poll!(Box::pin(early.completed())).is_pending());
    let unrelated = db.upsert_managed_file(&[3; 32], 1).await?;
    let (reply, removed) = oneshot::channel();
    timeout(
        limit,
        actor.scan_command(
            Command::UnregisterFile {
                file: FileRef::Id(unrelated),
                reply,
            },
            &mut early,
            &mut detached,
        ),
    )
    .await?;
    assert!(removed.await??.0);
    assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
    release.send(()).unwrap();
    block.await?;
    let confirmed = timeout(limit, early.completed()).await?;
    actor
        .publish_turn(&mut early, confirmed, &mut detached)
        .await;
    assert!(early.ready());
    assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
    assert!(run.match_page().await?.is_some());
    early.schedule(&actor.catalog);
    while early.busy() {
        let done = timeout(limit, early.completed()).await?;
        actor.publish_turn(&mut early, done, &mut detached).await;
    }
    assert_eq!(db.count_have_pieces(&topic).await?.0, 2);
    assert!(run.match_page().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn topic_turns_service_controls_and_resume_only_unpublished_matches() -> anyhow::Result<()> {
    use crate::swarm::commands::FileRef;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("root");
    std::fs::create_dir(&root)?;
    let path = root.join("shared");
    std::fs::write(&path, [7; 32768])?;
    let path = path.canonicalize()?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect(&tmp.path().join("index.db")).await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    for name in b'a'..=b'd' {
        catalog
            .register_metainfo(target(name, 7)?, None, None, None)
            .await?;
    }
    let (progress, _) = mpsc::channel(1);
    let (edits, _) = mpsc::channel(1);
    let run = catalog
        .directory_scan()
        .run(&roots, false, &progress, Some(edits), false)
        .await?
        .pending
        .unwrap();
    let mut early = super::super::early::Early::default();
    early.start(run.clone());
    early.schedule(&catalog);
    for _ in 0..2 {
        let inputs = early.completed().await;
        assert!(!early.publish(&mut catalog, inputs, &[]).await?);
    }
    let (tx, rx) = CommandQueue::channel(4);
    let (events, mut updates) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let mut detached = Vec::new();
    let orphan = db.upsert_managed_file(&[9; 32], 1).await?;
    let (noop, mut absent) = oneshot::channel();
    let (remove, mut removed) = oneshot::channel();
    for (id, reply) in [(i64::MAX, noop), (orphan, remove)] {
        tx.send(Command::UnregisterFile {
            file: FileRef::Id(id),
            reply,
        })
        .await
        .unwrap();
    }

    // Exactly one queued control per turn, even if more controls are ready.
    for n in 1..=2 {
        let done = early.completed().await;
        actor.publish_turn(&mut early, done, &mut detached).await;
        assert_eq!(db.get_seeding_torrents().await?.len(), n);
        assert_eq!(
            db.find_torrents_by_disk_path(path.to_str().unwrap())
                .await?
                .len(),
            n
        );
        assert!(early.busy());
        assert!(run.match_page().await?.is_some());
        if n == 1 {
            assert!(!absent.try_recv()??.0);
            assert!(matches!(
                removed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert!(updates.try_recv().is_ok());
        }
    }
    assert!(removed.try_recv()??.0);
    // A real mutation discards the rest of the evidence, not the receipt.
    let done = early.completed().await;
    actor.publish_turn(&mut early, done, &mut detached).await;
    assert!(!early.busy());
    assert_eq!(db.get_seeding_torrents().await?.len(), 2);
    assert!(run.match_page().await?.is_some());

    early.schedule(&actor.catalog);
    for _ in 0..2 {
        let inputs = early.completed().await;
        assert!(!early.publish(&mut actor.catalog, inputs, &[]).await?);
    }
    let done = early.completed().await;
    actor.publish_turn(&mut early, done, &mut detached).await;
    assert_eq!(db.get_seeding_torrents().await?.len(), 3);
    // Losing the lease between turns must fence the last binding and ack.
    let successor = db.discovery(&roots, false).await?;
    let done = early.completed().await;
    assert!(early.publish(&mut actor.catalog, done, &[]).await.is_err());
    assert_eq!(db.get_seeding_torrents().await?.len(), 3);
    assert!(successor.match_page().await?.is_some());
    early.start(successor.clone());
    early.schedule(&actor.catalog);
    for _ in 0..2 {
        let inputs = early.completed().await;
        assert!(!early.publish(&mut actor.catalog, inputs, &[]).await?);
    }
    let done = early.completed().await;
    assert!(early.publish(&mut actor.catalog, done, &[]).await?);
    assert!(!early.busy());
    assert_eq!(db.get_seeding_torrents().await?.len(), 4);
    assert!(successor.match_page().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn complete_matches_seed_while_scan_delivery_is_blocked() -> anyhow::Result<()> {
    use std::time::Duration;
    use tokio::time::timeout;
    let limit = Duration::from_secs(8);
    let root = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let mut catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let first = target(b'x', 7)?;
    let second = target(b'y', 7)?;
    let partial = target(b'z', 8)?;
    for meta in [target(b'x', 7)?, target(b'y', 7)?, target(b'z', 8)?] {
        catalog.register_metainfo(meta, None, None, None).await?;
    }
    let full = root.path().join("renamed");
    std::fs::write(&full, [7; 32768])?;
    let mut sparse = vec![8; 32768];
    sparse[16384..].fill(0);
    std::fs::write(root.path().join("sparse"), sparse)?;
    // Keep one observation in the retry lane until both complete matches
    // are actually seeding. The scan cannot have registered this file.
    use futures::TryStreamExt;
    let delayed = root.path().join("delayed");
    std::fs::write(&delayed, b"old")?;
    let discovery = db
        .discovery(&[root.path().display().to_string()], false)
        .await?;
    let observed: Vec<_> = discovery.start().1.try_collect().await?;
    assert_eq!(observed.len(), 3);
    std::fs::remove_file(&delayed)?;
    let (tx, rx) = CommandQueue::channel(4);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let actor = tokio::spawn(SeedingLoop::new(catalog, rx, events).run());
    // Walking + the initial tick fill the channel. The final Registering
    // send cannot finish until we release it, so no final pass can help.
    let (progress_tx, progress) = mpsc::channel(2);
    let (reply, mut done) = oneshot::channel();
    tx.send(Command::Scan {
        paths: vec![root.path().display().to_string()],
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx,
        reply,
    })
    .await
    .unwrap();
    timeout(limit, async {
        loop {
            if db.get_seeding_torrents().await?.len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(matches!(
        done.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    for meta in [&first, &second] {
        assert_eq!(db.count_have_pieces(&meta.info_hash).await?, (2, 2));
    }
    assert_eq!(db.count_have_pieces(&partial.info_hash).await?, (0, 2));
    assert_eq!(
        db.find_torrents_by_disk_path(full.canonicalize()?.to_str().unwrap())
            .await?
            .len(),
        2
    );
    assert_eq!(db.count_managed_files().await?, 2);
    std::fs::write(&delayed, b"arrived")?;
    drop(progress);
    let result = timeout(limit, done).await???;
    assert_eq!(result.files_registered, 3);
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(db.count_have_pieces(&partial.info_hash).await?, (1, 2));
    assert!(db.interrupted_scans().await?.is_empty());
    drop(tx);
    timeout(limit, actor).await??;
    Ok(())
}
