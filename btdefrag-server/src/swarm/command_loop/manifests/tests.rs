use super::*;
use crate::db::own::OwnDb;
use crate::swarm::{catalog::SeedCatalog, commands::CommandQueue, inbound::SwarmRoutes};
use crate::tracker::TrackerClient;
use std::sync::Arc;
use tokio::sync::broadcast;

async fn finish_turns(actor: &mut SeedingLoop) -> Result<()> {
    for confirming in [false, true] {
        let turn = actor.manifests.completed().await?;
        assert_eq!(matches!(turn, Turn::Confirmed(_)), confirming);
        actor.complete_manifest(Ok(turn)).await;
    }
    Ok(())
}

#[tokio::test]
async fn manifest_confirmation_serves_controls_and_rechecks_after_progress() -> Result<()> {
    use crate::swarm::commands::{Command, FileRef};
    for case in ["unchanged", "edited", "removed", "explicit"] {
        let tmp = tempfile::tempdir()?;
        let db = OwnDb::connect_in_memory().await?;
        let catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::default(),
            [1; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let path = tmp.path().canonicalize()?.join("managed");
        let other = path.with_file_name("other");
        std::fs::write(&path, [7; 16384])?;
        std::fs::write(&other, [8; 16384])?;
        catalog.register_file(&path).await?;
        catalog.register_file(&other).await?;
        let meta = single(7)?;
        let topic = meta.info_hash;
        catalog.admission().publish(&meta, None).await?;
        let (tx, rx) = CommandQueue::channel(1);
        let (events, _) = broadcast::channel(8);
        let mut actor = SeedingLoop::new(catalog, rx, events);
        let (reply, mut client) = tx.manifest_reply().await;
        let (progress, mut blocked) = mpsc::channel(1);
        actor
            .schedule_manifest(
                meta,
                (case == "explicit").then(|| tmp.path().display().to_string()),
                progress,
                reply,
            )
            .await;
        let turn = actor.manifests.completed().await?;
        actor.complete_manifest(Ok(turn)).await;
        assert!(actor.manifests.running());
        assert_eq!(blocked.len(), 1);
        let task = tokio::spawn(actor.serve_commands());
        let file = match case {
            "removed" => FileRef::Path(path.clone()),
            "explicit" => FileRef::Path(other),
            _ => FileRef::Id(i64::MAX),
        };
        let (reply, rx) = tokio::sync::oneshot::channel();
        tx.send(Command::UnregisterFile { file, reply })
            .await
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(3), rx).await??;
        if matches!(case, "removed" | "explicit") {
            result?;
        }
        assert!(matches!(
            client.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        if case == "edited" {
            std::fs::write(&path, [8; 1])?;
        }
        assert_eq!(blocked.recv().await.unwrap().phase, "resolving");
        drop(blocked);
        let outcome = tokio::time::timeout(Duration::from_secs(3), client).await??;
        match case {
            "unchanged" => assert_eq!(outcome?.pieces_have, 1),
            "edited" => assert!(
                outcome
                    .err()
                    .expect("changed stamp must fail")
                    .to_string()
                    .contains("candidate changed")
            ),
            "explicit" => assert!(
                outcome
                    .err()
                    .expect("import must be revoked")
                    .to_string()
                    .contains("library changed")
            ),
            _ => assert!(outcome.is_err()),
        }
        assert_eq!(
            db.count_have_pieces(&topic).await?.0,
            u32::from(case == "unchanged")
        );
        drop(tx);
        task.await?;
    }
    Ok(())
}

fn metadata(n: u8) -> Result<Metainfo> {
    let bytes = format!(
        "d4:infod6:lengthi1e4:name2:{n:02}12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee"
    );
    Metainfo::parse(bytes.as_bytes())
}

/// Block the first search on progress delivery. Only the next search can
/// finish, and its import is still subject to removal before publication.
#[tokio::test]
async fn searches_overlap_without_overtaking_or_bypassing_removal() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let catalog = SeedCatalog::new(
        db,
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .with_scan_workers(Some(24));
    let admission = catalog.admission();
    let (tx, rx) = CommandQueue::channel(4);
    let (events, _) = broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    let directory = tempfile::tempdir()?;
    let mut clients = VecDeque::new();
    let mut updates = VecDeque::new();
    for n in 0..3 {
        let meta = metadata(n)?;
        admission.publish(&meta, None).await?;
        let (reply, client) = tx.manifest_reply().await;
        let (progress, receiver) = mpsc::channel(if n == 0 { 1 } else { 8 });
        if n == 0 {
            progress.try_send(AddTorrentProgress::default())?;
        }
        let explicit = (n == 1).then(|| directory.path().display().to_string());
        actor
            .schedule_manifest(meta, explicit, progress, reply)
            .await;
        clients.push_back(client);
        updates.push_back(receiver);
    }
    for phase in ["resolving", "waiting"] {
        let update = tokio::time::timeout(Duration::from_secs(3), updates[1].recv()).await?;
        assert_eq!(update.unwrap().phase, phase);
    }
    assert!(futures::poll!(std::pin::pin!(actor.manifests.completed())).is_pending());
    assert!(updates[2].is_empty());
    for client in &mut clients {
        assert!(futures::poll!(client).is_pending());
    }
    let (reply, duplicate) = tx.manifest_reply().await;
    let (progress, _) = mpsc::channel(1);
    actor
        .schedule_manifest(metadata(1)?, None, progress, reply)
        .await;
    assert!(
        duplicate
            .await?
            .err()
            .unwrap()
            .to_string()
            .contains("already in progress")
    );
    actor.manifests.revoke_imports();
    drop(updates.pop_front());
    finish_turns(&mut actor).await?;
    assert_eq!(clients.pop_front().unwrap().await??.name, "00");
    let turn = actor.manifests.completed().await?;
    assert!(matches!(turn, Turn::Search(_)));
    actor.complete_manifest(Ok(turn)).await;
    let failure = clients.pop_front().unwrap().await?.err().unwrap();
    assert!(failure.to_string().contains("library changed"));
    finish_turns(&mut actor).await?;
    assert_eq!(clients.pop_front().unwrap().await??.name, "02");
    assert!(!actor.manifests.running());
    Ok(())
}

/// Drive real evaluations one completion at a time, replenishing the live
/// FIFO immediately. Neither a fast disk nor scheduling luck can hide starvation.
#[tokio::test]
async fn continuous_live_submissions_alternate_with_recovery() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let admission = catalog.admission();
    for n in 0..6 {
        admission.publish(&metadata(n)?, None).await?;
    }
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    actor.manifests.recover_through = db.interrupted_matches().await?;
    actor.resume_manifest().await;
    let mut callers = VecDeque::new();
    let mut next = 10;
    for expected in [0, 10, 1, 11, 2, 12, 3, 13, 4, 14, 5, 15, 16, 17] {
        while callers.len() < 2 && next < 18 {
            let meta = metadata(next)?;
            admission.publish(&meta, None).await?;
            let (reply, rx) = tx.manifest_reply().await;
            let (progress, _) = mpsc::channel(1);
            actor.schedule_manifest(meta, None, progress, reply).await;
            callers.push_back(rx);
            next += 1;
        }
        assert_eq!(
            actor.manifests.active.as_ref().unwrap().request.topic,
            metadata(expected)?.info_hash
        );
        finish_turns(&mut actor).await?;
        if expected >= 10 {
            let outcome = callers.pop_front().unwrap().await??;
            assert_eq!(outcome.name, format!("{expected:02}"));
        }
    }
    assert!(callers.is_empty());
    assert!(!actor.manifests.running());
    assert!(db.interrupted_matches().await?.is_none());
    Ok(())
}

fn single(byte: u8) -> Result<Metainfo> {
    use sha1::{Digest, Sha1};
    let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    raw.extend(Sha1::digest([byte; 16384]));
    raw.extend(b"ee");
    Metainfo::parse(&raw)
}

#[tokio::test]
async fn retry_restores_managed_bytes_without_occupying_a_worker_or_second_reply() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let path = tmp.path().join("missing");
    let parked = tmp.path().join("offline");
    let other = tmp.path().join("healthy");
    std::fs::write(&path, [7; 16384])?;
    std::fs::write(&other, [8; 16384])?;
    catalog.register_file(&path).await?;
    catalog.register_file(&other).await?;
    std::fs::rename(&path, &parked)?;
    let admission = catalog.admission();
    let (tx, rx) = CommandQueue::channel(2);
    let (events, _) = broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events.clone());
    let mut clients = VecDeque::new();
    for byte in [7, 8] {
        let meta = single(byte)?;
        admission.publish(&meta, None).await?;
        let (reply, client) = tx.manifest_reply().await;
        let (progress, _) = mpsc::channel(1);
        actor.schedule_manifest(meta, None, progress, reply).await;
        clients.push_back(client);
    }
    let start = Instant::now();
    finish_turns(&mut actor).await?;
    assert_eq!(clients.pop_front().unwrap().await??.pieces_have, 0);
    assert_eq!(actor.manifests.delayed.len(), 1);
    assert!(actor.manifests.delayed[0].0 >= start + RETRY_DELAY);
    assert_eq!(
        actor.manifests.active.as_ref().unwrap().request.topic,
        single(8)?.info_hash
    );
    std::fs::rename(&parked, &path)?;
    finish_turns(&mut actor).await?;
    assert_eq!(clients.pop_front().unwrap().await??.pieces_have, 1);
    let mut updates = events.subscribe();
    let task = tokio::spawn(actor.serve_commands());
    tokio::time::timeout(Duration::from_secs(5), updates.recv()).await??;
    assert!(Instant::now() >= start + RETRY_DELAY);
    assert_eq!(db.count_have_pieces(&single(7)?.info_hash).await?.0, 1);
    assert!(db.interrupted_matches().await?.is_none());
    drop(tx);
    task.await?;
    Ok(())
}

#[tokio::test]
async fn delayed_failure_keeps_the_original_ceiling_and_reserves_only_one_restart() -> Result<()> {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    let db = OwnDb::new(pool.clone());
    let tmp = tempfile::tempdir()?;
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let path = tmp.path().join("missing");
    std::fs::write(&path, [7; 16384])?;
    catalog.register_file(&path).await?;
    std::fs::remove_file(path)?;
    let meta = single(7)?;
    let topic = meta.info_hash;
    catalog.admission().publish(&meta, None).await?;
    let (tx, rx) = CommandQueue::channel(1);
    let (events, _) = broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    actor.manifests.recover_through = db.interrupted_matches().await?;
    actor.resume_manifest().await;
    finish_turns(&mut actor).await?;
    assert!(actor.manifests.waiting());
    let before = db.interrupted_matches().await?.unwrap();
    let later = tmp.path().join("new");
    std::fs::write(&later, [7; 16384])?;
    actor.catalog.register_file(&later).await?;
    actor.manifests.wakeup().await;
    actor.resume_manifest().await;
    finish_turns(&mut actor).await?;
    assert!(!actor.manifests.running() && !actor.manifests.waiting());
    assert!(db.interrupted_matches().await?.unwrap() > before);
    assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT read_retries FROM manifest_matches")
            .fetch_one(&pool)
            .await?,
        1
    );
    drop(tx);
    Ok(())
}

#[tokio::test]
async fn stale_delayed_token_yields_to_startup_without_claiming_its_replacement() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let first = metadata(1)?;
    let next = metadata(2)?;
    catalog.admission().publish(&first, None).await?;
    let through = db.interrupted_matches().await?;
    catalog.admission().publish(&next, None).await?;
    let (tx, rx) = CommandQueue::channel(1);
    let (events, _) = broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    actor.manifests.recover_through = through;
    actor.manifests.prefer_delayed = true;
    for _ in 0..=RETRY_LIMIT {
        actor
            .manifests
            .defer(db.begin_matching(next.info_hash).await?);
    }
    assert_eq!(actor.manifests.delayed.len(), RETRY_LIMIT);
    let current = db.interrupted_matches().await?.unwrap();
    actor.manifests.wakeup().await;
    actor.resume_manifest().await;
    assert_eq!(
        actor.manifests.active.as_ref().unwrap().request.topic,
        first.info_hash
    );
    drop(tx);
    actor.serve_commands().await;
    assert_eq!(db.interrupted_matches().await?, Some(current));
    Ok(())
}

#[tokio::test]
async fn disconnected_callers_and_cancelled_waiters_preserve_capacity() {
    let (tx, _rx) = CommandQueue::channel(1);
    let (held, client) = tx.manifest_reply().await;
    drop(client);
    let mut cancelled = Box::pin(tx.manifest_reply());
    let mut next = Box::pin(tx.manifest_reply());
    assert!(futures::poll!(&mut cancelled).is_pending());
    assert!(futures::poll!(&mut next).is_pending());
    drop(cancelled);
    assert!(futures::poll!(&mut next).is_pending());
    assert!(held.send(Err(anyhow::anyhow!("cancelled client"))).is_err());
    assert!(futures::poll!(&mut next).is_ready());
    assert!(futures::poll!(Box::pin(tx.manifest_reply())).is_ready());
}
