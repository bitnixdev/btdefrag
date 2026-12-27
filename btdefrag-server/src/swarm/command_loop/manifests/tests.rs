use super::*;
use crate::db::own::OwnDb;
use crate::swarm::{catalog::SeedCatalog, commands::CommandQueue, inbound::SwarmRoutes};
use crate::tracker::TrackerClient;
use std::sync::Arc;
use tokio::sync::broadcast;

fn metadata(n: u8) -> Result<Metainfo> {
    let bytes = format!(
        "d4:infod6:lengthi1e4:name2:{n:02}12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee"
    );
    Metainfo::parse(bytes.as_bytes())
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
            actor.manifests.active.as_ref().unwrap().topic,
            metadata(expected)?.info_hash
        );
        let result = actor.manifests.completed().await?;
        actor.complete_manifest(Ok(result)).await;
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
