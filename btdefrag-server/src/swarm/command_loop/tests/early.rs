use super::*;
use crate::torrent::Metainfo;
use sha1::{Digest, Sha1};

fn target(name: u8, byte: u8) -> anyhow::Result<Metainfo> {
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
