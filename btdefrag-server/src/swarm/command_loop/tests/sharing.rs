//! Manual paired experiment. Both arms pay for durable registration and the
//! outbox. Only consumption during registration differs.
mod arrival;
use super::*;
use crate::storage::file_store::FileStore;
use crate::swarm::commands::FileRef;
use crate::torrent::Metainfo;
use anyhow::Result;
use sha1::{Digest, Sha1};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

const BACKLOG: usize = 4096;
const TOPICS: usize = 4;
const SIZE: usize = 8 << 20;
const PIECE: usize = 256 << 10;
const SMALL: usize = 32 << 10;

fn target(byte: u8, multi: bool) -> Result<Metainfo> {
    let mut pieces = Vec::new();
    let mut raw = if multi {
        let mut raw = b"d4:infod5:filesl".to_vec();
        for i in 0..2 {
            raw.extend(format!("d6:lengthi{}e4:pathl1:{i}ee", SIZE / 2).as_bytes());
            pieces.extend(Sha1::digest(vec![byte + i * 16; PIECE]).repeat(SIZE / 2 / PIECE));
        }
        raw.extend(b"e4:name1:");
        raw
    } else {
        pieces.extend(Sha1::digest(vec![byte; PIECE]).repeat(SIZE / PIECE));
        format!("d4:infod6:lengthi{SIZE}e4:name1:").into_bytes()
    };
    raw.push(byte);
    raw.extend(format!("12:piece lengthi{PIECE}e6:pieces{}:", pieces.len()).as_bytes());
    raw.extend(pieces);
    raw.extend(b"ee");
    Metainfo::parse(&raw)
}

// A real command with an indexed, guaranteed-absent id. Include queue wait,
// SQLite writer admission and the reply; don't censor a probe at scan end.
async fn control(tx: &CommandQueue) -> Result<Duration> {
    let (reply, rx) = oneshot::channel();
    let start = Instant::now();
    tx.send(Command::UnregisterFile {
        file: FileRef::Id(i64::MAX),
        reply,
    })
    .await
    .unwrap();
    assert!(!rx.await??.0);
    Ok(start.elapsed())
}

async fn trial(root: &Path, early: bool, controls: bool, multi: bool, active: bool) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect(&tmp.path().join("index.db")).await?;
    let routes = SwarmRoutes::default();
    let mut catalog = SeedCatalog::new(
        db.clone(),
        routes.clone(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .with_scan_workers(Some(20))
    .http_seeding(true);
    let mut targets = Vec::new();
    for n in 0..TOPICS {
        let meta = target(b'a' + n as u8, multi)?;
        targets.push(meta.info_hash);
        catalog.register_metainfo(meta, None, None, None).await?;
    }
    if active {
        // Let startup resolve the second half outside the measured scan.
        let store = FileStore::new(db.clone());
        for n in 0..TOPICS {
            let path = tmp.path().join(format!("existing-{n}"));
            std::fs::write(&path, vec![b'a' + n as u8 + 16; SIZE / 2])?;
            store.register_file(&path).await?;
        }
    }
    let (tx, rx) = CommandQueue::channel(64);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let mut actor = SeedingLoop::new(catalog, rx, events);
    actor.final_only = !early;
    let task = tokio::spawn(actor.run());
    control(&tx).await?; // startup and initial automatic lookup are over
    if active {
        for hash in &targets {
            assert!(routes.http_seed(hash).await.is_some());
            assert_eq!(
                db.count_have_pieces(hash).await?.0,
                (SIZE / 2 / PIECE) as u32
            );
        }
    }
    let (progress_tx, _) = mpsc::channel(1);
    let (reply, done) = oneshot::channel();
    let start = Instant::now();
    tx.send(Command::Scan {
        paths: vec![root.display().to_string()],
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx,
        reply,
    })
    .await
    .unwrap();

    let (stop, mut stopped) = oneshot::channel();
    let scan = async {
        let result = done.await??;
        let elapsed = start.elapsed();
        let _ = stop.send(());
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(
            result.files_registered,
            (BACKLOG + TOPICS * if multi && !active { 2 } else { 1 }) as u64
        );
        Ok::<_, anyhow::Error>(elapsed)
    };
    let probe = async {
        let mut samples = Vec::new();
        if controls {
            loop {
                tokio::select! {
                    _=&mut stopped=>break,
                    _=sleep(Duration::from_millis(10))=>samples.push(control(&tx).await?),
                }
            }
        }
        Ok::<_, anyhow::Error>(samples)
    };
    let watch = async {
        let store = FileStore::new(db.clone());
        let mut registered = [None; TOPICS];
        let mut shared = [None; TOPICS];
        loop {
            for (n, hash) in targets.iter().enumerate() {
                if registered[n].is_none()
                    && store.is_registered(&root.join(n.to_string())).await?
                    && (!multi
                        || active
                        || store
                            .is_registered(&root.join(format!("other-{n}")))
                            .await?)
                {
                    registered[n] = Some(start.elapsed());
                }
                // Active routes already exist. Measure persisted completion
                // rather than reporting the old route as the new offer.
                if shared[n].is_none()
                    && if active {
                        db.count_have_pieces(hash).await?.0 == (SIZE / PIECE) as u32
                    } else {
                        routes.http_seed(hash).await.is_some()
                    }
                {
                    shared[n] = Some(start.elapsed());
                }
            }
            if registered.iter().all(Option::is_some) && shared.iter().all(Option::is_some) {
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
        Ok::<_, anyhow::Error>((registered.map(Option::unwrap), shared.map(Option::unwrap)))
    };
    let (elapsed, mut samples, (registered, shared)) = tokio::try_join!(scan, probe, watch)?;
    for hash in &targets {
        assert_eq!(
            db.count_have_pieces(hash).await?,
            ((SIZE / PIECE) as u32, (SIZE / PIECE) as u32)
        );
    }
    let ms = |t: Duration| t.as_secs_f64() * 1000.;
    let mib = (TOPICS * (if active { SIZE / 2 } else { SIZE }) + BACKLOG * SMALL) as f64 / 1048576.;
    let first = shared.iter().min().unwrap();
    let last = shared.iter().max().unwrap();
    let mut lag: Vec<_> = shared
        .into_iter()
        .zip(registered)
        .map(|(s, r)| s.saturating_sub(r))
        .collect();
    lag.sort_unstable();
    samples.sort_unstable();
    eprintln!(
        "sharing early={early} controls={controls} multi={multi} active={active} total_ms={:.2} mib_s={:.2} first_ms={:.2} last_ms={:.2} lag_max_ms={:.2} n={} control_p95_ms={} control_max_ms={}",
        ms(elapsed),
        mib / elapsed.as_secs_f64(),
        ms(*first),
        ms(*last),
        ms(lag[TOPICS - 1]),
        samples.len(),
        samples
            .get((samples.len() * 95).div_ceil(100).saturating_sub(1))
            .map_or("na".into(), |&s| format!("{:.2}", ms(s))),
        samples
            .last()
            .map_or("na".into(), |&s| format!("{:.2}", ms(s)))
    );
    drop(tx);
    task.await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release experiment: 160 MiB of warm files, fresh SQLite WAL per trial"]
async fn sharing_latency() -> Result<()> {
    sweep(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release experiment: four two-file v1 topics, 160 MiB warm"]
async fn multi_file_sharing_latency() -> Result<()> {
    sweep(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release experiment: four active partial seeds, 144 MiB warm ingest"]
async fn active_sharing_latency() -> Result<()> {
    sweep(true, true).await
}

async fn sweep(multi: bool, active: bool) -> Result<()> {
    let _ = env_logger::try_init();
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let backlog = root.join("backlog");
    std::fs::create_dir(&backlog)?;
    // Root files reach discovery before the nested backlog.
    for n in 0..TOPICS {
        let size = if multi { SIZE / 2 } else { SIZE };
        std::fs::write(root.join(n.to_string()), vec![b'a' + n as u8; size])?;
        if multi && !active {
            std::fs::write(
                root.join(format!("other-{n}")),
                vec![b'a' + n as u8 + 16; size],
            )?;
        }
    }
    for n in 0..BACKLOG {
        let mut data = [9; SMALL];
        data[..8].copy_from_slice(&(n as u64).to_le_bytes());
        std::fs::write(backlog.join(n.to_string()), data)?;
    }
    for reverse in [false, true] {
        for controls in [reverse, !reverse] {
            for early in [reverse, !reverse] {
                timeout(
                    Duration::from_secs(45),
                    trial(root, early, controls, multi, active),
                )
                .await??;
            }
        }
    }
    Ok(())
}
