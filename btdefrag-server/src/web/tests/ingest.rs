mod sustained;
use super::*;
use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
use std::{path::Path, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Load {
    Bare,
    Tracked,
    Invalidations,
    Poll,
    Status,
    Sustained,
    Baseline,
}

struct Samples {
    elapsed: Duration,
    window: Option<sustained::Window>,
    dashboard: Vec<Duration>,
    controls: Vec<Duration>,
    live: usize,
}

/// Keep the original throughput comparison (untracked + aggressive polling)
/// comparable. Other cases also issue no-op catalog controls throughout.
async fn catalog_scan(
    db: OwnDb,
    root: &Path,
    workers: u8,
    count: usize,
    load: Load,
) -> anyhow::Result<Samples> {
    let state = base_state(db.clone(), None).await;
    let observed = db.clone();
    let status = matches!(load, Load::Status | Load::Sustained);
    let tracker = ScanTracker::default();
    let (tx, rx) = CommandQueue::channel(4);
    let catalog = SeedCatalog::new(
        db,
        SwarmRoutes::default(),
        [3; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .with_scan_workers(Some(workers));
    let events = state.events.clone();
    let actor = tokio::spawn(SeedingLoop::new(catalog, rx, events.clone()).run());
    let server = TestServer::with_scans(state, tracker.clone()).await;
    let read = || async {
        server
            .client
            .get(server.url(if status {
                "/api/scans/status"
            } else {
                "/api/dashboard"
            }))
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await
    };
    read().await?;
    let mut changed = events.subscribe();
    let path = root.display().to_string();
    let mut dashboard = Vec::new();
    let mut controls = Vec::new();
    let mut live = 0;
    let command = |progress_tx, reply| Command::Scan {
        paths: vec![path.clone()],
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx,
        reply,
    };
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let mut done = stopped.clone();
    let start = Instant::now();
    let clock = (load == Load::Sustained).then(|| sustained::Clock::new(start));
    let mut samples = Vec::new();
    let run = async {
        let result = if matches!(load, Load::Bare | Load::Baseline) {
            let (progress, _) = mpsc::channel(1);
            let (reply, result) = tokio::sync::oneshot::channel();
            tx.send(command(progress, reply)).await.unwrap();
            result.await??
        } else {
            tracker.try_run(path.clone(), None).unwrap();
            tracker
                .clone()
                .drive(tx.clone(), events, command, |_| {})
                .await?
        };
        let elapsed = start.elapsed();
        let end = clock.map(|c| c.sample(count));
        stop.send_replace(true);
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(result.files_registered, count as u64);
        assert_eq!(result.seen_files.len(), count);
        Ok::<_, anyhow::Error>((elapsed, end))
    };
    let probe = async {
        if matches!(load, Load::Tracked | Load::Bare) {
            return Ok(());
        }
        loop {
            if load == Load::Invalidations {
                tokio::select! {
                    biased;
                    _=stopped.changed()=>break,
                    event=changed.recv()=>{event?;}
                }
            }
            let now = Instant::now();
            let bytes = read().await?;
            dashboard.push(now.elapsed());
            if load != Load::Baseline {
                let scan = if status {
                    serde_json::from_slice(&bytes)?
                } else {
                    serde_json::from_slice::<DashboardSnapshot>(&bytes)?.scan
                };
                if scan.is_some_and(|s| s.active && s.pipeline.is_some_and(|p| p.run_id.is_some()))
                {
                    live += 1;
                }
            }
            if let Some(clock) = clock {
                // Test-only WAL observation, outside HTTP latency. Every
                // input has a unique digest in a fresh empty database.
                samples.push(clock.sample(observed.count_managed_files().await? as usize));
            }
            if load != Load::Invalidations {
                tokio::select! {_=stopped.changed()=>break,_=tokio::time::sleep(Duration::from_millis(5))=>{}}
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let control = async {
        if load != Load::Baseline {
            loop {
                tokio::select! {_=done.changed()=>break,_=tokio::time::sleep(Duration::from_millis(10))=>{}}
                let (reply, result) = tokio::sync::oneshot::channel();
                let now = Instant::now();
                tx.send(Command::UnregisterFile {
                    file: FileRef::Id(i64::MAX),
                    reply,
                })
                .await
                .unwrap();
                assert!(!result.await??.0);
                controls.push(now.elapsed());
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    // Include any in-flight response in the tail, not in scan elapsed time.
    let ((elapsed, end), (), ()) = tokio::try_join!(run, probe, control)?;
    drop(tx);
    actor.await?;
    Ok(Samples {
        elapsed,
        window: end.map(|last| sustained::Window::new(samples, last)),
        dashboard,
        controls,
        live,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release status overhead: 128 MiB warm files, fresh WAL per trial"]
async fn scan_status_overhead() -> anyhow::Result<()> {
    // Balance position and adjacent pairs across rounds.
    status_trials(
        &[Load::Bare, Load::Tracked, Load::Poll, Load::Invalidations],
        &[0, 1, 3, 2],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release comparison: full dashboard vs bounded status"]
async fn scan_status_reads() -> anyhow::Result<()> {
    status_trials(&[Load::Poll, Load::Status], &[0, 1]).await
}

fn latency(mut values: Vec<Duration>) -> String {
    if values.is_empty() {
        return "n=0".into();
    }
    values.sort_unstable();
    let n = values.len();
    format!(
        "n={n},p95_ms={:.2},max_ms={:.2}",
        values[(95 * n).div_ceil(100) - 1].as_secs_f64() * 1000.,
        values[n - 1].as_secs_f64() * 1000.
    )
}

async fn status_trials(modes: &[Load], order: &[usize]) -> anyhow::Result<()> {
    use rand::{RngCore, SeedableRng};
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("input");
    std::fs::create_dir(&root)?;
    let mut rng = rand::rngs::StdRng::seed_from_u64(0x5ca6);
    let count = 8192;
    let mut bytes = vec![0; 16 * 1024];
    for i in 0..count {
        rng.fill_bytes(&mut bytes);
        std::fs::write(root.join(i.to_string()), &bytes)?;
    }
    for round in 0..4 {
        for &offset in order {
            let mode = modes[(round + offset) % modes.len()];
            let trial = tempfile::tempdir()?;
            let db = OwnDb::connect(&trial.path().join("scan.db")).await?;
            let sample = catalog_scan(db, &root, 20, count, mode).await?;
            if matches!(mode, Load::Invalidations | Load::Poll | Load::Status) {
                assert!(sample.live > 0);
            }
            assert!(!sample.controls.is_empty());
            eprintln!(
                "status round={round} mode={mode:?} MiB_s={:.2} live={} http={} controls={}",
                128. / sample.elapsed.as_secs_f64(),
                sample.live,
                latency(sample.dashboard),
                latency(sample.controls)
            );
        }
    }
    Ok(())
}

/// Compare the same warm files with and without discovery and SQLite registration.
/// Run with --release --ignored --nocapture; use a fresh WAL database per scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual ingest baseline; writes up to 384 MiB to a temporary directory"]
async fn scan_throughput() -> anyhow::Result<()> {
    use crate::storage::file_store::{FileDigest, FileStore};
    use crate::storage::scan::DirectoryScan;
    use futures::StreamExt;
    use rand::{RngCore, SeedableRng};
    use std::sync::atomic::{AtomicU64, Ordering};

    for (workload, count, sizes) in [
        ("small", 2048, &[4096, 16384, 65536][..]),
        ("large", 48, &[8 << 20][..]),
        (
            "mixed",
            288,
            &[1024, 16384, 65536, 1 << 20, 8 << 20, 4096, 8192, 32768][..],
        ),
    ] {
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("input");
        std::fs::create_dir(&root)?;
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x51ca);
        let mut paths = Vec::new();
        let mut total = 0u64;
        for i in 0..count {
            let mut data = vec![0; sizes[i % sizes.len()]];
            rng.fill_bytes(&mut data);
            let path = root.join(i.to_string());
            std::fs::write(&path, &data)?;
            paths.push(path);
            total += data.len() as u64;
        }

        for n in [4, 8, 12, 16, 20, 24] {
            let bytes = Arc::new(AtomicU64::new(0));
            let start = Instant::now();
            let mut hashes = futures::stream::iter(paths.iter().cloned())
                .map(|path| {
                    let bytes = bytes.clone();
                    tokio::task::spawn_blocking(move || {
                        FileDigest::new(&path).hash_counted(Some(&bytes))
                    })
                })
                .buffer_unordered(n);
            while let Some(result) = hashes.next().await {
                result??;
            }
            let standalone = start.elapsed();
            assert_eq!(bytes.load(Ordering::Relaxed), total);

            let db = OwnDb::connect(&dir.path().join(format!("{n}.db"))).await?;
            let scan = DirectoryScan::new(FileStore::new(db)).with_workers(Some(n as u8));
            let (tx, _) = mpsc::channel(1);
            let start = Instant::now();
            let result = scan
                .scan_directories(&[root.display().to_string()], false, &tx)
                .await?;
            let elapsed = start.elapsed();
            assert!(result.errors.is_empty(), "{:?}", result.errors);
            assert_eq!(result.files_registered, count as u64);
            assert_eq!(result.seen_files.len(), count);
            let mib = total as f64 / 1048576.0;
            let durable_db = OwnDb::connect(&dir.path().join(format!("catalog-{n}.db"))).await?;
            let Samples {
                elapsed: durable,
                dashboard: mut latency,
                ..
            } = catalog_scan(durable_db, &root, n as u8, count, Load::Baseline).await?;
            latency.sort_unstable();
            let p95 = latency[(latency.len() * 95).div_ceil(100) - 1];
            eprintln!(
                "{workload} workers={n} files={count} MiB={mib:.1} standalone_MiB_s={:.1} scan_MiB_s={:.1} durable_MiB_s={:.1} efficiency={:.1}% dashboard_n={} p95_ms={:.2}",
                mib / standalone.as_secs_f64(),
                mib / elapsed.as_secs_f64(),
                mib / durable.as_secs_f64(),
                100.0 * standalone.as_secs_f64() / durable.as_secs_f64(),
                latency.len(),
                p95.as_secs_f64() * 1000.0
            );
        }
    }
    Ok(())
}
