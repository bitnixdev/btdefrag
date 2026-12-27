use super::*;
use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
use std::{path::Path, time::Instant};

/// Time the same command as a web scan, including SQLite staging, registration,
/// cleanup and reconciliation. Probe a warmed HTTP connection throughout.
async fn catalog_scan(
    db: OwnDb,
    root: &Path,
    workers: u8,
    count: usize,
) -> anyhow::Result<(Duration, Vec<Duration>)> {
    let state = base_state(db.clone(), None).await;
    let (tx, rx) = mpsc::channel(4);
    let catalog = SeedCatalog::new(
        db,
        SwarmRoutes::default(),
        [3; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .with_scan_workers(Some(workers));
    let actor = tokio::spawn(SeedingLoop::new(catalog, rx, state.events.clone()).run());
    let server = TestServer::start(state).await;
    let read = || async {
        server
            .client
            .get(server.url("/api/dashboard"))
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await
    };
    read().await?;
    let (progress_tx, _) = mpsc::channel(1);
    let (reply, mut result) = tokio::sync::oneshot::channel();
    let start = Instant::now();
    tx.send(Command::Scan {
        paths: vec![root.display().to_string()],
        include_dotfiles: false,
        include_paths: false,
        progress_tx,
        reply,
    })
    .await
    .unwrap();
    let mut samples = Vec::new();
    let probe = async {
        loop {
            let now = Instant::now();
            read().await.unwrap();
            samples.push(now.elapsed());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let result = tokio::select! { result=&mut result=>result??, _=probe=>unreachable!() };
    let elapsed = start.elapsed();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.files_registered, count as u64);
    assert_eq!(result.seen_files.len(), count);
    drop(tx);
    actor.await?;
    Ok((elapsed, samples))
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
            let (durable, mut latency) = catalog_scan(durable_db, &root, n as u8, count).await?;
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
