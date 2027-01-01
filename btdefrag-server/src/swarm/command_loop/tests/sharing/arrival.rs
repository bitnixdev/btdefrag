//! Measure an atomically published file separately from scan completion.
//! The request is explicit, not a filesystem notification. The same newly
//! visible file is either named directly or discovered after sibling files.
use super::*;
use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};

const KNOWN: usize = 2048;
const LARGE: usize = 32;
const LARGE_BYTES: usize = 4 << 20;
const ARRIVAL: usize = 32768;

#[derive(Clone, Copy, Debug)]
enum Case {
    Path,
    Tree,
    Backlog(u8),
}

async fn scan(tx: &CommandQueue, paths: Vec<String>) -> Result<(ScanResult, u64)> {
    let (progress_tx, mut progress) = mpsc::channel(8);
    let (reply, done) = oneshot::channel();
    tx.send(Command::Scan {
        paths,
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx,
        reply,
    })
    .await
    .unwrap();
    let mut hashed = 0;
    while let Some(event) = progress.recv().await {
        if let ScanProgress::Registering { rates, .. } = event {
            hashed = rates.hashed;
        }
    }
    let result = done.await??;
    anyhow::ensure!(result.errors.is_empty(), "{:?}", result.errors);
    Ok((result, hashed))
}

#[derive(Default, Debug)]
struct Arrival {
    discovered: Option<Duration>,
    staged: Option<Duration>,
    registered: Option<Duration>,
    verified: Option<Duration>,
    live: Option<Duration>,
}

// One consistent WAL snapshot per probe. These are upper bounds, not event
// timestamps. If retirement beat the reader, registration proves the earlier
// stages completed; never infer that a missed receipt means an instant hash.
async fn observe(
    conn: &mut SqliteConnection,
    routes: &SwarmRoutes,
    topic: &[u8; 20],
    path: &str,
    start: Instant,
) -> Result<Arrival> {
    let mut sample = Arrival::default();
    loop {
        let (seen, digest, registered, verified): (bool, bool, bool, bool) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM scan_inputs WHERE path=?1),
                    EXISTS(SELECT 1 FROM scan_inputs WHERE path=?1 AND sha256 IS NOT NULL),
                    EXISTS(SELECT 1 FROM file_locations WHERE path=?1),
                    (SELECT count(*) FROM torrent_pieces WHERE info_hash=?2 AND have=1)=2",
        )
        .bind(path)
        .bind(topic.as_slice())
        .fetch_one(&mut *conn)
        .await?;
        let now = start.elapsed();
        if seen || registered {
            sample.discovered.get_or_insert(now);
        }
        if digest || registered {
            sample.staged.get_or_insert(now);
        }
        if registered {
            sample.registered.get_or_insert(now);
        }
        if verified {
            sample.verified.get_or_insert(now);
        }
        if sample.live.is_none() && routes.http_seed(topic).await.is_some() {
            sample.live = Some(start.elapsed());
        }
        if registered && verified && sample.live.is_some() {
            return Ok(sample);
        }
        sleep(Duration::from_millis(1)).await;
    }
}

async fn measure(root: &Path, case: Case, round: usize) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let db = OwnDb::connect(&database).await?;
    let mut conn = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&database)
            .read_only(true),
    )
    .await?;
    let routes = SwarmRoutes::default();
    let workers = match case {
        Case::Backlog(n) => n,
        _ => 20,
    };
    let mut catalog = SeedCatalog::new(
        db.clone(),
        routes.clone(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .http_seeding(true)
    .with_scan_workers(Some(workers));
    let meta = super::super::early::target(b'x', 33)?;
    let topic = meta.info_hash;
    catalog.register_metainfo(meta, None, None, None).await?;
    let (tx, rx) = CommandQueue::channel(64);
    let (events, _) = tokio::sync::broadcast::channel(16);
    let task = tokio::spawn(SeedingLoop::new(catalog, rx, events).run());
    control(&tx).await?;
    let tree = root.join("tree");
    let arrival = tree.join("incoming/x");
    if matches!(case, Case::Path | Case::Tree) {
        let (prior, _) = scan(&tx, vec![tree.display().to_string()]).await?;
        assert_eq!(prior.files_registered, KNOWN as u64);
    }
    assert!(routes.http_seed(&topic).await.is_none());
    let path = arrival.display().to_string();
    let roots = match case {
        Case::Path => vec![path.clone()],
        Case::Tree => vec![tree.display().to_string()],
        // Sorted roots. The first root is a single committed observation
        // page of large files. The new small file is in the next page.
        Case::Backlog(_) => vec![
            root.join("bulk").display().to_string(),
            tree.join("incoming").display().to_string(),
        ],
    };
    let source = root.join("staged");
    std::fs::write(&source, [33; ARRIVAL])?;
    std::fs::rename(source, &arrival)?;
    let start = Instant::now();
    let (stop, mut stopped) = oneshot::channel();
    let run = async {
        let (result, hashed) = scan(&tx, roots).await?;
        let elapsed = start.elapsed();
        let _ = stop.send(());
        let extra = if matches!(case, Case::Backlog(_)) {
            LARGE
        } else {
            0
        };
        assert_eq!(hashed, (ARRIVAL + extra * LARGE_BYTES) as u64);
        assert_eq!(result.files_registered, 1 + extra as u64);
        let skipped = if matches!(case, Case::Tree) { KNOWN } else { 0 };
        assert_eq!(result.files_skipped, skipped as u64);
        Ok::<_, anyhow::Error>(elapsed)
    };
    let controls = async {
        let mut samples = Vec::new();
        loop {
            tokio::select! {
                _=&mut stopped=>break,
                _=sleep(Duration::from_millis(10))=>samples.push(control(&tx).await?),
            }
        }
        Ok::<_, anyhow::Error>(samples)
    };
    let (done, sample, mut times) = tokio::try_join!(
        run,
        observe(&mut conn, &routes, &topic, &path, start),
        controls
    )?;
    assert_eq!(db.count_have_pieces(&topic).await?, (2, 2));
    times.sort_unstable();
    let ms = |d: Duration| d.as_secs_f64() * 1000.;
    let controls = if let Some(last) = times.last() {
        format!(
            "n={} p95={:.2} worst={:.2}",
            times.len(),
            ms(times[(95 * times.len()).div_ceil(100) - 1]),
            ms(*last)
        )
    } else {
        "n=0".into()
    };
    eprintln!(
        "arrival round={round} case={case:?} discovered={:.2} staged={:.2} registered={:.2} verified={:.2} live={:.2} done={:.2} {controls}",
        ms(sample.discovered.unwrap()),
        ms(sample.staged.unwrap()),
        ms(sample.registered.unwrap()),
        ms(sample.verified.unwrap()),
        ms(sample.live.unwrap()),
        ms(done)
    );
    drop(tx);
    task.await?;
    std::fs::remove_file(arrival)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release arrival latency: 128 MiB warm backlog and fresh WAL per trial"]
async fn arrival_latency() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    std::fs::create_dir_all(root.join("tree/incoming"))?;
    std::fs::create_dir(root.join("bulk"))?;
    for (dir, count, size) in [("tree", KNOWN, 1024), ("bulk", LARGE, LARGE_BYTES)] {
        let mut data = vec![7; size];
        for i in 0..count {
            data[..8].copy_from_slice(&(i as u64).to_le_bytes());
            std::fs::write(root.join(dir).join(i.to_string()), &data)?;
        }
    }
    let modes = [Case::Path, Case::Tree, Case::Backlog(2), Case::Backlog(20)];
    for round in 0..4 {
        for offset in [0, 1, 3, 2] {
            timeout(
                Duration::from_secs(30),
                measure(&root, modes[(round + offset) % 4], round),
            )
            .await??;
        }
    }
    Ok(())
}
