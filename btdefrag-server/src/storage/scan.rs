mod queue;

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use futures::StreamExt;
use log::info;
use tokio::sync::{mpsc, oneshot};
use walkdir::WalkDir;

use crate::db::own::discovery::{Discovery, PendingScan};
use crate::storage::file_store::{FileStore, PreparedFile, RegisterResult, Registration};

enum ScanInput<'a> {
    Inline(&'a [String], bool),
    Durable(Discovery),
}

/// Sample the wait independently of the operation's own progress notifications.
/// Keep polling the same future: a slow operation is never cancelled or restarted.
pub(crate) async fn observe_ingest<T>(stage: &'static str, work: impl Future<Output = T>) -> T {
    let start = tokio::time::Instant::now();
    tokio::pin!(work);
    loop {
        match tokio::time::timeout(Duration::from_secs(30), &mut work).await {
            Ok(result) => {
                log::debug!(
                    "ingest stage={stage} elapsed_ms={}",
                    start.elapsed().as_millis()
                );
                return result;
            }
            Err(_) => log::warn!(
                "ingest waiting stage={stage} elapsed_s={}",
                start.elapsed().as_secs()
            ),
        }
    }
}

/// Progress while a directory scan is walking or registering files.
pub enum ScanProgress {
    Walking,
    Registering {
        found: u64,
        registered: u64,
        skipped: u64,
        current: PathBuf,
        rates: ScanRates,
    },
    Reconciling {
        found: u64,
        registered: u64,
        skipped: u64,
    },
}

pub struct ScanRates {
    pub hashed: u64,
    pub remaining: u64,
    pub elapsed: Duration,
    pub processed: u64,
}

pub(crate) struct ScanBatch {
    pub(crate) files: Vec<PreparedFile>,
    pub(crate) reply: oneshot::Sender<Result<Vec<Result<Registration>>>>,
}

/// Result of a directory scan.
pub struct ScanResult {
    pub files_found: u64,
    pub files_registered: u64,
    pub files_skipped: u64,
    pub errors: Vec<String>,
    pub file_paths: Vec<String>,
    pub edited_paths: Vec<String>,
    /// Scanned `(file_id, canonical_disk_path)` pairs observed during this scan.
    pub seen_files: Vec<(i64, String)>,
}

/// A directory scan that walks paths and registers files via FileStore.
pub struct DirectoryScan {
    file_store: FileStore,
    workers: Option<u8>,
}

impl DirectoryScan {
    pub fn new(file_store: FileStore) -> Self {
        Self {
            file_store,
            workers: None,
        }
    }

    pub(crate) fn with_workers(self, workers: Option<u8>) -> Self {
        Self { workers, ..self }
    }

    /// Scan the given directories, registering all regular files.
    /// When `include_dotfiles` is false, files and directories starting with '.' are skipped.
    /// Sends progress updates to `progress_tx` during the walk and registration phases.
    pub async fn scan_directories(
        &self,
        dirs: &[String],
        include_dotfiles: bool,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<ScanResult> {
        self.run(dirs, include_dotfiles, progress_tx, None, true)
            .await
    }

    pub(crate) async fn run(
        &self,
        dirs: &[String],
        include_dotfiles: bool,
        progress_tx: &mpsc::Sender<ScanProgress>,
        batches: Option<mpsc::Sender<ScanBatch>>,
        include_paths: bool,
    ) -> Result<ScanResult> {
        let input = if batches.is_some() {
            ScanInput::Durable(self.file_store.discover(dirs, include_dotfiles).await?)
        } else {
            ScanInput::Inline(dirs, include_dotfiles)
        };
        self.process(input, progress_tx, batches, include_paths)
            .await
    }

    pub(crate) async fn resume(
        &self,
        pending: PendingScan,
        progress_tx: &mpsc::Sender<ScanProgress>,
        batches: mpsc::Sender<ScanBatch>,
    ) -> Result<ScanResult> {
        self.process(
            ScanInput::Durable(pending.reopen().await?),
            progress_tx,
            Some(batches),
            false,
        )
        .await
    }

    async fn process(
        &self,
        input: ScanInput<'_>,
        progress_tx: &mpsc::Sender<ScanProgress>,
        batches: Option<mpsc::Sender<ScanBatch>>,
        include_paths: bool,
    ) -> Result<ScanResult> {
        let concurrency = self.workers.map(usize::from).unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map_or(4, usize::from)
                .min(4)
        });
        anyhow::ensure!(
            (1..=32).contains(&concurrency),
            "scan workers must be 1..=32"
        );
        let _ = progress_tx.send(ScanProgress::Walking).await;
        let (discovery, totals, paths, mut errors) = match input {
            ScanInput::Durable(run) => {
                let (totals, paths) = run.start();
                (Some(run), totals, paths.boxed(), Vec::new())
            }
            ScanInput::Inline(dirs, include_dotfiles) => {
                let dirs_owned = dirs.to_vec();
                let (paths, errors) = tokio::task::spawn_blocking(move || {
                    let mut paths = Vec::new();
                    let mut errors = Vec::new();
                    for dir in dirs_owned {
                        for item in WalkDir::new(dir)
                            .follow_links(false)
                            .into_iter()
                            .filter_entry(|e| {
                                include_dotfiles
                                    || e.depth() == 0
                                    || !e.file_name().to_string_lossy().starts_with('.')
                            })
                        {
                            match item {
                                Ok(e) if e.file_type().is_file() => match e.metadata() {
                                    Ok(m) => paths.push((e.into_path(), m.len())),
                                    Err(e) => errors.push(e.to_string()),
                                },
                                Ok(_) => {}
                                Err(e) => errors.push(e.to_string()),
                            }
                        }
                    }
                    (paths, errors)
                })
                .await
                .context("directory walk task panicked")?;
                let totals = crate::db::own::discovery::Totals {
                    files: paths.len() as u64,
                    bytes: paths.iter().map(|(_, len)| *len).sum(),
                };
                (
                    None,
                    tokio::sync::watch::channel(totals).1,
                    futures::stream::iter(
                        paths.into_iter().map(|(path, len)| Ok((path, len, None))),
                    )
                    .boxed(),
                    errors,
                )
            }
        };
        let mut file_paths = Vec::new();
        let mut files_registered = 0;
        let mut files_skipped = 0;
        let mut seen_files_map = std::collections::BTreeMap::new();
        let mut edited_paths = Vec::new();
        let mut current = PathBuf::new();
        let started = Instant::now();
        let bytes = Arc::new(AtomicU64::new(0));
        let mut accounted = 0u64;
        let mut hashed_done = 0u64;
        let work = paths
            .map(|entry| {
                let bytes = bytes.clone();
                let store = self.file_store.clone();
                // A lookup must keep polling even while the catalog waits for a
                // write connection. Never park a pooled connection in the stream.
                async move {
                    let (path, len, observation) = entry?;
                    tokio::spawn(async move {
                        let result = store
                            .prepare_observed(&path, Some(bytes), observation)
                            .await;
                        (path, len, result)
                    })
                    .await
                    .context("scan worker failed")
                }
            })
            .buffer_unordered(concurrency);
        let chunks = tokio_stream::StreamExt::chunks_timeout(work, 32, Duration::from_millis(100));
        tokio::pin!(chunks);
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut registration = queue::RegistrationQueue::default();
        let mut exhausted = false;
        loop {
            if let (Some(run), Some(tx)) = (&discovery, &batches) {
                registration.dispatch(run, tx);
            }
            let done = exhausted && registration.is_empty();
            let rows = if done {
                None
            } else {
                tokio::select! {
                    biased;
                    _ = timer.tick() => None,
                    result = registration.receive(), if !registration.is_empty() => Some(result?),
                    next = chunks.next(), if !exhausted => {
                        let Some(chunk) = next else {
                            exhausted = true;
                            continue;
                        };
                        let mut files = Vec::with_capacity(chunk.len());
                        for item in chunk {
                            let (path, len, result) = item?;
                            if include_paths {
                                file_paths.push(path.display().to_string());
                            }
                            current = path;
                            accounted = accounted.saturating_add(len);
                            match result {
                                Ok(file) => {
                                    hashed_done += file.hashed_bytes();
                                    files.push(file);
                                }
                                Err(e) => errors.push(format!("{}: {e:#}", current.display())),
                            }
                        }

                        if files.is_empty() { continue; }
                        if batches.is_some() {
                            registration.extend(self.file_store.stage(&files).await?);
                            continue;
                        }
                        Some(self.file_store.commit_batch(files).await?)
                    }
                }
            };
            if let Some(rows) = rows {
                for row in rows {
                    match row {
                        Ok(row) => {
                            let id = match row.result {
                                RegisterResult::Registered(id) => {
                                    files_registered += 1;
                                    id
                                }
                                RegisterResult::AlreadyKnown(id) => {
                                    files_skipped += 1;
                                    id
                                }
                            };
                            edited_paths.extend(row.edited);
                            seen_files_map.insert(id, row.path);
                        }
                        Err(e) => errors.push(format!("{e:#}")),
                    }
                }
                continue;
            }
            let snapshot = *totals.borrow();
            let files_found = snapshot.files;
            let total = snapshot.bytes;
            let hashed = bytes.load(Ordering::Relaxed);
            let processed = accounted
                .saturating_add(hashed.saturating_sub(hashed_done))
                .min(total);
            let _ = progress_tx
                .send(ScanProgress::Registering {
                    found: files_found,
                    registered: files_registered,
                    skipped: files_skipped,
                    current: current.clone(),
                    rates: ScanRates {
                        hashed,
                        remaining: total - processed,
                        elapsed: started.elapsed(),
                        processed,
                    },
                })
                .await;
            if done {
                break;
            }
        }

        let files_found = totals.borrow().files;
        if let Some(run) = discovery {
            errors.extend(run.finish().await?);
        }
        let ids: Vec<i64> = seen_files_map.keys().copied().collect();
        let seen_files: Vec<(i64, String)> = seen_files_map.into_iter().collect();
        match self.file_store.count_paused(&ids).await {
            Ok(paused_matches) if paused_matches > 0 => {
                info!(
                    "scan matched {} paused file(s); sharing remains paused until resume-file",
                    paused_matches
                );
            }
            Ok(_) => {}
            Err(e) => {
                log::debug!("scan: failed to count paused matches: {e}");
            }
        }

        info!(
            "scan complete: {} found, {} registered, {} skipped, {} errors",
            files_found,
            files_registered,
            files_skipped,
            errors.len()
        );

        Ok(ScanResult {
            files_found,
            files_registered,
            files_skipped,
            errors,
            file_paths,
            edited_paths,
            seen_files,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::own::OwnDb;

    #[tokio::test(start_paused = true)]
    async fn slow_operation_survives_multiple_observation_intervals() {
        let (tx, rx) = oneshot::channel();
        let task = tokio::spawn(observe_ingest("matching.non_exact", rx));
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_secs(31)).await;
            assert!(!task.is_finished());
        }
        tx.send(42).unwrap();
        assert_eq!(task.await.unwrap().unwrap(), 42);
    }

    /// Compare the same warm files with and without discovery and SQLite registration.
    /// Run with --release --ignored --nocapture; use a fresh WAL database per scan.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "manual ingest baseline; writes up to 384 MiB to a temporary directory"]
    async fn scan_throughput() -> Result<()> {
        use crate::storage::file_store::FileDigest;
        use rand::{RngCore, SeedableRng};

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

            for n in [4, 8, 12, 16, 24] {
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
                eprintln!(
                    "{workload} workers={n} files={count} MiB={mib:.1} standalone_MiB_s={:.1} scan_MiB_s={:.1} efficiency={:.1}%",
                    mib / standalone.as_secs_f64(),
                    mib / elapsed.as_secs_f64(),
                    100.0 * standalone.as_secs_f64() / elapsed.as_secs_f64()
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn batch_rescan_hashes_only_new_bytes_and_preserves_renamed_identity() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let dir = tempfile::tempdir()?;
        for i in 0..67u8 {
            std::fs::write(dir.path().join(i.to_string()), [i; 4097])?;
        }
        let paths = [dir.path().display().to_string()];
        let scan = DirectoryScan::new(FileStore::new(db.clone()));
        let (tx, mut rx) = mpsc::channel(32);
        let first = scan.scan_directories(&paths, false, &tx).await?;
        assert_eq!(first.files_registered, 67);
        let original = first
            .seen_files
            .iter()
            .find(|(_, p)| p.ends_with("/0"))
            .unwrap()
            .0;
        while rx.try_recv().is_ok() {}
        std::fs::rename(dir.path().join("0"), dir.path().join("moved"))?;
        std::fs::write(dir.path().join("1"), b"replacement")?;
        let second = scan.scan_directories(&paths, false, &tx).await?;
        assert_eq!((second.files_registered, second.files_skipped), (1, 66));
        assert!(
            second
                .seen_files
                .iter()
                .any(|(id, p)| *id == original && p.ends_with("/moved"))
        );
        let mut last = None;
        while let Ok(event) = rx.try_recv() {
            if let ScanProgress::Registering { rates, .. } = event {
                last = Some(rates);
            }
        }
        let last = last.unwrap();
        assert_eq!((last.hashed, last.remaining), (11, 0));
        Ok(())
    }

    #[tokio::test]
    async fn scan_registers_empty_zero_byte_files() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let dir = tempfile::tempdir()?;
        let empty = dir.path().join("empty.txt");
        std::fs::write(&empty, b"")?;

        let (tx, _rx) = mpsc::channel(16);
        let res = DirectoryScan::new(store)
            .scan_directories(&[dir.path().to_string_lossy().into_owned()], false, &tx)
            .await?;

        assert_eq!(res.files_found, 1);
        assert_eq!(res.files_registered, 1);
        assert_eq!(res.files_skipped, 0);
        assert!(res.errors.is_empty());

        let files = db.list_managed_files().await?;
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].0.size, 0);
        Ok(())
    }
}
