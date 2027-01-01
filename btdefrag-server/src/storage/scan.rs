use crate::storage::capacity::IngestCapacity;
mod imports;
pub(crate) use imports::Import;
mod queue;
mod work;

use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use futures::StreamExt;
use log::info;
use tokio::sync::{mpsc, oneshot};
use walkdir::WalkDir;

use crate::db::own::discovery::{Discovery, PendingScan, Resume};
use crate::storage::file_store::{
    FileStore, PreparedFile, RegisterResult, Registration, RetryRegistration, ScanHashes,
};

enum ScanInput<'a> {
    Inline(&'a [String], bool),
    Durable(Discovery),
}

/// Sample the wait independently of the operation's own progress notifications.
/// Keep polling the same future: a slow operation is never cancelled or restarted.
pub(crate) async fn observe_ingest<T>(stage: &'static str, work: impl Future<Output = T>) -> T {
    observe_progress(stage, work, String::new).await
}

/// Compare snapshots of the running operation. A heartbeat alone does not
/// establish that any work was done during the last interval.
pub(crate) async fn observe_progress<T>(
    stage: &'static str,
    work: impl Future<Output = T>,
    sample: impl Fn() -> String,
) -> T {
    let start = tokio::time::Instant::now();
    let mut last_change = start;
    let mut previous = sample();
    tokio::pin!(work);
    loop {
        match tokio::time::timeout(Duration::from_secs(30), &mut work).await {
            Ok(result) => {
                if !previous.is_empty() && start.elapsed() >= Duration::from_secs(30) {
                    let current = sample();
                    info!(
                        "ingest finished stage={stage} elapsed_s={} {current}",
                        start.elapsed().as_secs()
                    );
                } else {
                    log::debug!(
                        "ingest stage={stage} elapsed_ms={}",
                        start.elapsed().as_millis()
                    );
                }
                return result;
            }
            Err(_) => {
                let current = sample();
                let elapsed = start.elapsed().as_secs();
                if current == previous {
                    log::warn!(
                        "ingest waiting stage={stage} elapsed_s={elapsed} unchanged_s={} {current}",
                        last_change.elapsed().as_secs()
                    );
                } else {
                    info!("ingest progress stage={stage} elapsed_s={elapsed} {current}");
                    previous = current;
                    last_change = tokio::time::Instant::now();
                }
            }
        }
    }
}

/// One latest sample for the whole final pass. Polling never queues a
/// command; reporting another turn never waits for a progress receiver.
#[derive(Clone)]
pub struct MatchActivity(
    Arc<std::sync::Mutex<(tokio::time::Instant, btdefrag_web_types::ScanMatching)>>,
);

impl Default for MatchActivity {
    fn default() -> Self {
        Self(Arc::new(std::sync::Mutex::new((
            tokio::time::Instant::now(),
            Default::default(),
        ))))
    }
}
impl MatchActivity {
    pub(crate) fn sample(&self) -> (tokio::time::Instant, btdefrag_web_types::ScanMatching) {
        *self.0.lock().expect("match activity poisoned")
    }

    pub(crate) fn update(&self, change: impl FnOnce(&mut btdefrag_web_types::ScanMatching)) {
        let mut sample = self.0.lock().expect("match activity poisoned");
        change(&mut sample.1);
        sample.0 = tokio::time::Instant::now();
    }

    pub(crate) fn step(&self, step: btdefrag_web_types::MatchStep) {
        self.update(|p| p.step = step);
    }
}

/// Progress while a directory scan is walking, registering or reconciling files.
pub enum ScanProgress {
    Walking,
    Registering {
        found: u64,
        registered: u64,
        skipped: u64,
        current: PathBuf,
        rates: ScanRates,
        activity: ScanActivity,
    },
    Reconciling {
        matching: MatchActivity,
        matched_pages: u64,
        found: u64,
        registered: u64,
        skipped: u64,
    },
}

/// Sampled counters for this lease. No per-file status queries or path copies.
#[derive(Default)]
pub struct ScanActivity {
    pub lease: Option<i64>,
    pub run_id: Option<i64>,
    pub discovery_complete: bool,
    pub discovery_step: Option<btdefrag_web_types::DiscoveryStep>,
    pub discovery_pages: u64,
    pub preparation_complete: bool,
    pub registration_complete: bool,
    pub prepared: u64,
    pub active: usize,
    pub oldest_job: Option<tokio::time::Instant>,
    pub capacity_waiters: u64,
    pub waiting: u64,
    pub retries: u64,
    pub pending_registration: u64,
    pub preparation_bytes: u64,
    pub registration_bytes: u64,
    pub pending_edits: bool,
    pub additions: Option<btdefrag_web_types::AdditionStep>,
    pub edits: Option<btdefrag_web_types::EditStep>,
    pub matched_pages: u64,
    pub failures: btdefrag_web_types::ScanFailures,
    pub examples: Vec<String>,
}

pub struct ScanRates {
    pub hashed: u64,
    pub remaining: u64,
    pub elapsed: Duration,
    pub processed: u64,
}

pub(crate) struct ScanBatch {
    step: tokio::sync::watch::Sender<btdefrag_web_types::EditStep>,
    pub(crate) files: Vec<PreparedFile>,
    pub(crate) reply: oneshot::Sender<Result<Vec<Result<Registration>>>>,
}

impl ScanBatch {
    pub(crate) fn applying(&self) {
        self.step
            .send_replace(btdefrag_web_types::EditStep::Applying);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanStop {
    Pause,
    Cancel,
}
impl ScanStop {
    pub(crate) fn phase(self) -> &'static str {
        match self {
            Self::Pause => "paused",
            Self::Cancel => "cancelled",
        }
    }
}
impl std::fmt::Display for ScanStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Pause => "scan paused; progress saved",
            Self::Cancel => "scan cancelled; completed registrations kept",
        })
    }
}
impl std::error::Error for ScanStop {}

/// Result of a directory scan.
#[derive(Default)]
pub struct ScanResult {
    pub files_found: u64,
    pub files_registered: u64,
    pub files_skipped: u64,
    pub errors: Vec<String>,
    pub file_paths: Vec<String>,
    pub edited_paths: Vec<String>,
    /// Scanned `(file_id, canonical_disk_path)` pairs observed during this scan.
    pub seen_files: Vec<(i64, String)>,
    pub(crate) pending: Option<Discovery>,
    pub(crate) retry_registration: u64,
}

impl ScanResult {
    /// While the catalog is occupied, the run itself remains durable evidence
    /// of pending reconciliation, even after all additive receipts are gone.
    pub(crate) async fn reconciled(mut self) -> Result<Self> {
        if let Some(run) = self.pending.take() {
            // Healthy siblings still reach matching and verification. Never
            // retire the durable observations needed by rejected additions.
            anyhow::ensure!(
                self.retry_registration == 0,
                "{} file(s) need registration replay; resume scan or restart",
                self.retry_registration
            );
            self.errors.extend(run.finish().await?);
        }
        Ok(self)
    }
}

/// A directory scan that walks paths and registers files via FileStore.
pub struct DirectoryScan {
    matching: Option<mpsc::Sender<Discovery>>,
    fast: bool,
    file_store: FileStore,
    capacity: IngestCapacity,
}

impl DirectoryScan {
    pub fn new(file_store: FileStore) -> Self {
        Self::using(file_store, IngestCapacity::configured(None))
    }

    pub(crate) fn using(file_store: FileStore, capacity: IngestCapacity) -> Self {
        Self {
            file_store,
            matching: None,
            fast: false,
            capacity,
        }
    }

    pub(crate) fn with_fast_matching(self, fast: bool) -> Self {
        Self { fast, ..self }
    }

    pub(crate) fn with_matching(self, matching: mpsc::Sender<Discovery>) -> Self {
        Self {
            matching: Some(matching),
            ..self
        }
    }

    #[cfg(test)]
    pub(crate) fn with_workers(self, workers: Option<u8>) -> Self {
        Self {
            capacity: IngestCapacity::configured(workers),
            ..self
        }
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
            ScanInput::Durable(
                self.file_store
                    .discover(dirs, include_dotfiles, self.fast)
                    .await?,
            )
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
        match pending.resume().await? {
            Resume::Walk(run) => {
                self.process(ScanInput::Durable(run), progress_tx, Some(batches), false)
                    .await
            }
            // No discovery, retry dispatch or speculative matches. The
            // catalog must still settle withdrawals and durable refreshes
            // before normal lease-guarded retirement.
            Resume::Reconcile(run) => {
                self.file_store.restore_withdrawals(&run).await?;
                Ok(ScanResult {
                    pending: Some(run),
                    ..Default::default()
                })
            }
        }
    }

    async fn process(
        &self,
        input: ScanInput<'_>,
        progress_tx: &mpsc::Sender<ScanProgress>,
        batches: Option<mpsc::Sender<ScanBatch>>,
        include_paths: bool,
    ) -> Result<ScanResult> {
        let concurrency = self.capacity.concurrency()?;
        let _ = progress_tx.send(ScanProgress::Walking).await;
        let (discovery, totals, paths, mut errors) = match input {
            ScanInput::Durable(run) => {
                self.file_store.restore_withdrawals(&run).await?;
                // Only the lease travels here; registrations and pending
                // work survive a closed receiver or an interrupted process.
                if let Some(matching) = &self.matching {
                    let _ = matching.try_send(run.clone());
                }
                let (totals, paths) = run.start();
                (Some(run), totals, paths.boxed(), Vec::new())
            }
            ScanInput::Inline(dirs, include_dotfiles) => {
                let dirs_owned = dirs.to_vec();
                let (paths, errors) = tokio::task::spawn_blocking(move || {
                    let mut paths = Vec::new();
                    let mut errors = Vec::new();
                    for entry in imports::walk(dirs_owned, include_dotfiles) {
                        match entry {
                            Ok(file) => paths.push(file),
                            Err(error) => errors.push(error.to_string()),
                        }
                    }
                    (paths, errors)
                })
                .await
                .context("directory walk task panicked")?;
                let totals = crate::db::own::discovery::Totals {
                    complete: true,
                    files: paths.len() as u64,
                    bytes: paths.iter().map(|(_, len)| *len).sum(),
                    ..Default::default()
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
        let mut failures = btdefrag_web_types::ScanFailures {
            discovery: errors.len() as u64,
            ..Default::default()
        };
        let mut file_paths = Vec::new();
        let mut files_registered = 0;
        let mut files_skipped = 0;
        let mut seen_files_map = std::collections::BTreeMap::new();
        let mut edited_paths = Vec::new();
        let mut current = PathBuf::new();
        let started = Instant::now();
        let hashes = Arc::new(ScanHashes::new(self.capacity.clone()));
        let mut accounted = 0u64;
        let mut hashed_done = 0u64;
        let activity = Arc::new(work::Activity::default());
        let mut prepared = 0u64;
        let mut pending_registration = 0u64;
        let mut retry_registration = 0;
        let mut registration_bytes = 0u64;
        let work = work::scheduled(
            paths,
            self.file_store.clone(),
            hashes.clone(),
            concurrency,
            discovery.clone(),
            activity.clone(),
        );
        let chunks = preparation_batches(work);
        tokio::pin!(chunks);
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut registration = queue::RegistrationQueue::default();
        let mut exhausted = false;
        loop {
            if let (Some(run), Some(tx)) = (&discovery, &batches) {
                registration.dispatch(run, &self.file_store, tx);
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
                        let mut staged_bytes=0u64;
                        for item in chunk {
                            let (path, len, result) = item?;
                            if include_paths {
                                file_paths.push(path.display().to_string());
                            }
                            prepared+=1;
                            current = path;
                            accounted = accounted.saturating_add(len);
                            match result {
                                Ok(work::Preparation::Current(id)) => {
                                    files_skipped+=1;
                                    seen_files_map.insert(id,current.display().to_string());
                                }
                                Ok(work::Preparation::File(file)) => {
                                    staged_bytes+=len;
                                    hashed_done += file.hashed_bytes();
                                    files.push(file);
                                }
                                Err(e) => {
                                    if e.is::<work::Exhausted>(){failures.exhausted_reads+=1;}else{failures.preparation+=1;}
                                    errors.push(format!("{}: {e:#}", current.display()));
                                }
                            }
                        }

                        if files.is_empty() { continue; }
                        pending_registration+=files.len() as u64;
                        registration_bytes+=staged_bytes;
                        if batches.is_some() {
                            registration.extend(self.file_store.stage(&files).await?);
                            continue;
                        }
                        Some((self.file_store.commit_batch(files).await?,staged_bytes))
                    }
                }
            };
            if let Some((rows, settled_bytes)) = rows {
                pending_registration = pending_registration
                    .checked_sub(rows.len() as u64)
                    .context("more registration outcomes than staged files")?;
                registration_bytes = registration_bytes
                    .checked_sub(settled_bytes)
                    .context("more registration bytes than staged")?;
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
                        Err(e) => {
                            retry_registration += u64::from(e.is::<RetryRegistration>());
                            failures.registration += 1;
                            errors.push(format!("{e:#}"));
                        }
                    }
                }
                continue;
            }
            let snapshot = *totals.borrow();
            if discovery.is_some() {
                failures.discovery = snapshot.walk_errors;
            }
            let files_found = snapshot.files;
            let total = snapshot.bytes;
            let hashed = hashes.counted_bytes();
            let processed = accounted
                .saturating_add(hashed.saturating_sub(hashed_done))
                .min(total);
            let (active, oldest_job, waiting, retries) = activity.sample();
            let (run_id, matched_pages) = discovery.as_ref().map(Discovery::progress).unzip();
            let _ = progress_tx
                .send(ScanProgress::Registering {
                    activity: ScanActivity {
                        lease: discovery.as_ref().map(Discovery::lease),
                        run_id,
                        matched_pages: matched_pages.unwrap_or_default(),
                        discovery_complete: snapshot.complete,
                        discovery_step: discovery
                            .as_ref()
                            .filter(|_| !snapshot.complete)
                            .map(Discovery::walk_step),
                        discovery_pages: snapshot.pages,
                        preparation_complete: exhausted,
                        registration_complete: done,
                        active,
                        oldest_job,
                        capacity_waiters: hashes.waiting_for_capacity().min(active as u64),
                        waiting,
                        retries,
                        prepared,
                        pending_registration,
                        preparation_bytes: total.saturating_sub(accounted),
                        registration_bytes,
                        pending_edits: registration.has_edits(),
                        additions: registration.addition_step(),
                        edits: registration.edit_step(),
                        failures,
                        examples: errors.iter().take(5).cloned().collect(),
                    },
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
        match self.file_store.count_paused(&seen_files_map).await {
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
            "scan registration complete: {} found, {} registered, {} skipped, {} errors",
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
            seen_files: seen_files_map.into_iter().collect(),
            pending: discovery,
            retry_registration,
        })
    }
}

// A small arrival can finish while the other slots are still reading large
// files. Limit its first staging wait without fragmenting every bulk page.
fn preparation_batches<S: futures::Stream>(work: S) -> impl futures::Stream<Item = Vec<S::Item>> {
    async_stream::stream! {
        // The first batch can be a short tail at EOF. Fuse across both
        // adapters so the dispatcher is never polled again after termination.
        let work=work.fuse();
        tokio::pin!(work);
        let first=tokio_stream::StreamExt::chunks_timeout(work.as_mut(),32,Duration::from_millis(8));
        tokio::pin!(first);
        if let Some(batch)=first.next().await{
            yield batch;
            let bulk=tokio_stream::StreamExt::chunks_timeout(work,32,Duration::from_millis(100));
            tokio::pin!(bulk);
            while let Some(batch)=bulk.next().await{yield batch;}
        }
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

    #[tokio::test(start_paused = true)]
    async fn progress_samples_cover_busy_and_idle_intervals_without_restarting_work() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let completed = AtomicUsize::new(0);
        let samples = std::sync::Mutex::new(Vec::new());
        let work = async {
            for delay in [10, 55, 6] {
                tokio::time::sleep(Duration::from_secs(delay)).await;
                completed.fetch_add(1, Relaxed);
            }
            completed.load(Relaxed)
        };
        let result = observe_progress("matching.non_exact", work, || {
            let n = completed.load(Relaxed);
            samples.lock().unwrap().push(n);
            n.to_string()
        })
        .await;
        assert_eq!(result, 3);
        assert_eq!(*samples.lock().unwrap(), [0, 1, 1, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_first_partial_batch_flushes_early() {
        let (tx, rx) = mpsc::channel(64);
        let pages = preparation_batches(tokio_stream::wrappers::ReceiverStream::new(rx));
        tokio::pin!(pages);
        for (n, delay) in [(0, 8), (1, 100)] {
            tx.send(n).await.unwrap();
            assert!(futures::poll!(pages.next()).is_pending());
            tokio::time::advance(Duration::from_millis(delay - 1)).await;
            assert!(futures::poll!(pages.next()).is_pending());
            tokio::time::advance(Duration::from_millis(1)).await;
            assert_eq!(
                futures::poll!(pages.next()),
                std::task::Poll::Ready(Some(vec![n]))
            );
        }
        for n in 2..35 {
            tx.send(n).await.unwrap();
        }
        assert_eq!(
            futures::poll!(pages.next()),
            std::task::Poll::Ready(Some((2..34).collect()))
        );
        drop(tx);
        assert_eq!(pages.next().await, Some(vec![34]));
        assert!(pages.next().await.is_none());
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
