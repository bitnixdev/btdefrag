use std::sync::{Arc, Mutex};

use super::events::{EventTx, StateEvent};
use btdefrag_web_types::{ScanPipeline, ScanStatusSummary};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant};

use crate::storage::scan::{ScanProgress, ScanResult};

#[cfg(test)]
mod tests;

const MAX_REPORTED_ERRORS: usize = 20;

/// Shared admission and status for HTTP, gRPC and recovered scans.
#[derive(Clone, Default)]
pub struct ScanTracker {
    inner: Arc<Mutex<Option<Tracked>>>,
}

struct Tracked {
    status: ScanStatusSummary,
    started: Instant,
    changed: Instant,
    sampled: Instant,
    discovered: Instant,
    prepared: Instant,
    oldest_job: Option<Instant>,
    registered: Instant,
    reconciling: Option<Instant>,
    matching: Option<crate::storage::scan::MatchActivity>,
}

impl Tracked {
    fn snapshot(&self) -> ScanStatusSummary {
        let mut status = self.status.clone();
        if status.active {
            let now = Instant::now();
            if let Some(p) = &mut status.pipeline {
                let age = |at: Instant| (now - at).as_millis() as u64;
                p.elapsed_ms = age(self.started);
                p.oldest_job_ms = self.oldest_job.map(age);
                if !p.discovery_complete {
                    p.discovery_idle_ms = age(self.discovered);
                }
                if !p.preparation_complete && status.files_found > p.prepared {
                    p.preparation_idle_ms = age(self.prepared);
                }
                if p.pending_registration > 0 {
                    p.registration_idle_ms = age(self.registered);
                }
                if let Some(start) = self.reconciling {
                    p.reconciliation_ms = age(start);
                }
                p.last_progress_ms_ago = age(self.changed);
                if let Some(matching) = &self.matching {
                    let (changed, sample) = matching.sample();
                    p.matching = Some(sample);
                    p.last_progress_ms_ago = p.last_progress_ms_ago.min(age(changed));
                }
            }
            if status.phase == "registering"
                && let Some(rates) = &mut status.rates
            {
                rates.elapsed_ms += (now - self.sampled).as_millis() as u64;
            }
        }
        status
    }
}

impl ScanTracker {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn snapshot(&self) -> Option<ScanStatusSummary> {
        self.inner
            .lock()
            .expect("scan tracker poisoned")
            .as_ref()
            .map(Tracked::snapshot)
    }

    pub(super) async fn report(
        &self,
        db: &crate::db::own::OwnDb,
    ) -> anyhow::Result<Option<ScanStatusSummary>> {
        // The independent clock remains available even during a writer wait.
        // Read only on demand; never hold the tracker mutex across SQL.
        let mut status = self.snapshot();
        if let Some(work) = crate::db::own::matching::Deferred::status(db).await? {
            status
                .get_or_insert_with(|| ScanStatusSummary {
                    phase: "background".into(),
                    ..Default::default()
                })
                .background = Some(work);
        }
        if let Some(scan) = &mut status
            && scan.active
            && let Some(p) = &mut scan.pipeline
            && let (Some(id), Some(lease)) = (p.run_id, p.lease)
        {
            if p.pending_registration > 0 {
                p.oldest_receipt_ms = db.oldest_receipt_ms(id, lease).await?;
            }
            if p.failures.is_some_and(|f| f.discovery > 0)
                && let Some(message) = db.walk_error_example(id, lease).await?
            {
                scan.errors.insert(0, message);
                scan.errors.truncate(5);
            }
        }
        Ok(status)
    }

    /// Begin a new directory scan. Returns `Err(active_path)` if a scan is already running.
    #[cfg(test)]
    pub(crate) fn try_start(&self, path: String) -> Result<(), String> {
        self.try_run(path, None)
    }

    pub(crate) fn try_run(&self, path: String, run_id: Option<i64>) -> Result<(), String> {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(current) = guard.as_ref()
            && current.status.active
        {
            return Err(current.status.path.clone());
        }
        *guard = Some(Self::walking(path, run_id));
        Ok(())
    }

    /// Move directly to the next recovered root without reopening admission.
    pub(crate) fn advance(&self, path: String, run_id: i64) {
        *self.inner.lock().expect("scan tracker poisoned") =
            Some(Self::walking(path, Some(run_id)));
    }

    fn walking(path: String, run_id: Option<i64>) -> Tracked {
        let now = Instant::now();
        Tracked {
            started: now,
            changed: now,
            sampled: now,
            discovered: now,
            prepared: now,
            oldest_job: None,
            registered: now,
            reconciling: None,
            matching: None,
            status: ScanStatusSummary {
                background: None,
                pipeline: Some(ScanPipeline {
                    run_id,
                    ..Default::default()
                }),
                active: true,
                phase: "walking".to_owned(),
                path,
                files_found: 0,
                files_registered: 0,
                files_skipped: 0,
                current_path: String::new(),
                rates: None,
                errors: Vec::new(),
                error: None,
            },
        }
    }

    /// Drain progress independently of the initiating client. Only the
    /// terminal result owns the full path list; the tracker keeps a summary.
    pub(crate) async fn drive(
        self,
        queue: crate::swarm::commands::CommandQueue,
        events: EventTx,
        command: impl FnOnce(
            mpsc::Sender<ScanProgress>,
            tokio::sync::oneshot::Sender<anyhow::Result<ScanResult>>,
        ) -> crate::swarm::commands::Command,
        observe: impl FnMut(&ScanProgress),
    ) -> anyhow::Result<ScanResult> {
        let _ = events.send(StateEvent::DataChanged);
        let (progress, rx) = mpsc::channel(64);
        let (reply, result) = tokio::sync::oneshot::channel();
        let request = command(progress, reply);
        let submit = async move {
            queue
                .send(request)
                .await
                .map_err(|_| anyhow::anyhow!("seeding loop unavailable"))?;
            result
                .await
                .map_err(|_| anyhow::anyhow!("seeding loop dropped reply"))?
        };
        let (result, ()) = tokio::join!(submit, self.observe(rx, events.clone(), observe));
        match &result {
            Ok(scan) => self.finish_ok(scan),
            Err(error) => self.interrupted(error),
        }
        let _ = events.send(StateEvent::DataChanged);
        result
    }

    pub(crate) async fn follow(self, progress_rx: mpsc::Receiver<ScanProgress>, events: EventTx) {
        self.observe(progress_rx, events, |_| {}).await;
    }

    async fn observe(
        &self,
        mut progress_rx: mpsc::Receiver<ScanProgress>,
        events: EventTx,
        mut observe: impl FnMut(&ScanProgress),
    ) {
        const PROGRESS_EVENT_MIN_INTERVAL: std::time::Duration =
            std::time::Duration::from_millis(500);
        let mut last_phase: Option<u8> = None;
        let mut last_registered = 0;
        let mut data_changed = false;
        let mut last_emit: Option<tokio::time::Instant> = None;
        loop {
            // Invalidate even when no producer can send progress (including
            // catalog admission and final reconciliation). Never enqueue work.
            let progress =
                match tokio::time::timeout(Duration::from_secs(2), progress_rx.recv()).await {
                    Ok(Some(progress)) => progress,
                    Ok(None) => break,
                    Err(_) => {
                        let _ = events.send(if std::mem::take(&mut data_changed) {
                            StateEvent::DataChanged
                        } else {
                            StateEvent::ScanProgress
                        });
                        last_emit = Some(Instant::now());
                        continue;
                    }
                };
            let phase_id = match &progress {
                crate::storage::scan::ScanProgress::Walking => 0,
                crate::storage::scan::ScanProgress::Registering { registered, .. } => {
                    data_changed |= *registered != last_registered;
                    last_registered = *registered;
                    1
                }
                crate::storage::scan::ScanProgress::Reconciling { .. } => 2,
            };
            observe(&progress);
            self.record_progress(progress);
            let now = tokio::time::Instant::now();
            let phase_changed = last_phase != Some(phase_id);
            let interval_elapsed = last_emit
                .is_none_or(|prev| now.duration_since(prev) >= PROGRESS_EVENT_MIN_INTERVAL);
            if phase_changed || interval_elapsed {
                last_phase = Some(phase_id);
                last_emit = Some(now);
                let dirty = std::mem::take(&mut data_changed);
                let _ = events.send(if phase_changed || dirty {
                    StateEvent::DataChanged
                } else {
                    StateEvent::ScanProgress
                });
            }
        }
    }

    pub(super) fn record_progress(&self, progress: ScanProgress) {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        let Some(tracked) = guard.as_mut().filter(|t| {
            t.status.active && !matches!(t.status.phase.as_str(), "paused" | "cancelled")
        }) else {
            return;
        };
        let status = &mut tracked.status;
        let previous = status.pipeline.clone();
        let previous_found = status.files_found;
        let previous_registered = (status.files_registered, status.files_skipped);
        let previous_hashed = status.rates.as_ref().map(|r| r.bytes_hashed);
        let previous_phase = status.phase.clone();
        tracked.sampled = Instant::now();
        match progress {
            ScanProgress::Walking => {
                status.phase = "walking".to_owned();
            }
            ScanProgress::Registering {
                found,
                registered,
                skipped,
                current,
                rates,
                activity: a,
            } => {
                tracked.oldest_job = a.oldest_job;
                status.errors = a.examples;
                status.pipeline = Some(ScanPipeline {
                    run_id: a.run_id,
                    lease: a.lease,
                    discovery_complete: a.discovery_complete,
                    discovery_step: a.discovery_step,
                    discovery_pages: a.discovery_pages,
                    preparation_complete: a.preparation_complete,
                    registration_complete: a.registration_complete,
                    prepared: a.prepared,
                    active_jobs: a.active as u64,
                    capacity_waiters: a.capacity_waiters,
                    pending_retries: a.waiting,
                    retries: a.retries,
                    pending_registration: a.pending_registration,
                    preparation_bytes: a.preparation_bytes,
                    registration_bytes: a.registration_bytes,
                    pending_edits: a.pending_edits,
                    additions: a.additions,
                    edits: a.edits,
                    early_pages: a.matched_pages,
                    errors: a.failures.total(),
                    failures: Some(a.failures),
                    ..Default::default()
                });
                status.rates = Some(btdefrag_web_types::ScanRates {
                    bytes_hashed: rates.hashed,
                    bytes_remaining: rates.remaining,
                    elapsed_ms: rates.elapsed.as_millis() as u64,
                    bytes_processed: rates.processed,
                });
                status.phase = "registering".to_owned();
                status.files_found = found;
                status.files_registered = registered;
                status.files_skipped = skipped;
                status.current_path = current.display().to_string();
            }
            ScanProgress::Reconciling {
                matching,
                matched_pages,
                found,
                registered,
                skipped,
            } => {
                if let Some(p) = &mut status.pipeline {
                    p.early_pages = matched_pages;
                }
                tracked.matching = Some(matching);
                tracked.reconciling.get_or_insert(tracked.sampled);
                status.phase = "reconciling".to_owned();
                status.files_found = found;
                status.files_registered = registered;
                status.files_skipped = skipped;
                status.current_path.clear();
            }
        }
        let discovered = previous_found != status.files_found
            || previous.as_ref().map(|p| p.discovery_pages)
                != status.pipeline.as_ref().map(|p| p.discovery_pages);
        let registered = previous_registered != (status.files_registered, status.files_skipped);
        let hashed = previous_hashed != status.rates.as_ref().map(|r| r.bytes_hashed);
        if discovered {
            tracked.discovered = tracked.sampled;
        }
        if let (Some(old), Some(new)) = (&previous, &status.pipeline) {
            // More input is not evidence that the consumer made progress.
            if hashed || old.prepared != new.prepared || old.prepared >= previous_found {
                tracked.prepared = tracked.sampled;
            }
            if registered
                || old.pending_registration == 0
                || new.pending_registration < old.pending_registration
            {
                tracked.registered = tracked.sampled;
            }
        }
        if previous_phase != status.phase
            || previous != status.pipeline
            || discovered
            || registered
            || hashed
        {
            tracked.changed = tracked.sampled;
        }
    }

    pub(crate) fn finish_ok(&self, result: &ScanResult) {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(tracked) = guard.as_mut() {
            tracked.status = tracked.snapshot();
            let status = &mut tracked.status;
            if let Some(p) = &mut status.pipeline {
                p.errors = result.errors.len() as u64;
                if let Some(f) = &mut p.failures {
                    f.reconciliation = p.errors.saturating_sub(f.total());
                }
                p.reconciliation_complete = true;
                p.discovery_complete = true;
                p.registration_complete = true;
                p.preparation_complete = true;
                p.last_progress_ms_ago = 0;
            }
            status.active = false;
            status.phase = "done".to_owned();
            status.files_found = result.files_found;
            status.files_registered = result.files_registered;
            status.files_skipped = result.files_skipped;
            status.current_path.clear();
            status.errors = result
                .errors
                .iter()
                .take(MAX_REPORTED_ERRORS)
                .cloned()
                .collect();
            status.error = None;
        }
    }

    // Keep admission reserved until the catalog finishes restoring its
    // swarms. Ignore buffered progress from the aborted producer.
    pub(crate) fn stopped_during_startup(&self, stop: crate::storage::scan::ScanStop) {
        if let Some(t) = self.inner.lock().expect("scan tracker poisoned").as_mut() {
            t.status.phase = stop.phase().into();
            t.status.current_path.clear();
        }
    }

    pub(crate) fn interrupted(&self, error: &anyhow::Error) {
        let stop = error.downcast_ref::<crate::storage::scan::ScanStop>();
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(tracked) = guard.as_mut() {
            tracked.status = tracked.snapshot();
            let status = &mut tracked.status;
            status.active = false;
            status.phase = stop.map_or("error", |s| s.phase()).to_owned();
            status.current_path.clear();
            status.error = stop.is_none().then(|| format!("{error:#}"));
        }
    }
}
