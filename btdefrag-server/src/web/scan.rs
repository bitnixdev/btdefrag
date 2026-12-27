use std::sync::{Arc, Mutex};

use super::events::{EventTx, StateEvent};
use btdefrag_web_types::ScanStatusSummary;
use tokio::sync::mpsc;

use crate::storage::scan::{ScanProgress, ScanResult};

const MAX_REPORTED_ERRORS: usize = 20;

/// Shared status for web-triggered and automatically resumed scans.
#[derive(Clone, Default)]
pub struct ScanTracker {
    inner: Arc<Mutex<Option<ScanStatusSummary>>>,
}

impl ScanTracker {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn snapshot(&self) -> Option<ScanStatusSummary> {
        self.inner.lock().expect("scan tracker poisoned").clone()
    }

    /// Begin a new directory scan. Returns `Err(active_path)` if a scan is already running.
    pub(crate) fn try_start(&self, path: String) -> Result<(), String> {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(current) = guard.as_ref()
            && current.active
        {
            return Err(current.path.clone());
        }
        *guard = Some(Self::walking(path));
        Ok(())
    }

    /// Move directly to the next recovered root without reopening admission.
    pub(crate) fn advance(&self, path: String) {
        *self.inner.lock().expect("scan tracker poisoned") = Some(Self::walking(path));
    }

    fn walking(path: String) -> ScanStatusSummary {
        ScanStatusSummary {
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
        }
    }

    pub(crate) async fn follow(
        self,
        mut progress_rx: mpsc::Receiver<ScanProgress>,
        events: EventTx,
    ) {
        const PROGRESS_EVENT_MIN_INTERVAL: std::time::Duration =
            std::time::Duration::from_millis(500);
        let mut last_phase: Option<u8> = None;
        let mut last_emit: Option<tokio::time::Instant> = None;
        while let Some(progress) = progress_rx.recv().await {
            let phase_id = match &progress {
                crate::storage::scan::ScanProgress::Walking => 0,
                crate::storage::scan::ScanProgress::Registering { .. } => 1,
                crate::storage::scan::ScanProgress::Reconciling { .. } => 2,
            };
            self.record_progress(progress);
            let now = tokio::time::Instant::now();
            let phase_changed = last_phase != Some(phase_id);
            let interval_elapsed = last_emit
                .is_none_or(|prev| now.duration_since(prev) >= PROGRESS_EVENT_MIN_INTERVAL);
            if phase_changed || interval_elapsed {
                last_phase = Some(phase_id);
                last_emit = Some(now);
                let _ = events.send(StateEvent::DataChanged);
            }
        }
    }

    pub(super) fn record_progress(&self, progress: ScanProgress) {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        let Some(status) = guard.as_mut() else {
            return;
        };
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
            } => {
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
                found,
                registered,
                skipped,
            } => {
                status.phase = "reconciling".to_owned();
                status.files_found = found;
                status.files_registered = registered;
                status.files_skipped = skipped;
                status.current_path.clear();
            }
        }
    }

    pub(crate) fn finish_ok(&self, result: ScanResult) {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(status) = guard.as_mut() {
            status.active = false;
            status.phase = "done".to_owned();
            status.files_found = result.files_found;
            status.files_registered = result.files_registered;
            status.files_skipped = result.files_skipped;
            status.current_path.clear();
            status.errors = result
                .errors
                .into_iter()
                .take(MAX_REPORTED_ERRORS)
                .collect();
            status.error = None;
        }
    }

    pub(crate) fn finish_err(&self, message: String) {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(status) = guard.as_mut() {
            status.active = false;
            status.phase = "error".to_owned();
            status.current_path.clear();
            status.error = Some(message);
        }
    }
}
