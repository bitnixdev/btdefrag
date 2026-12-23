use std::sync::{Arc, Mutex};

use btdefrag_web_types::ScanStatusSummary;

use crate::storage::scan::{ScanProgress, ScanResult};

const MAX_REPORTED_ERRORS: usize = 20;

/// Shared state tracking the active or most recent web-triggered directory scan.
#[derive(Clone, Default)]
pub(super) struct ScanTracker {
    inner: Arc<Mutex<Option<ScanStatusSummary>>>,
}

impl ScanTracker {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn snapshot(&self) -> Option<ScanStatusSummary> {
        self.inner.lock().expect("scan tracker poisoned").clone()
    }

    /// Begin a new directory scan. Returns `Err(active_path)` if a scan is already running.
    pub(super) fn try_start(&self, path: String) -> Result<(), String> {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(current) = guard.as_ref()
            && current.active
        {
            return Err(current.path.clone());
        }
        *guard = Some(ScanStatusSummary {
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
        });
        Ok(())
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

    pub(super) fn finish_ok(&self, result: ScanResult) {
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

    pub(super) fn finish_err(&self, message: String) {
        let mut guard = self.inner.lock().expect("scan tracker poisoned");
        if let Some(status) = guard.as_mut() {
            status.active = false;
            status.phase = "error".to_owned();
            status.current_path.clear();
            status.error = Some(message);
        }
    }
}
