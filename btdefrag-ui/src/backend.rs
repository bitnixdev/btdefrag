use std::fmt;
use std::sync::{Arc, Mutex};

use btdefrag_web_types::ActionOutcome;

use crate::domain::{
    ActionKey, ActionKind, ActivityViewData, InfoHashHex, TorrentDetailViewData,
    TrackerListSettingsViewData,
};

/// Typed transport and HTTP error states surfaced explicitly in the UI.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackendError {
    InvalidInput(String),
    NotFound(String),
    Unavailable(String),
    Http { status: u16, message: String },
    Network(String),
    Decode(String),
}

impl BackendError {
    pub fn from_status(status: u16, message: String) -> Self {
        match status {
            400 => Self::InvalidInput(message),
            404 => Self::NotFound(message),
            503 => Self::Unavailable(message),
            _ => Self::Http { status, message },
        }
    }
}

impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(msg) => f.write_str(msg),
            Self::NotFound(msg) => f.write_str(msg),
            Self::Unavailable(msg) => f.write_str(msg),
            Self::Http { message, .. } => f.write_str(message),
            Self::Network(msg) => write!(f, "network error: {msg}"),
            Self::Decode(msg) => write!(f, "invalid response: {msg}"),
        }
    }
}

/// Async result delivered back to `UiState` via `BackendSink`.
#[derive(Clone, Debug)]
pub enum BackendReply {
    Scan {
        epoch: u64,
        result: Result<Option<Box<btdefrag_web_types::ScanStatusSummary>>, BackendError>,
    },
    Activity {
        epoch: u64,
        initial: bool,
        result: Result<Arc<ActivityViewData>, BackendError>,
    },
    Library {
        epoch: u64,
        initial: bool,
        result: Result<Arc<btdefrag_web_types::BrowsePage>, BackendError>,
    },
    File {
        epoch: u64,
        initial: bool,
        result: Result<Arc<crate::domain::FileViewData>, BackendError>,
    },
    Torrent {
        epoch: u64,
        initial: bool,
        result: Result<Arc<TorrentDetailViewData>, BackendError>,
    },
    TrackerSettings {
        epoch: u64,
        initial: bool,
        result: Result<Arc<TrackerListSettingsViewData>, BackendError>,
    },
    Action {
        key: ActionKey,
        action_id: u64,
        result: Result<ActionOutcome, BackendError>,
    },
    TorrentUploaded {
        key: ActionKey,
        action_id: u64,
        result: Result<ActionOutcome, BackendError>,
        info_hash: Option<InfoHashHex>,
    },
    MagnetAdded {
        key: ActionKey,
        action_id: u64,
        result: Result<ActionOutcome, BackendError>,
        info_hash: Option<InfoHashHex>,
    },
    TrackerSettingsUpdated {
        key: ActionKey,
        action_id: u64,
        result: Result<(ActionOutcome, Arc<TrackerListSettingsViewData>), BackendError>,
    },
}

pub type BackendSink = Arc<dyn Fn(BackendReply) + Send + Sync + 'static>;
#[derive(Clone, Copy)]
pub enum Invalidation {
    Page,
    Scan,
}
pub type EventSink = Arc<dyn Fn(Invalidation) + Send + Sync + 'static>;
pub type FilePickSink = Arc<dyn Fn(u64, Result<(String, Vec<u8>), String>) + Send + Sync + 'static>;

/// Owns a live SSE subscription separately from immutable `Arc` snapshots.
/// Dropping closes the underlying stream and releases event listeners.
pub trait EventSubscription: 'static {}

/// Abstraction over daemon HTTP/SSE endpoints so native tests run against `FakeBackend`.
pub trait Backend: Send + Sync + 'static {
    fn fetch_scan(&self, epoch: u64, reply: BackendSink);
    fn fetch_library(
        &self,
        query: btdefrag_web_types::BrowseQuery,
        scan_after: Option<i64>,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    );
    fn fetch_file(
        &self,
        hash: crate::domain::FileHash,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    );
    fn fetch_activity(
        &self,
        scan_after: Option<i64>,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    );
    fn fetch_torrent(&self, hash: InfoHashHex, epoch: u64, initial: bool, reply: BackendSink);
    fn fetch_tracker_settings(&self, epoch: u64, initial: bool, reply: BackendSink);
    fn execute_action(&self, action: ActionKind, action_id: u64, reply: BackendSink);
    fn subscribe_events(&self, _sink: EventSink) -> Option<Box<dyn EventSubscription>> {
        None
    }
    fn pick_torrent_file(&self, _expected_gen: u64, _sink: FilePickSink) {}
}

/// No-op backend used by default on native headless builds without a scripted fake.
#[derive(Default)]
pub struct IdleBackend;

impl Backend for IdleBackend {
    fn fetch_scan(&self, _epoch: u64, _reply: BackendSink) {}
    fn fetch_activity(
        &self,
        _scan_after: Option<i64>,
        _epoch: u64,
        _initial: bool,
        _reply: BackendSink,
    ) {
    }
    fn fetch_library(
        &self,
        _query: btdefrag_web_types::BrowseQuery,
        _scan_after: Option<i64>,
        _epoch: u64,
        _initial: bool,
        _reply: BackendSink,
    ) {
    }
    fn fetch_file(
        &self,
        _hash: crate::domain::FileHash,
        _epoch: u64,
        _initial: bool,
        _reply: BackendSink,
    ) {
    }
    fn fetch_torrent(&self, _hash: InfoHashHex, _epoch: u64, _initial: bool, _reply: BackendSink) {}
    fn fetch_tracker_settings(&self, _epoch: u64, _initial: bool, _reply: BackendSink) {}
    fn execute_action(&self, _action: ActionKind, _action_id: u64, _reply: BackendSink) {}
}

/// Recorded request captured by `FakeBackend` for deterministic tests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FakeRequest {
    Scan {
        epoch: u64,
    },
    Activity {
        scan_after: Option<i64>,
        epoch: u64,
        initial: bool,
    },
    Library {
        scan_after: Option<i64>,
        query: Box<btdefrag_web_types::BrowseQuery>,
        epoch: u64,
        initial: bool,
    },
    File {
        hash: crate::domain::FileHash,
        epoch: u64,
        initial: bool,
    },
    Torrent {
        hash: InfoHashHex,
        epoch: u64,
        initial: bool,
    },
    TrackerSettings {
        epoch: u64,
        initial: bool,
    },
    Action {
        action: ActionKind,
        action_id: u64,
    },
}

struct PendingRequest {
    request: FakeRequest,
    reply: BackendSink,
}

#[derive(Default)]
struct FakeInner {
    pending: Vec<PendingRequest>,
    history: Vec<FakeRequest>,
    event_sinks: Vec<EventSink>,
    pick_sinks: Vec<(u64, FilePickSink)>,
}

/// Hand-written fake backend implementing `Backend` for native unit & headless tests.
#[derive(Clone, Default)]
pub struct FakeBackend {
    inner: Arc<Mutex<FakeInner>>,
}

impl FakeBackend {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn history(&self) -> Vec<FakeRequest> {
        self.inner.lock().unwrap().history.clone()
    }

    pub fn pending_count(&self) -> usize {
        self.inner.lock().unwrap().pending.len()
    }

    pub fn emit_data_changed(&self) {
        let sinks = self.inner.lock().unwrap().event_sinks.clone();
        for sink in sinks {
            sink(Invalidation::Page);
        }
    }

    pub fn emit_scan_progress(&self) {
        let sinks = self.inner.lock().unwrap().event_sinks.clone();
        for sink in sinks {
            sink(Invalidation::Scan);
        }
    }

    pub fn reply_next_scan(
        &self,
        result: Result<Option<btdefrag_web_types::ScanStatusSummary>, BackendError>,
    ) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let Some(pos) = inner
            .pending
            .iter()
            .position(|p| matches!(p.request, FakeRequest::Scan { .. }))
        else {
            return false;
        };
        let PendingRequest { request, reply } = inner.pending.remove(pos);
        drop(inner);
        let FakeRequest::Scan { epoch } = request else {
            unreachable!()
        };
        reply(BackendReply::Scan {
            epoch,
            result: result.map(|scan| scan.map(Box::new)),
        });
        true
    }

    pub fn pick_request_count(&self) -> usize {
        self.inner.lock().unwrap().pick_sinks.len()
    }

    pub fn reply_next_pick(&self, result: Result<(String, Vec<u8>), String>) -> bool {
        let entry = {
            let mut inner = self.inner.lock().unwrap();
            if inner.pick_sinks.is_empty() {
                None
            } else {
                Some(inner.pick_sinks.remove(0))
            }
        };
        let Some((expected_gen, sink)) = entry else {
            return false;
        };
        sink(expected_gen, result);
        true
    }

    pub fn reply_next_activity(&self, result: Result<Arc<ActivityViewData>, BackendError>) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner
                .pending
                .iter()
                .position(|p| matches!(p.request, FakeRequest::Activity { .. }));
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::Activity { epoch, initial, .. } = request {
            reply(BackendReply::Activity {
                epoch,
                initial,
                result,
            });
            true
        } else {
            false
        }
    }

    pub fn reply_next_library(
        &self,
        result: Result<Arc<btdefrag_web_types::BrowsePage>, BackendError>,
    ) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner
                .pending
                .iter()
                .position(|p| matches!(p.request, FakeRequest::Library { .. }));
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::Library { epoch, initial, .. } = request {
            reply(BackendReply::Library {
                epoch,
                initial,
                result,
            });
            true
        } else {
            false
        }
    }
    pub fn reply_next_file(
        &self,
        result: Result<Arc<crate::domain::FileViewData>, BackendError>,
    ) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner
                .pending
                .iter()
                .position(|p| matches!(p.request, FakeRequest::File { .. }));
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::File { epoch, initial, .. } = request {
            reply(BackendReply::File {
                epoch,
                initial,
                result,
            });
            true
        } else {
            false
        }
    }

    pub fn reply_next_torrent(
        &self,
        result: Result<Arc<TorrentDetailViewData>, BackendError>,
    ) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner
                .pending
                .iter()
                .position(|p| matches!(p.request, FakeRequest::Torrent { .. }));
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::Torrent { epoch, initial, .. } = request {
            reply(BackendReply::Torrent {
                epoch,
                initial,
                result,
            });
            true
        } else {
            false
        }
    }

    pub fn reply_next_tracker_settings(
        &self,
        result: Result<Arc<TrackerListSettingsViewData>, BackendError>,
    ) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner
                .pending
                .iter()
                .position(|p| matches!(p.request, FakeRequest::TrackerSettings { .. }));
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::TrackerSettings { epoch, initial } = request {
            reply(BackendReply::TrackerSettings {
                epoch,
                initial,
                result,
            });
            true
        } else {
            false
        }
    }

    pub fn reply_next_action(&self, result: Result<ActionOutcome, BackendError>) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner
                .pending
                .iter()
                .position(|p| matches!(p.request, FakeRequest::Action { .. }));
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::Action { action, action_id } = request {
            reply(BackendReply::Action {
                key: action.key(),
                action_id,
                result,
            });
            true
        } else {
            false
        }
    }

    pub fn reply_next_tracker_settings_action(
        &self,
        result: Result<(ActionOutcome, Arc<TrackerListSettingsViewData>), BackendError>,
    ) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner.pending.iter().position(|p| {
                matches!(
                    p.request,
                    FakeRequest::Action {
                        action: ActionKind::SaveTrackerListUrls(_)
                            | ActionKind::RefreshTrackerLists,
                        ..
                    }
                )
            });
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::Action { action, action_id } = request {
            reply(BackendReply::TrackerSettingsUpdated {
                key: action.key(),
                action_id,
                result,
            });
            true
        } else {
            false
        }
    }

    pub fn reply_next_magnet(
        &self,
        result: Result<ActionOutcome, BackendError>,
        info_hash: Option<InfoHashHex>,
    ) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner.pending.iter().position(|p| {
                matches!(
                    p.request,
                    FakeRequest::Action {
                        action: ActionKind::AddMagnet { .. },
                        ..
                    }
                )
            });
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::Action { action, action_id } = request {
            reply(BackendReply::MagnetAdded {
                key: action.key(),
                action_id,
                result,
                info_hash,
            });
            true
        } else {
            false
        }
    }

    pub fn reply_next_upload(
        &self,
        result: Result<ActionOutcome, BackendError>,
        info_hash: Option<InfoHashHex>,
    ) -> bool {
        let found = {
            let mut inner = self.inner.lock().unwrap();
            let pos = inner.pending.iter().position(|p| {
                matches!(
                    p.request,
                    FakeRequest::Action {
                        action: ActionKind::UploadTorrent { .. },
                        ..
                    }
                )
            });
            pos.map(|idx| inner.pending.remove(idx))
        };
        let Some(PendingRequest { request, reply }) = found else {
            return false;
        };
        if let FakeRequest::Action { action, action_id } = request {
            reply(BackendReply::TorrentUploaded {
                key: action.key(),
                action_id,
                result,
                info_hash,
            });
            true
        } else {
            false
        }
    }
}

struct FakeSubscription;
impl EventSubscription for FakeSubscription {}

impl Backend for FakeBackend {
    fn fetch_scan(&self, epoch: u64, reply: BackendSink) {
        let request = FakeRequest::Scan { epoch };
        let mut inner = self.inner.lock().unwrap();
        inner.history.push(request.clone());
        inner.pending.push(PendingRequest { request, reply });
    }
    fn fetch_activity(
        &self,
        scan_after: Option<i64>,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    ) {
        let req = FakeRequest::Activity {
            scan_after,
            epoch,
            initial,
        };
        let mut inner = self.inner.lock().unwrap();
        inner.history.push(req.clone());
        inner.pending.push(PendingRequest {
            request: req,
            reply,
        });
    }

    fn fetch_library(
        &self,
        query: btdefrag_web_types::BrowseQuery,
        scan_after: Option<i64>,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    ) {
        let req = FakeRequest::Library {
            scan_after,
            query: Box::new(query),
            epoch,
            initial,
        };
        let mut inner = self.inner.lock().unwrap();
        inner.history.push(req.clone());
        inner.pending.push(PendingRequest {
            request: req,
            reply,
        });
    }
    fn fetch_file(
        &self,
        hash: crate::domain::FileHash,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    ) {
        let req = FakeRequest::File {
            hash,
            epoch,
            initial,
        };
        let mut inner = self.inner.lock().unwrap();
        inner.history.push(req.clone());
        inner.pending.push(PendingRequest {
            request: req,
            reply,
        });
    }

    fn fetch_torrent(&self, hash: InfoHashHex, epoch: u64, initial: bool, reply: BackendSink) {
        let req = FakeRequest::Torrent {
            hash,
            epoch,
            initial,
        };
        let mut inner = self.inner.lock().unwrap();
        inner.history.push(req.clone());
        inner.pending.push(PendingRequest {
            request: req,
            reply,
        });
    }

    fn fetch_tracker_settings(&self, epoch: u64, initial: bool, reply: BackendSink) {
        let req = FakeRequest::TrackerSettings { epoch, initial };
        let mut inner = self.inner.lock().unwrap();
        inner.history.push(req.clone());
        inner.pending.push(PendingRequest {
            request: req,
            reply,
        });
    }

    fn execute_action(&self, action: ActionKind, action_id: u64, reply: BackendSink) {
        let req = FakeRequest::Action { action, action_id };
        let mut inner = self.inner.lock().unwrap();
        inner.history.push(req.clone());
        inner.pending.push(PendingRequest {
            request: req,
            reply,
        });
    }

    fn subscribe_events(&self, sink: EventSink) -> Option<Box<dyn EventSubscription>> {
        self.inner.lock().unwrap().event_sinks.push(sink);
        Some(Box::new(FakeSubscription))
    }

    fn pick_torrent_file(&self, expected_gen: u64, sink: FilePickSink) {
        self.inner
            .lock()
            .unwrap()
            .pick_sinks
            .push((expected_gen, sink));
    }
}
