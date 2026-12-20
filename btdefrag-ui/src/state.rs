use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use rune::Tx;

use crate::backend::{Backend, BackendError, BackendReply, BackendSink, EventSink};
use crate::domain::{
    ActionKey, ActionKind, DashboardViewData, InfoHashHex, Route, ToastNotice,
    TorrentDetailViewData,
};

const DOWNLOAD_POLL_SECS: f64 = 1.5;

/// Load state for a route's snapshot, keeping every failure mode explicit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoadState<T> {
    Idle,
    Loading,
    Ready(T),
    Unavailable(String),
    NotFound(String),
    Error(String),
}

impl<T> LoadState<T> {
    fn from_error(err: BackendError) -> Self {
        match err {
            BackendError::Unavailable(msg) => Self::Unavailable(msg),
            BackendError::NotFound(msg) | BackendError::InvalidInput(msg) => Self::NotFound(msg),
            other => Self::Error(other.to_string()),
        }
    }

    pub fn ready(&self) -> Option<&T> {
        match self {
            Self::Ready(value) => Some(value),
            _ => None,
        }
    }
}

/// Tracks active mutation keys so pending buttons disable and prevent double-submission.
#[derive(Default)]
struct ActionTracker {
    seq: u64,
    active: BTreeSet<ActionKey>,
}

impl ActionTracker {
    fn begin(&mut self, key: ActionKey) -> Option<u64> {
        if !self.active.insert(key) {
            return None;
        }
        self.seq = self.seq.wrapping_add(1);
        Some(self.seq)
    }

    fn finish(&mut self, key: &ActionKey) {
        self.active.remove(key);
    }

    fn contains(&self, key: &ActionKey) -> bool {
        self.active.contains(key)
    }
}

/// Holds loaded snapshots, pending action deduplication keys, and the active toast banner.
pub struct ViewStore {
    dashboard: LoadState<Arc<DashboardViewData>>,
    torrent: LoadState<Arc<TorrentDetailViewData>>,
    actions: ActionTracker,
    toast: Option<ToastNotice>,
}

impl Default for ViewStore {
    fn default() -> Self {
        Self {
            dashboard: LoadState::Idle,
            torrent: LoadState::Idle,
            actions: ActionTracker::default(),
            toast: None,
        }
    }
}

/// Single-flight refresh coalescer (`1` in-flight + `1` pending bit) fenced by route epoch.
#[derive(Default)]
struct RefreshGate {
    epoch: u64,
    in_flight: bool,
    pending: bool,
    next_poll_at: Option<f64>,
}

impl RefreshGate {
    fn reset_for_route(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        self.in_flight = false;
        self.pending = false;
        self.next_poll_at = None;
    }

    fn try_begin(&mut self) -> Option<u64> {
        if self.in_flight {
            self.pending = true;
            return None;
        }
        self.in_flight = true;
        self.pending = false;
        Some(self.epoch)
    }

    fn finish(&mut self, epoch: u64) -> bool {
        if epoch != self.epoch {
            return false;
        }
        self.in_flight = false;
        true
    }

    fn take_pending(&mut self) -> bool {
        std::mem::take(&mut self.pending)
    }
}

/// Pairs the active `Backend` with the UI's reply sink.
pub struct Transport {
    backend: Arc<dyn Backend>,
    sink: Option<BackendSink>,
}

impl Transport {
    pub fn new(backend: Arc<dyn Backend>) -> Self {
        Self {
            backend,
            sink: None,
        }
    }

    pub fn attach_sink(&mut self, sink: BackendSink) {
        self.sink = Some(sink);
    }

    pub fn subscribe_events(
        &self,
        sink: EventSink,
    ) -> Option<Box<dyn crate::backend::EventSubscription>> {
        self.backend.subscribe_events(sink)
    }

    fn dispatch_route(&self, route: &Route, epoch: u64, initial: bool) {
        let Some(sink) = self.sink.clone() else {
            return;
        };
        match route {
            Route::Dashboard => self.backend.fetch_dashboard(epoch, initial, sink),
            Route::TorrentDetail(hash) => {
                self.backend
                    .fetch_torrent(hash.clone(), epoch, initial, sink)
            }
            Route::NotFound(_) => {}
        }
    }

    fn dispatch_action(&self, action: ActionKind, action_id: u64) {
        if let Some(sink) = self.sink.clone() {
            self.backend.execute_action(action, action_id, sink);
        }
    }
}

/// Thin mutable runtime edge required by Rune (<=4 fields).
pub struct UiState {
    route: Route,
    view: ViewStore,
    refresh: RefreshGate,
    transport: Transport,
}

impl UiState {
    pub fn new(route: Route, backend: Arc<dyn Backend>) -> Self {
        Self {
            route,
            view: ViewStore::default(),
            refresh: RefreshGate::default(),
            transport: Transport::new(backend),
        }
    }

    pub fn attach_sink(&mut self, sink: BackendSink) {
        self.transport.attach_sink(sink);
    }

    pub fn route(&self) -> &Route {
        &self.route
    }

    pub fn dashboard(&self) -> &LoadState<Arc<DashboardViewData>> {
        &self.view.dashboard
    }

    pub fn torrent(&self) -> &LoadState<Arc<TorrentDetailViewData>> {
        &self.view.torrent
    }

    pub fn toast(&self) -> Option<&ToastNotice> {
        self.view.toast.as_ref()
    }

    pub fn is_action_pending(&self, key: &ActionKey) -> bool {
        self.view.actions.contains(key)
    }

    pub fn dismiss_toast(&mut self) {
        self.view.toast = None;
    }

    pub fn start_initial_load(&mut self, initial_url: Option<&str>, tx: &mut Tx) -> bool {
        if let Some(url) = initial_url {
            self.route = Route::parse(url);
        }
        self.refresh.reset_for_route();
        self.mark_active_loading();
        tx.instant();
        self.request_refresh(true);
        true
    }

    pub fn subscribe_events(
        &self,
        sink: EventSink,
    ) -> Option<Box<dyn crate::backend::EventSubscription>> {
        self.transport.subscribe_events(sink)
    }

    pub fn navigate(&mut self, route: Route, push_history: bool, tx: &mut Tx) -> bool {
        if self.route == route && push_history {
            return false;
        }
        if push_history {
            let _ = tx.push_url(&route.canonical_path());
        }
        self.route = route;
        self.refresh.reset_for_route();
        self.mark_active_loading();
        tx.instant();
        self.request_refresh(true);
        true
    }

    pub fn on_url_change(&mut self, url: &str, tx: &mut Tx) -> bool {
        let next = Route::parse(url);
        if self.route == next {
            return false;
        }
        self.navigate(next, false, tx)
    }

    pub fn on_data_changed(&mut self) -> bool {
        self.request_refresh(false);
        false
    }

    pub fn trigger_action(&mut self, action: ActionKind) -> bool {
        let key = action.key();
        let Some(action_id) = self.view.actions.begin(key) else {
            return false;
        };
        self.transport.dispatch_action(action, action_id);
        true
    }

    pub fn apply_reply(&mut self, reply: BackendReply, tx: &mut Tx) -> bool {
        match reply {
            BackendReply::Dashboard {
                epoch,
                initial,
                result,
            } => {
                if !self.refresh.finish(epoch) || self.route != Route::Dashboard {
                    return false;
                }
                self.apply_dashboard_result(result, initial, tx);
                if self.refresh.take_pending() {
                    self.request_refresh(false);
                }
                true
            }
            BackendReply::Torrent {
                epoch,
                initial,
                result,
            } => {
                if !self.refresh.finish(epoch) || !matches!(self.route, Route::TorrentDetail(_)) {
                    return false;
                }
                self.apply_torrent_result(result, initial, tx);
                self.sync_download_poll(tx);
                if self.refresh.take_pending() {
                    self.request_refresh(false);
                }
                true
            }
            BackendReply::Action {
                key,
                action_id: _,
                result,
            } => {
                self.view.actions.finish(&key);
                match result {
                    Ok(outcome) => {
                        let ok = outcome.ok;
                        self.view.toast = Some(ToastNotice::from_outcome(outcome));
                        if ok {
                            self.request_refresh(false);
                        }
                    }
                    Err(err) => {
                        self.view.toast = Some(ToastNotice::new(false, err.to_string()));
                    }
                }
                true
            }
        }
    }

    /// Bounded periodic refresh strictly while viewing a torrent with active downloads.
    pub fn poll(&mut self, now: f64, tx: &mut Tx) -> bool {
        if !self.active_has_downloads() {
            self.refresh.next_poll_at = None;
            return false;
        }
        match self.refresh.next_poll_at {
            None => {
                self.refresh.next_poll_at = Some(now + DOWNLOAD_POLL_SECS);
                tx.wake_after(Duration::from_secs_f64(DOWNLOAD_POLL_SECS));
                false
            }
            Some(due) if now >= due => {
                self.refresh.next_poll_at = Some(now + DOWNLOAD_POLL_SECS);
                tx.wake_after(Duration::from_secs_f64(DOWNLOAD_POLL_SECS));
                self.request_refresh(false);
                false
            }
            Some(_) => false,
        }
    }

    pub fn open_torrent(&mut self, hash: InfoHashHex, tx: &mut Tx) -> bool {
        self.navigate(Route::TorrentDetail(hash), true, tx)
    }

    pub fn open_dashboard(&mut self, tx: &mut Tx) -> bool {
        self.navigate(Route::Dashboard, true, tx)
    }

    fn request_refresh(&mut self, initial: bool) {
        if matches!(self.route, Route::NotFound(_)) {
            return;
        }
        let Some(epoch) = self.refresh.try_begin() else {
            return;
        };
        self.transport.dispatch_route(&self.route, epoch, initial);
    }

    fn mark_active_loading(&mut self) {
        match self.route {
            Route::Dashboard => self.view.dashboard = LoadState::Loading,
            Route::TorrentDetail(_) => self.view.torrent = LoadState::Loading,
            Route::NotFound(_) => {}
        }
    }

    fn apply_dashboard_result(
        &mut self,
        result: Result<Arc<DashboardViewData>, BackendError>,
        initial: bool,
        tx: &mut Tx,
    ) {
        if initial {
            tx.instant();
        }
        match result {
            Ok(data) => self.view.dashboard = LoadState::Ready(data),
            Err(err) => {
                let keep_existing = matches!(self.view.dashboard, LoadState::Ready(_))
                    && !matches!(
                        err,
                        BackendError::Unavailable(_)
                            | BackendError::NotFound(_)
                            | BackendError::InvalidInput(_)
                    );
                if keep_existing {
                    self.view.toast = Some(ToastNotice::new(false, err.to_string()));
                } else {
                    self.view.dashboard = LoadState::from_error(err);
                }
            }
        }
    }

    fn apply_torrent_result(
        &mut self,
        result: Result<Arc<TorrentDetailViewData>, BackendError>,
        initial: bool,
        tx: &mut Tx,
    ) {
        if initial {
            tx.instant();
        }
        match result {
            Ok(data) => self.view.torrent = LoadState::Ready(data),
            Err(err) => {
                let keep_existing = matches!(self.view.torrent, LoadState::Ready(_))
                    && !matches!(
                        err,
                        BackendError::Unavailable(_)
                            | BackendError::NotFound(_)
                            | BackendError::InvalidInput(_)
                    );
                if keep_existing {
                    self.view.toast = Some(ToastNotice::new(false, err.to_string()));
                } else {
                    self.view.torrent = LoadState::from_error(err);
                }
            }
        }
    }

    fn active_has_downloads(&self) -> bool {
        matches!(self.route, Route::TorrentDetail(_))
            && self
                .view
                .torrent
                .ready()
                .is_some_and(|d| d.has_active_downloads())
    }

    fn sync_download_poll(&mut self, tx: &mut Tx) {
        if self.active_has_downloads() {
            if self.refresh.next_poll_at.is_none() {
                tx.wake_after(Duration::from_secs_f64(DOWNLOAD_POLL_SECS));
                tx.request_poll();
            }
        } else {
            self.refresh.next_poll_at = None;
        }
    }
}
