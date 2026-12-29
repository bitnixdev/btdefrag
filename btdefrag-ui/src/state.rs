use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use rune::{FileHandle, TextEdit, Tx};

use crate::backend::{Backend, BackendError, BackendReply, BackendSink, EventSink, FilePickSink};
use crate::domain::{
    ActionKey, ActionKind, DashboardViewData, DownloadId, FileId, InfoHashHex, Route, ToastNotice,
    TorrentDetailViewData, TrackerListSettingsViewData, TransferFilter,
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

/// Closed state of the expandable dashboard add-transfer composer.
#[derive(Default)]
pub enum AddComposer {
    #[default]
    Closed,
    Magnet {
        uri: TextEdit,
        output_dir: TextEdit,
    },
    Upload {
        data_dir: TextEdit,
        file_name: Option<String>,
        file_bytes: Option<Vec<u8>>,
        drag_hover: bool,
    },
    Scan {
        path: TextEdit,
        include_dotfiles: bool,
    },
}

/// Dashboard filter, search query, and expandable add-transfer composer state.
#[derive(Default)]
pub struct WorkspaceControls {
    pub filter: TransferFilter,
    pub library_search: TextEdit,
    pub search: TextEdit,
    pub composer: AddComposer,
    composer_gen: u64,
    pub tracker_url_input: TextEdit,
}

impl WorkspaceControls {
    pub fn composer_gen(&self) -> u64 {
        self.composer_gen
    }

    pub fn bump_composer_gen(&mut self) -> u64 {
        self.composer_gen = self.composer_gen.wrapping_add(1);
        self.composer_gen
    }

    pub fn open_magnet(&mut self) {
        if !matches!(self.composer, AddComposer::Magnet { .. }) {
            self.bump_composer_gen();
            self.composer = AddComposer::Magnet {
                uri: TextEdit::default(),
                output_dir: TextEdit::default(),
            };
        }
    }

    pub fn open_upload(&mut self) {
        if !matches!(self.composer, AddComposer::Upload { .. }) {
            self.bump_composer_gen();
            self.composer = AddComposer::Upload {
                data_dir: TextEdit::default(),
                file_name: None,
                file_bytes: None,
                drag_hover: false,
            };
        }
    }

    pub fn open_scan(&mut self) {
        if !matches!(self.composer, AddComposer::Scan { .. }) {
            self.bump_composer_gen();
            self.composer = AddComposer::Scan {
                path: TextEdit::default(),
                include_dotfiles: false,
            };
        }
    }

    pub fn close_composer(&mut self) {
        if !matches!(self.composer, AddComposer::Closed) {
            self.bump_composer_gen();
            self.composer = AddComposer::Closed;
        }
    }

    pub fn close_composer_if_gen(&mut self, expected_gen: u64) -> bool {
        if self.composer_gen == expected_gen && !matches!(self.composer, AddComposer::Closed) {
            self.bump_composer_gen();
            self.composer = AddComposer::Closed;
            true
        } else {
            false
        }
    }

    pub fn set_upload_file_if_gen(
        &mut self,
        expected_gen: u64,
        name: String,
        bytes: Vec<u8>,
    ) -> bool {
        if self.composer_gen != expected_gen {
            return false;
        }
        if let AddComposer::Upload {
            file_name,
            file_bytes,
            drag_hover,
            ..
        } = &mut self.composer
        {
            *file_name = Some(name);
            *file_bytes = Some(bytes);
            *drag_hover = false;
            true
        } else {
            false
        }
    }

    pub fn set_upload_file(&mut self, name: String, bytes: Vec<u8>) {
        if let AddComposer::Upload {
            file_name,
            file_bytes,
            drag_hover,
            ..
        } = &mut self.composer
        {
            *file_name = Some(name);
            *file_bytes = Some(bytes);
            *drag_hover = false;
        } else {
            self.bump_composer_gen();
            self.composer = AddComposer::Upload {
                data_dir: TextEdit::default(),
                file_name: Some(name),
                file_bytes: Some(bytes),
                drag_hover: false,
            };
        }
    }

    pub fn set_drag_hover(&mut self, hover: bool) {
        if let AddComposer::Upload { drag_hover, .. } = &mut self.composer {
            *drag_hover = hover;
        }
    }
}

/// Captured draft fields for an async submission so late replies never discard newer edits.
#[derive(Clone, Debug, PartialEq, Eq)]
enum SubmittedDraft {
    Magnet {
        uri: String,
        output_dir: Option<String>,
    },
    Upload {
        filename: String,
        data_dir: Option<String>,
    },
    Scan {
        path: String,
        include_dotfiles: bool,
    },
    TrackerListUrl(String),
}

impl SubmittedDraft {
    fn matches(&self, composer: &AddComposer) -> bool {
        match (self, composer) {
            (
                Self::Magnet { uri, output_dir },
                AddComposer::Magnet {
                    uri: cur_uri,
                    output_dir: cur_out,
                },
            ) => cur_uri.text.trim() == uri && trimmed_non_empty(&cur_out.text) == *output_dir,
            (
                Self::Upload { filename, data_dir },
                AddComposer::Upload {
                    data_dir: cur_dir,
                    file_name: Some(cur_name),
                    ..
                },
            ) => cur_name == filename && trimmed_non_empty(&cur_dir.text) == *data_dir,
            (
                Self::Scan {
                    path,
                    include_dotfiles,
                },
                AddComposer::Scan {
                    path: cur_path,
                    include_dotfiles: cur_dotfiles,
                },
            ) => cur_path.text.trim() == path && cur_dotfiles == include_dotfiles,
            _ => false,
        }
    }
}

/// Captured composer generation, draft fields, and originating route for an async submission.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SubmissionContext {
    composer_gen: u64,
    origin_route: Route,
    draft: SubmittedDraft,
}

/// Tracks active mutation keys so pending buttons disable and prevent double-submission.
#[derive(Default)]
struct ActionTracker {
    seq: u64,
    active: BTreeSet<ActionKey>,
    submissions: BTreeMap<u64, SubmissionContext>,
}

impl ActionTracker {
    fn begin(&mut self, key: ActionKey) -> Option<u64> {
        if !self.active.insert(key) {
            return None;
        }
        self.seq = self.seq.wrapping_add(1);
        Some(self.seq)
    }

    fn begin_submission(&mut self, key: ActionKey, context: SubmissionContext) -> Option<u64> {
        let action_id = self.begin(key)?;
        self.submissions.insert(action_id, context);
        Some(action_id)
    }

    fn finish(&mut self, key: &ActionKey, action_id: u64) -> Option<SubmissionContext> {
        self.active.remove(key);
        self.submissions.remove(&action_id)
    }

    fn contains(&self, key: &ActionKey) -> bool {
        self.active.contains(key)
    }
}

/// Holds loaded snapshots, workspace controls, pending action keys, and the active toast banner.
pub struct ViewStore {
    dashboard: LoadState<Arc<DashboardViewData>>,
    library: LoadState<Arc<btdefrag_web_types::LibraryPage>>,
    file: LoadState<Arc<crate::domain::FileViewData>>,
    torrent: LoadState<Arc<TorrentDetailViewData>>,
    tracker_settings: LoadState<Arc<TrackerListSettingsViewData>>,
    cancel_scan: Option<(i64, i64)>,
    actions: ActionTracker,
    toast: Option<ToastNotice>,
    controls: WorkspaceControls,
}

impl Default for ViewStore {
    fn default() -> Self {
        Self {
            dashboard: LoadState::Idle,
            library: LoadState::Idle,
            file: LoadState::Idle,
            torrent: LoadState::Idle,
            tracker_settings: LoadState::Idle,
            cancel_scan: None,
            actions: ActionTracker::default(),
            toast: None,
            controls: WorkspaceControls::default(),
        }
    }
}

/// Single-flight refresh coalescer (`1` in-flight + `1` pending bit) fenced by route epoch.
#[derive(Default)]
struct RefreshGate {
    scan_after: Option<i64>,
    shown_after: Option<i64>,
    epoch: u64,
    in_flight: bool,
    pending: bool,
    next_poll_at: Option<f64>,
}

impl RefreshGate {
    fn reset_for_route(&mut self) {
        self.scan_after = None;
        self.shown_after = None;
        self.supersede();
    }

    fn scan_response(&mut self, ok: bool) {
        if ok {
            self.shown_after = self.scan_after;
        } else {
            self.scan_after = self.shown_after;
        }
    }

    fn supersede(&mut self) {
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

/// Pairs the active `Backend` with the UI's reply and file-pick sinks.
pub struct Transport {
    backend: Arc<dyn Backend>,
    sink: Option<BackendSink>,
    file_sink: Option<FilePickSink>,
}

impl Transport {
    pub fn new(backend: Arc<dyn Backend>) -> Self {
        Self {
            backend,
            sink: None,
            file_sink: None,
        }
    }

    pub fn attach_sink(&mut self, sink: BackendSink) {
        self.sink = Some(sink);
    }

    pub fn attach_file_sink(&mut self, sink: FilePickSink) {
        self.file_sink = Some(sink);
    }

    pub fn subscribe_events(
        &self,
        sink: EventSink,
    ) -> Option<Box<dyn crate::backend::EventSubscription>> {
        self.backend.subscribe_events(sink)
    }

    fn pick_torrent_file(&self, expected_gen: u64) {
        if let Some(sink) = self.file_sink.clone() {
            self.backend.pick_torrent_file(expected_gen, sink);
        }
    }

    fn dispatch_route(&self, route: &Route, scan_after: Option<i64>, epoch: u64, initial: bool) {
        let Some(sink) = self.sink.clone() else {
            return;
        };
        match route {
            Route::Dashboard => self
                .backend
                .fetch_dashboard(scan_after, epoch, initial, sink),
            Route::Files | Route::Browse(_) => self.backend.fetch_library(
                route.library_query().unwrap(),
                scan_after,
                epoch,
                initial,
                sink,
            ),
            Route::FileDetail(hash) => self.backend.fetch_file(hash.clone(), epoch, initial, sink),
            Route::TorrentDetail(hash) => {
                self.backend
                    .fetch_torrent(hash.clone(), epoch, initial, sink)
            }
            Route::Settings => self.backend.fetch_tracker_settings(epoch, initial, sink),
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

    pub fn attach_file_sink(&mut self, sink: FilePickSink) {
        self.transport.attach_file_sink(sink);
    }

    pub fn route(&self) -> &Route {
        &self.route
    }

    pub fn dashboard(&self) -> &LoadState<Arc<DashboardViewData>> {
        &self.view.dashboard
    }

    pub fn file(&self) -> &LoadState<Arc<crate::domain::FileViewData>> {
        &self.view.file
    }

    pub fn torrent(&self) -> &LoadState<Arc<TorrentDetailViewData>> {
        &self.view.torrent
    }

    pub fn tracker_settings(&self) -> &LoadState<Arc<TrackerListSettingsViewData>> {
        &self.view.tracker_settings
    }

    pub fn tracker_url_edit(&self) -> &TextEdit {
        &self.view.controls.tracker_url_input
    }

    pub fn tracker_url_edit_mut(&mut self) -> &mut TextEdit {
        &mut self.view.controls.tracker_url_input
    }

    pub fn toast(&self) -> Option<&ToastNotice> {
        self.view.toast.as_ref()
    }

    pub fn filter(&self) -> TransferFilter {
        self.view.controls.filter
    }

    pub fn search_edit(&self) -> &TextEdit {
        &self.view.controls.search
    }

    pub fn search_edit_mut(&mut self) -> &mut TextEdit {
        &mut self.view.controls.search
    }

    pub fn search_query(&self) -> &str {
        &self.view.controls.search.text
    }

    pub fn composer(&self) -> &AddComposer {
        &self.view.controls.composer
    }

    pub(crate) fn confirming_scan(&self, id: i64, lease: i64) -> bool {
        self.view.cancel_scan == Some((id, lease))
    }
    pub(crate) fn confirm_scan_cancel(&mut self, scan: Option<(i64, i64)>) {
        self.view.cancel_scan = scan;
    }

    pub fn is_action_pending(&self, key: &ActionKey) -> bool {
        self.view.actions.contains(key)
    }

    pub fn hash_copied(&mut self, ok: bool) {
        self.view.toast = Some(ToastNotice::new(
            ok,
            if ok {
                "SHA-256 copied"
            } else {
                "Could not copy SHA-256"
            },
        ));
    }

    pub fn dismiss_toast(&mut self) {
        self.view.toast = None;
    }

    pub fn set_filter(&mut self, filter: TransferFilter) {
        self.view.controls.filter = filter;
    }

    pub fn open_magnet_composer(&mut self) {
        self.view.controls.open_magnet();
    }

    pub fn open_upload_composer(&mut self) {
        self.view.controls.open_upload();
    }

    pub fn open_scan_composer(&mut self) {
        self.view.controls.open_scan();
    }

    pub fn close_composer(&mut self) {
        self.view.controls.close_composer();
    }

    pub fn scan_path_edit_mut(&mut self) -> Option<&mut TextEdit> {
        match &mut self.view.controls.composer {
            AddComposer::Scan { path, .. } => Some(path),
            _ => None,
        }
    }

    pub fn toggle_scan_dotfiles(&mut self) {
        if let AddComposer::Scan {
            include_dotfiles, ..
        } = &mut self.view.controls.composer
        {
            *include_dotfiles = !*include_dotfiles;
        }
    }

    pub fn submit_scan(&mut self) -> bool {
        let (path, include_dotfiles) = match &self.view.controls.composer {
            AddComposer::Scan {
                path,
                include_dotfiles,
            } => {
                let trimmed = path.text.trim().to_owned();
                if trimmed.is_empty() {
                    return false;
                }
                (trimmed, *include_dotfiles)
            }
            _ => return false,
        };
        let context = SubmissionContext {
            composer_gen: self.view.controls.composer_gen(),
            origin_route: self.route.clone(),
            draft: SubmittedDraft::Scan {
                path: path.clone(),
                include_dotfiles,
            },
        };
        self.trigger_submission(
            ActionKind::ScanDirectory {
                path,
                include_dotfiles,
            },
            context,
        )
    }

    pub fn magnet_uri_edit_mut(&mut self) -> Option<&mut TextEdit> {
        match &mut self.view.controls.composer {
            AddComposer::Magnet { uri, .. } => Some(uri),
            _ => None,
        }
    }

    pub fn magnet_output_dir_edit_mut(&mut self) -> Option<&mut TextEdit> {
        match &mut self.view.controls.composer {
            AddComposer::Magnet { output_dir, .. } => Some(output_dir),
            _ => None,
        }
    }

    pub fn upload_data_dir_edit_mut(&mut self) -> Option<&mut TextEdit> {
        match &mut self.view.controls.composer {
            AddComposer::Upload { data_dir, .. } => Some(data_dir),
            _ => None,
        }
    }

    pub fn set_upload_drag_hover(&mut self, hover: bool) {
        self.view.controls.set_drag_hover(hover);
    }

    pub fn set_upload_file(&mut self, name: String, bytes: Vec<u8>) {
        self.view.controls.set_upload_file(name, bytes);
    }

    pub fn open_file_picker(&mut self) {
        if matches!(self.view.controls.composer, AddComposer::Upload { .. }) {
            let expected_gen = self.view.controls.bump_composer_gen();
            self.transport.pick_torrent_file(expected_gen);
        }
    }

    pub fn apply_picked_file(
        &mut self,
        expected_gen: u64,
        result: Result<(String, Vec<u8>), String>,
    ) -> bool {
        if self.view.controls.composer_gen() != expected_gen
            || !matches!(self.view.controls.composer, AddComposer::Upload { .. })
        {
            return false;
        }
        match result {
            Ok((name, bytes)) => {
                self.view
                    .controls
                    .set_upload_file_if_gen(expected_gen, name, bytes);
            }
            Err(message) => {
                self.view.toast = Some(ToastNotice::new(false, message));
            }
        }
        true
    }

    pub fn on_torrent_files_dropped(&mut self, files: &[FileHandle]) -> bool {
        self.view.controls.set_drag_hover(false);
        if !matches!(self.view.controls.composer, AddComposer::Upload { .. }) {
            return false;
        }
        let Some(handle) = files.first().cloned() else {
            return false;
        };
        let expected_gen = self.view.controls.bump_composer_gen();
        let name = handle.name().to_owned();
        #[cfg(target_arch = "wasm32")]
        {
            if let Some(sink) = self.transport.file_sink.clone() {
                js_sys::futures::spawn_local(async move {
                    let result = handle
                        .read()
                        .await
                        .map(|bytes| (name.clone(), bytes))
                        .map_err(|err| format!("failed to read {name}: {err}"));
                    sink(expected_gen, result);
                });
            }
            true
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            if handle.path().is_none() {
                let result = handle
                    .read_bytes()
                    .map(|bytes| (name.clone(), bytes))
                    .map_err(|err| format!("failed to read {name}: {err}"));
                return self.apply_picked_file(expected_gen, result);
            }
            if let Some(sink) = self.transport.file_sink.clone() {
                let _ = std::thread::Builder::new()
                    .name("btdefrag-read-torrent".to_owned())
                    .spawn(move || {
                        let result = handle
                            .read_bytes()
                            .map(|bytes| (name.clone(), bytes))
                            .map_err(|err| format!("failed to read {name}: {err}"));
                        sink(expected_gen, result);
                    });
            }
            true
        }
    }

    pub fn on_torrent_files_rejected(&mut self, files: &[FileHandle]) -> bool {
        self.view.controls.set_drag_hover(false);
        let name = files
            .first()
            .map(FileHandle::name)
            .unwrap_or("file")
            .to_owned();
        self.view.toast = Some(ToastNotice::new(
            false,
            format!("Unsupported file \"{name}\" — drop a .torrent file"),
        ));
        true
    }

    pub fn submit_magnet(&mut self) -> bool {
        let (uri, data_directory) = match &self.view.controls.composer {
            AddComposer::Magnet { uri, output_dir } => {
                let trimmed_uri = uri.text.trim().to_owned();
                if trimmed_uri.is_empty() {
                    return false;
                }
                let dir = trimmed_non_empty(&output_dir.text);
                (trimmed_uri, dir)
            }
            _ => return false,
        };
        let context = SubmissionContext {
            composer_gen: self.view.controls.composer_gen(),
            origin_route: self.route.clone(),
            draft: SubmittedDraft::Magnet {
                uri: uri.clone(),
                output_dir: data_directory.clone(),
            },
        };
        self.trigger_submission(
            ActionKind::AddMagnet {
                uri,
                data_directory,
            },
            context,
        )
    }

    pub fn submit_upload(&mut self) -> bool {
        let (filename, bytes, data_directory) = match &self.view.controls.composer {
            AddComposer::Upload {
                data_dir,
                file_name: Some(name),
                file_bytes: Some(bytes),
                ..
            } => (
                name.clone(),
                bytes.clone(),
                trimmed_non_empty(&data_dir.text),
            ),
            _ => return false,
        };
        let context = SubmissionContext {
            composer_gen: self.view.controls.composer_gen(),
            origin_route: self.route.clone(),
            draft: SubmittedDraft::Upload {
                filename: filename.clone(),
                data_dir: data_directory.clone(),
            },
        };
        self.trigger_submission(
            ActionKind::UploadTorrent {
                filename,
                bytes,
                data_directory,
            },
            context,
        )
    }

    pub fn start_torrent(&mut self, hash: InfoHashHex) -> bool {
        self.trigger_action(ActionKind::StartTorrent(hash))
    }

    pub fn stop_torrent(&mut self, hash: InfoHashHex) -> bool {
        self.trigger_action(ActionKind::StopTorrent(hash))
    }

    pub fn cancel_magnet(&mut self, hash: InfoHashHex) -> bool {
        self.trigger_action(ActionKind::CancelMagnet(hash))
    }

    pub fn pause_file(&mut self, id: FileId) -> bool {
        self.trigger_action(ActionKind::PauseFile(id))
    }

    pub fn resume_file(&mut self, id: FileId) -> bool {
        self.trigger_action(ActionKind::ResumeFile(id))
    }

    pub fn cancel_download(&mut self, id: DownloadId) -> bool {
        self.trigger_action(ActionKind::CancelDownload(id))
    }

    pub fn add_tracker_list_url(&mut self) -> bool {
        let candidate = self.view.controls.tracker_url_input.text.trim().to_owned();
        if candidate.is_empty() {
            return false;
        }
        let mut urls = self
            .view
            .tracker_settings
            .ready()
            .map(|s| s.urls.clone())
            .unwrap_or_default();
        if urls.iter().any(|existing| existing == &candidate) {
            self.view.toast = Some(ToastNotice::new(
                false,
                "Tracker list URL is already configured",
            ));
            return false;
        }
        urls.push(candidate.clone());
        let context = SubmissionContext {
            composer_gen: self.view.controls.composer_gen(),
            origin_route: self.route.clone(),
            draft: SubmittedDraft::TrackerListUrl(candidate),
        };
        self.trigger_submission(ActionKind::SaveTrackerListUrls(urls), context)
    }

    pub fn remove_tracker_list_url(&mut self, target: &str) -> bool {
        let Some(current) = self.view.tracker_settings.ready() else {
            return false;
        };
        let urls: Vec<String> = current
            .urls
            .iter()
            .filter(|url| url.as_str() != target)
            .cloned()
            .collect();
        self.trigger_action(ActionKind::SaveTrackerListUrls(urls))
    }

    pub fn refresh_tracker_lists(&mut self) -> bool {
        self.trigger_action(ActionKind::RefreshTrackerLists)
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
        self.view.cancel_scan = None;
        self.route = route;
        tx.scroll_to_instant("page-scroll", 0.0, 0.0);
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

    pub fn invalidate(&mut self, scope: crate::backend::Invalidation) -> bool {
        match scope {
            crate::backend::Invalidation::Page => self.request_refresh(false),
            crate::backend::Invalidation::Scan => self.refresh_scan(),
        }
        false
    }

    pub fn trigger_action(&mut self, action: ActionKind) -> bool {
        self.view.cancel_scan = None;
        let key = action.key();
        let Some(action_id) = self.view.actions.begin(key) else {
            return false;
        };
        self.transport.dispatch_action(action, action_id);
        true
    }

    fn trigger_submission(&mut self, action: ActionKind, context: SubmissionContext) -> bool {
        let key = action.key();
        let Some(action_id) = self.view.actions.begin_submission(key, context) else {
            return false;
        };
        self.transport.dispatch_action(action, action_id);
        true
    }

    pub fn apply_reply(&mut self, reply: BackendReply, tx: &mut Tx) -> bool {
        match reply {
            BackendReply::Scan { epoch, result } => {
                if !self.refresh.finish(epoch) {
                    return false;
                }
                // A mutation, terminal state or replaced lease needs the entire
                // page, including unfinished runs. Old daemons may lack this URL.
                if self.refresh.take_pending() {
                    self.request_refresh(false);
                    return false;
                }
                if let Ok(Some(scan)) = result
                    && scan.active
                    && self.replace_scan(scan)
                {
                    return true;
                }
                self.request_refresh(false);
                false
            }
            BackendReply::Dashboard {
                epoch,
                initial,
                result,
            } => {
                if !self.refresh.finish(epoch) || !matches!(self.route, Route::Dashboard) {
                    return false;
                }
                self.refresh.scan_response(result.is_ok());
                self.apply_dashboard_result(result, initial, tx);
                self.sync_download_poll(tx);
                if self.refresh.take_pending() {
                    self.request_refresh(false);
                }
                true
            }
            BackendReply::Library {
                epoch,
                initial,
                result,
            } => {
                if !self.refresh.finish(epoch) || self.route.library_query().is_none() {
                    return false;
                }
                if initial {
                    tx.instant();
                }
                self.refresh.scan_response(result.is_ok());
                match result {
                    Ok(page) => self.view.library = LoadState::Ready(page),
                    Err(err) if !initial && self.view.library.ready().is_some() => {
                        self.view.toast = Some(ToastNotice::new(false, err.to_string()))
                    }
                    Err(err) => self.view.library = LoadState::from_error(err),
                }
                self.sync_download_poll(tx);
                if self.refresh.take_pending() {
                    self.request_refresh(false);
                }
                true
            }
            BackendReply::File {
                epoch,
                initial,
                result,
            } => {
                if !self.refresh.finish(epoch) || !matches!(self.route, Route::FileDetail(_)) {
                    return false;
                }
                self.apply_file_result(result, initial, tx);
                self.sync_download_poll(tx);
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
            BackendReply::TrackerSettings {
                epoch,
                initial,
                result,
            } => {
                if !self.refresh.finish(epoch) || self.route != Route::Settings {
                    return false;
                }
                self.apply_tracker_settings_result(result, initial, tx);
                self.sync_download_poll(tx);
                if self.refresh.take_pending() {
                    self.request_refresh(false);
                }
                true
            }
            BackendReply::Action {
                key,
                action_id,
                result,
            } => {
                let submission = self.view.actions.finish(&key, action_id);
                match result {
                    Ok(outcome) => {
                        let ok = outcome.ok;
                        self.view.toast = Some(ToastNotice::from_outcome(outcome));
                        if ok {
                            if (key == ActionKey::new("add-magnet")
                                || key == ActionKey::new("scan-directory"))
                                && let Some(ref ctx) = submission
                                && ctx.draft.matches(&self.view.controls.composer)
                            {
                                self.view.controls.close_composer_if_gen(ctx.composer_gen);
                            }
                            self.request_refresh(false);
                        }
                    }
                    Err(err) => {
                        self.view.toast = Some(ToastNotice::new(false, err.to_string()));
                    }
                }
                true
            }
            BackendReply::TrackerSettingsUpdated {
                key,
                action_id,
                result,
            } => {
                let submission = self.view.actions.finish(&key, action_id);
                match result {
                    Ok((outcome, snapshot)) => {
                        let ok = outcome.ok;
                        self.view.toast = Some(ToastNotice::from_outcome(outcome));
                        // Apply authoritative server snapshot immediately and fence older in-flight GETs.
                        self.view.tracker_settings = LoadState::Ready(snapshot);
                        if self.route == Route::Settings {
                            self.refresh.reset_for_route();
                        }
                        if ok
                            && key == ActionKey::new("tracker-settings")
                            && let Some(ref ctx) = submission
                            && matches!(
                                &ctx.draft,
                                SubmittedDraft::TrackerListUrl(submitted)
                                    if self.view.controls.tracker_url_input.text.trim() == submitted
                            )
                        {
                            self.view.controls.tracker_url_input = TextEdit::default();
                        }
                    }
                    Err(err) => {
                        self.view.toast = Some(ToastNotice::new(false, err.to_string()));
                    }
                }
                true
            }
            BackendReply::TorrentUploaded {
                key,
                action_id,
                result,
                info_hash,
            }
            | BackendReply::MagnetAdded {
                key,
                action_id,
                result,
                info_hash,
            } => {
                let submission = self.view.actions.finish(&key, action_id);
                match result {
                    Ok(outcome) => {
                        let ok = outcome.ok;
                        self.view.toast = Some(ToastNotice::from_outcome(outcome));
                        if ok {
                            let same_submission = submission.as_ref().is_some_and(|ctx| {
                                ctx.composer_gen == self.view.controls.composer_gen()
                                    && ctx.draft.matches(&self.view.controls.composer)
                            });
                            let same_route = submission
                                .as_ref()
                                .is_some_and(|ctx| ctx.origin_route == self.route);
                            if let Some(ctx) = submission
                                && same_submission
                            {
                                self.view.controls.close_composer_if_gen(ctx.composer_gen);
                            }
                            if same_submission
                                && same_route
                                && let Some(hash) = info_hash
                            {
                                self.navigate(Route::TorrentDetail(hash), true, tx);
                            } else {
                                self.request_refresh(false);
                            }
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

    pub fn later_scans(&self) -> bool {
        self.refresh.shown_after.is_some()
    }

    pub fn show_scans(&mut self, after: Option<i64>) {
        // Fence a late page or timer without changing the library query.
        if after != self.refresh.scan_after {
            self.refresh.supersede();
            self.refresh.scan_after = after;
            self.request_refresh(false);
        }
    }

    fn scan_visible(&self) -> bool {
        match self.route {
            Route::Dashboard => self
                .view
                .dashboard
                .ready()
                .is_some_and(|d| d.has_active_scan()),
            Route::Files | Route::Browse(_) => self
                .view
                .library
                .ready()
                .is_some_and(|d| d.scan.as_ref().is_some_and(|s| s.active)),
            _ => false,
        }
    }

    fn refresh_scan(&mut self) {
        // Do not turn redundant timer ticks into queued full-page reads.
        if self.scan_visible()
            && !self.refresh.in_flight
            && let Some(sink) = self.transport.sink.clone()
            && let Some(epoch) = self.refresh.try_begin()
        {
            self.transport.backend.fetch_scan(epoch, sink);
        }
    }

    fn replace_scan(&mut self, scan: btdefrag_web_types::ScanStatusSummary) -> bool {
        let same = |p: &Option<btdefrag_web_types::ScanPipeline>| {
            let key = |s: &btdefrag_web_types::ScanPipeline| (s.run_id, s.lease);
            p.as_ref().map(key) == scan.pipeline.as_ref().map(key)
        };
        if matches!(self.route, Route::Dashboard)
            && let LoadState::Ready(data) = &mut self.view.dashboard
            && data
                .scan
                .as_ref()
                .is_some_and(|old| old.active && same(&old.pipeline))
        {
            Arc::make_mut(data).scan = Some(scan.into());
        } else if matches!(self.route, Route::Files | Route::Browse(_))
            && let LoadState::Ready(data) = &mut self.view.library
            && data
                .scan
                .as_ref()
                .is_some_and(|old| old.active && same(&old.pipeline))
        {
            Arc::make_mut(data).scan = Some(scan);
        } else {
            return false;
        }
        true
    }

    /// Full reads only for downloads and resolving magnets; scan timers
    /// update the live card without reloading the surrounding collection.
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
                let full = matches!(self.route, Route::Dashboard)
                    && self
                        .view
                        .dashboard
                        .ready()
                        .is_some_and(|d| d.has_active_downloads() || d.has_resolving_magnets());
                if !full && self.scan_visible() {
                    self.refresh_scan();
                } else {
                    self.request_refresh(false);
                }
                false
            }
            Some(_) => false,
        }
    }

    pub fn library(&self) -> &LoadState<Arc<btdefrag_web_types::LibraryPage>> {
        &self.view.library
    }
    pub fn library_edit(&self) -> &TextEdit {
        &self.view.controls.library_search
    }
    pub fn library_edit_mut(&mut self) -> &mut TextEdit {
        &mut self.view.controls.library_search
    }
    pub fn search_library(&mut self, tx: &mut Tx) {
        let mut q = self.route.library_query().unwrap_or_default();
        q.q = self.library_edit().text.clone();
        if q.q.starts_with('/') && q.q.ends_with('/') {
            q.folder = std::mem::take(&mut q.q);
            if q.folder == "/" {
                q.folder.clear();
            }
        } else if q.q.starts_with('/') || q.hash_prefix().is_some() {
            q.folder.clear();
        }
        q.after.clear();
        q.before.clear();
        self.navigate(Route::browse(q), true, tx);
    }

    pub fn open_torrent(&mut self, hash: InfoHashHex, tx: &mut Tx) -> bool {
        self.navigate(Route::TorrentDetail(hash), true, tx)
    }

    pub fn open_dashboard(&mut self, tx: &mut Tx) -> bool {
        self.navigate(Route::Dashboard, true, tx)
    }

    pub fn open_settings(&mut self, tx: &mut Tx) -> bool {
        self.navigate(Route::Settings, true, tx)
    }

    fn request_refresh(&mut self, initial: bool) {
        if matches!(self.route, Route::NotFound(_)) {
            return;
        }
        let Some(epoch) = self.refresh.try_begin() else {
            return;
        };
        self.transport
            .dispatch_route(&self.route, self.refresh.scan_after, epoch, initial);
    }

    fn mark_active_loading(&mut self) {
        match self.route {
            Route::Dashboard => self.view.dashboard = LoadState::Loading,
            Route::Files | Route::Browse(_) => {
                self.view.library = LoadState::Loading;
                let query = self.route.library_query().unwrap();
                let edit = self.library_edit_mut();
                *edit = TextEdit::default();
                edit.text = query.q;
            }
            Route::FileDetail(_) => self.view.file = LoadState::Loading,
            Route::TorrentDetail(_) => self.view.torrent = LoadState::Loading,
            Route::Settings => self.view.tracker_settings = LoadState::Loading,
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

    fn apply_file_result(
        &mut self,
        result: Result<Arc<crate::domain::FileViewData>, BackendError>,
        initial: bool,
        tx: &mut Tx,
    ) {
        if initial {
            tx.instant();
        }
        match result {
            Ok(data) => self.view.file = LoadState::Ready(data),
            Err(err) => {
                let keep_existing = matches!(self.view.file, LoadState::Ready(_))
                    && !matches!(
                        err,
                        BackendError::Unavailable(_)
                            | BackendError::NotFound(_)
                            | BackendError::InvalidInput(_)
                    );
                if keep_existing {
                    self.view.toast = Some(ToastNotice::new(false, err.to_string()));
                } else {
                    self.view.file = LoadState::from_error(err);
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

    fn apply_tracker_settings_result(
        &mut self,
        result: Result<Arc<TrackerListSettingsViewData>, BackendError>,
        initial: bool,
        tx: &mut Tx,
    ) {
        if initial {
            tx.instant();
        }
        match result {
            Ok(data) => self.view.tracker_settings = LoadState::Ready(data),
            Err(err) => {
                let keep_existing = matches!(self.view.tracker_settings, LoadState::Ready(_))
                    && !matches!(
                        err,
                        BackendError::Unavailable(_)
                            | BackendError::NotFound(_)
                            | BackendError::InvalidInput(_)
                    );
                if keep_existing {
                    self.view.toast = Some(ToastNotice::new(false, err.to_string()));
                } else {
                    self.view.tracker_settings = LoadState::from_error(err);
                }
            }
        }
    }

    fn active_has_downloads(&self) -> bool {
        match self.route {
            Route::FileDetail(_) => false,
            Route::Files | Route::Browse(_) => self
                .view
                .library
                .ready()
                .is_some_and(|p| p.scan.as_ref().is_some_and(|s| s.active)),
            Route::Dashboard => self.view.dashboard.ready().is_some_and(|d| {
                d.has_active_downloads() || d.has_active_scan() || d.has_resolving_magnets()
            }),
            Route::TorrentDetail(_) => self
                .view
                .torrent
                .ready()
                .is_some_and(|d| d.has_active_downloads() || d.is_resolving_magnet()),
            Route::Settings | Route::NotFound(_) => false,
        }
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

fn trimmed_non_empty(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}
