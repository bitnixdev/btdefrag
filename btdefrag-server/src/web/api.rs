use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Write;
use std::path::Path as FsPath;

use axum::Json;
use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use btdefrag_web_types::{
    ActionOutcome, AddMagnetOutcome, AddMagnetRequest, ContributingFileDetail, DashboardSnapshot,
    DashboardStats, DownloadFilesRequest, DownloadSummary, DownloadingFileDetail, FileTorrentRef,
    InactiveFileDetail, ManagedFileSummary, ScanDirectoryRequest, SwarmUpdate,
    TorrentDetailSnapshot, TorrentSummary, TrackerListSettingsOutcome, TrackerListSettingsSnapshot,
    TrackerListSourceStatus, UpdateTrackerListSettingsRequest, UploadTorrentOutcome,
};
use bytes::Bytes;
use http_body_util::StreamBody;
use hyper::body::Frame;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::db::own::{PendingMagnetState, TorrentState};
use crate::storage::scan::ScanStop;
use crate::swarm::catalog::CatalogError;
use crate::swarm::commands::{Command, CommandQueue, FileRef};
use crate::swarm::pending_magnets::{
    SubmitMagnetOutcome, sanitize_tracker_url, sanitized_trackers,
};
use crate::torrent::Metainfo;
use crate::web::AppState;

use super::events::StateEvent;
use super::scan::ScanTracker;
use super::uploads::Uploads;

pub(super) const DATA_CHANGED_EVENT: &str = "event: data_changed\ndata: {}\n\n";

/// Validated 20-byte BitTorrent wire info hash decoded from hex.
struct InfoHash([u8; 20]);

impl InfoHash {
    fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

impl TryFrom<&str> for InfoHash {
    type Error = ApiError;

    fn try_from(hex_str: &str) -> Result<Self, Self::Error> {
        let mut arr = [0u8; 20];
        if hex_str.len() != 40 || hex::decode_to_slice(hex_str, &mut arr).is_err() {
            return Err(ApiError::bad_request("invalid info_hash"));
        }
        Ok(Self(arr))
    }
}

pub(super) enum ApiError {
    Http(StatusCode, String),
    Selection(crate::db::own::SelectionChanged),
}

/// A stale download selection includes the indices that are no longer available.
#[derive(Serialize, JsonSchema)]
#[serde(untagged)]
pub(super) enum ErrorBody {
    Selection(btdefrag_web_types::DownloadConflict),
    Action(ActionOutcome),
}

impl ApiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self::Http(StatusCode::BAD_REQUEST, message.into())
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self::Http(StatusCode::NOT_FOUND, message.into())
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self::Http(StatusCode::CONFLICT, message.into())
    }

    fn unavailable(message: impl Into<String>) -> Self {
        Self::Http(StatusCode::SERVICE_UNAVAILABLE, message.into())
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::Http(StatusCode::INTERNAL_SERVER_ERROR, message.into())
    }

    fn db(err: anyhow::Error) -> Self {
        log::error!("web api database error: {err:#}");
        Self::internal(format!("database error: {err:#}"))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, body) = match self {
            Self::Http(status, message) => (
                status,
                ErrorBody::Action(ActionOutcome { ok: false, message }),
            ),
            Self::Selection(err) => (
                StatusCode::CONFLICT,
                ErrorBody::Selection(btdefrag_web_types::DownloadConflict {
                    ok: false,
                    message: err.to_string(),
                    unavailable_indices: err.into_indices(),
                }),
            ),
        };
        (status, Json(body)).into_response()
    }
}

fn catalog_api_error(err: anyhow::Error) -> ApiError {
    if err.is::<crate::db::own::discovery::CancellationBlocked>() {
        return ApiError::conflict(err.to_string());
    }
    match err.downcast_ref::<CatalogError>() {
        Some(CatalogError::NotFound(message)) => ApiError::not_found(message.clone()),
        Some(CatalogError::Conflict(message)) => ApiError::conflict(message.clone()),
        None => ApiError::internal(format!("{err:#}")),
    }
}

fn catalog_upload_error(err: anyhow::Error) -> (StatusCode, Json<UploadTorrentOutcome>) {
    let status = match err.downcast_ref::<CatalogError>() {
        Some(CatalogError::NotFound(_)) => StatusCode::NOT_FOUND,
        Some(CatalogError::Conflict(_)) => StatusCode::CONFLICT,
        None => StatusCode::INTERNAL_SERVER_ERROR,
    };
    upload_error(status, format!("{err:#}"))
}

fn ok_outcome(message: impl Into<String>) -> Json<ActionOutcome> {
    Json(ActionOutcome {
        ok: true,
        message: message.into(),
    })
}

fn magnet_error(
    status: StatusCode,
    message: impl Into<String>,
) -> (StatusCode, Json<AddMagnetOutcome>) {
    (
        status,
        Json(AddMagnetOutcome {
            ok: false,
            message: message.into(),
            info_hash: None,
            name: None,
            state: None,
            download_ids: Vec::new(),
        }),
    )
}

fn upload_error(
    status: StatusCode,
    message: impl Into<String>,
) -> (StatusCode, Json<UploadTorrentOutcome>) {
    (
        status,
        Json(UploadTorrentOutcome {
            ok: false,
            message: message.into(),
            info_hash: None,
            name: None,
            state: None,
            pieces_have: None,
            pieces_total: None,
        }),
    )
}

// Named captures let Axum and the API description use the same parameter types.
#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct FileDigest {
    /// Content SHA-256 in hexadecimal. File mutations use the numeric file ID instead.
    #[schemars(regex(pattern = "^[0-9a-fA-F]{64}$"))]
    id: String,
}

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct RecordId {
    id: i64,
}

const WIRE_HASH: &str = "^[0-9a-fA-F]{40}$";

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct TorrentPath {
    /// Wire info hash in hexadecimal.
    #[schemars(regex(pattern = WIRE_HASH))]
    hash: String,
}

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct MembershipPath {
    /// Wire info hash in hexadecimal.
    #[schemars(regex(pattern = WIRE_HASH))]
    hash: String,
    /// Managed file ID.
    id: i64,
}

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct EntryPath {
    /// Wire info hash in hexadecimal.
    #[schemars(regex(pattern = WIRE_HASH))]
    hash: String,
    /// Original zero-based file index in this torrent.
    #[schemars(range(min = 0))]
    index: i32,
}

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct UploadQuery {
    /// Server directory for this torrent. Omit or leave blank for the configured default.
    data_directory: Option<String>,
    /// Return 202 when queued. Follow matching in GET /api/activity.
    #[serde(default)]
    background: bool,
}

async fn data_directory(
    state: &AppState,
    requested: Option<&str>,
) -> anyhow::Result<Option<String>> {
    if let Some(path) = requested.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(Some(path.to_owned()));
    }
    Ok(state
        .db
        .get_setting("default_download_dir")
        .await?
        .filter(|p| !p.trim().is_empty()))
}

fn require_command_tx(state: &AppState) -> Result<CommandQueue, ApiError> {
    state
        .command_tx
        .clone()
        .ok_or_else(|| ApiError::unavailable("seeding loop unavailable"))
}

fn file_piece_bounds(
    file_sizes: &[(i32, i64)],
    target_index: i32,
    piece_length: i64,
    meta_version: TorrentVersion,
) -> Option<(u32, u32)> {
    if piece_length <= 0 {
        return None;
    }
    let alignment = meta_version.implicit_alignment(piece_length);
    let mut offset = 0i64;
    for &(idx, size) in file_sizes {
        if size > 0
            && let Some(align) = alignment
        {
            offset = align.aligned_end(offset);
        }
        if idx == target_index {
            if size <= 0 {
                return None;
            }
            let first = u32::try_from(offset / piece_length).ok()?;
            let last = u32::try_from((offset + size - 1) / piece_length).ok()?;
            return Some((first, last));
        }
        offset = offset.saturating_add(size);
    }
    None
}

// --- Read handlers ---

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct ScanQuery {
    /// Use the previous page's next value for the next set of checkpoints.
    after: Option<i64>,
}

pub(super) async fn scan_status(
    State(state): State<AppState>,
    Extension(tracker): Extension<ScanTracker>,
) -> Result<Json<Option<btdefrag_web_types::ScanStatusSummary>>, ApiError> {
    tracker
        .report(&state.db)
        .await
        .map(Json)
        .map_err(ApiError::db)
}

pub(super) async fn scans(
    Query(query): Query<ScanQuery>,
    State(state): State<AppState>,
) -> Result<Json<btdefrag_web_types::ScanRunPage>, ApiError> {
    state
        .db
        .unfinished_scans(query.after, None)
        .await
        .map(Json)
        .map_err(ApiError::db)
}

fn active_id(status: &Option<btdefrag_web_types::ScanStatusSummary>) -> Option<i64> {
    status
        .as_ref()
        .filter(|s| s.active)?
        .pipeline
        .as_ref()?
        .run_id
}

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct ScanWindow {
    /// Cursor from unfinished_scans.next, independent of the library selection.
    scan_after: Option<i64>,
}

pub(super) async fn library(
    Query(query): Query<btdefrag_web_types::LibraryQuery>,
    Query(window): Query<ScanWindow>,
    State(state): State<AppState>,
    Extension(scan_tracker): Extension<ScanTracker>,
) -> Result<Json<btdefrag_web_types::LibraryPage>, ApiError> {
    if (!query.folder.is_empty()
        && (!query.folder.starts_with('/') || !query.folder.ends_with('/')))
        || (!query.before.is_empty() && !query.after.is_empty())
    {
        return Err(ApiError::bad_request(
            "Expected an absolute folder ending in / and at most one cursor",
        ));
    }
    let mut page = state.db.library_page(&query).await.map_err(ApiError::db)?;
    page.scan = scan_tracker.report(&state.db).await.map_err(ApiError::db)?;
    page.unfinished_scans = state
        .db
        .unfinished_scans(window.scan_after, active_id(&page.scan))
        .await
        .map_err(ApiError::db)?;
    Ok(Json(page))
}

async fn memberships(
    db: &crate::db::own::OwnDb,
    id: i64,
    file_sizes_cache: &mut HashMap<Vec<u8>, Vec<(i32, i64)>>,
) -> Result<Vec<FileTorrentRef>, ApiError> {
    let torrent_info = db.get_file_torrent_info(id).await.map_err(ApiError::db)?;
    let mut refs = Vec::with_capacity(torrent_info.len());
    for ti in torrent_info {
        let sizes = match file_sizes_cache.entry(ti.info_hash.clone()) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let rows = db
                    .get_torrent_file_sizes(&ti.info_hash)
                    .await
                    .map_err(ApiError::db)?;
                e.insert(rows)
            }
        };
        let (have_pieces, total_pieces) =
            match file_piece_bounds(sizes, ti.file_index, ti.piece_length, ti.meta_version) {
                Some((first, last)) => {
                    let (h, t) = db
                        .count_have_pieces_range(&ti.info_hash, first, last)
                        .await
                        .map_err(ApiError::db)?;
                    (u64::from(h), u64::from(t))
                }
                None => (0, 0),
            };
        refs.push(FileTorrentRef {
            peer_count: ti.peer_count,
            uploaded: ti.uploaded,
            info_hash: hex::encode(&ti.info_hash),
            name: ti.torrent_name,
            state: ti.state.as_str().to_string(),
            meta_version: ti.meta_version.as_str().to_string(),
            file_index: ti.file_index,
            path_in_torrent: ti.path_in_torrent,
            torrent_file_size: ti.torrent_file_size,
            have_pieces,
            total_pieces,
        });
    }

    Ok(refs)
}

async fn location_state(path: &str) -> btdefrag_web_types::LocationState {
    use btdefrag_web_types::LocationState;
    match tokio::fs::metadata(path).await {
        Ok(meta) if meta.is_file() => LocationState::Present(meta.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => LocationState::Missing,
        _ => LocationState::Unavailable,
    }
}

pub(super) async fn browse(
    Query(query): Query<btdefrag_web_types::BrowseQuery>,
    Query(window): Query<ScanWindow>,
    Extension(scans): Extension<ScanTracker>,
    State(state): State<AppState>,
) -> Result<Json<btdefrag_web_types::BrowsePage>, ApiError> {
    crate::db::own::OwnDb::validate_browse(&query)
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    let mut page = state.db.browse(&query).await.map_err(ApiError::db)?;
    // Keep the torrent heading and inspector in sync even when Details is closed.
    if let (Some(active), Some(pieces)) = (&page.active, &mut page.pieces)
        && state.downloads.is_some()
        && pieces.have < pieces.total
    {
        let hash = InfoHash::try_from(active.info_hash.as_str())?;
        let (published, staged, _) = crate::swarm::downloads::Downloads::with_staged(
            &state.db,
            state.downloads.as_ref(),
            hash.as_slice(),
            pieces.have as u32,
            pieces.total as u32,
        )
        .await
        .map_err(ApiError::db)?;
        pieces.have = u64::from(published);
        pieces.staged = u64::from(staged);
    }
    if query.info && query.view == btdefrag_web_types::BrowseView::Torrents {
        browse_details(&state, &query.torrent, &mut page).await?;
    }
    if let Some(downloads) = &state.downloads
        && page.members.rows.iter().any(|m| m.download.is_some())
    {
        let live = downloads.lock().await;
        for transfer in page
            .members
            .rows
            .iter_mut()
            .filter_map(|m| m.download.as_mut())
        {
            transfer.peers_connected = live.connected_peers(transfer.id);
        }
    }
    page.scan = scans.report(&state.db).await.map_err(ApiError::db)?;
    page.unfinished_scans = state
        .db
        .unfinished_scans(window.scan_after, active_id(&page.scan))
        .await
        .map_err(ApiError::db)?;
    if let Some(inspector) = &mut page.inspector {
        futures::future::join_all(inspector.paths.rows.iter_mut().map(|path| async {
            path.state = location_state(&path.path).await;
        }))
        .await;
    }
    Ok(Json(page))
}

// Details share the active torrent and bounded file window. A resolving magnet
// can be inspected before it has a durable torrent or any file entries.
async fn browse_details(
    state: &AppState,
    requested: &str,
    page: &mut btdefrag_web_types::BrowsePage,
) -> Result<(), ApiError> {
    use btdefrag_web_types::{BrowseDetails, BrowsePieces, BrowseTorrent};
    // Keep the full public list in Settings. It can be large and can overlap
    // supplied trackers, and only public swarms may contact it after resolution.
    let configured_public_trackers = state
        .extra_trackers
        .as_ref()
        .map(|registry| registry.snapshot().trackers.len());
    if !requested.is_empty()
        && page
            .active
            .as_ref()
            .is_none_or(|t| t.state == TorrentState::Discovered.as_str())
        && let Some(pending) = pending_detail(state, &InfoHash::try_from(requested)?).await?
    {
        page.active = Some(BrowseTorrent {
            info_hash: pending.info_hash,
            name: pending.name,
            state: pending.state,
            meta_version: pending.meta_version,
            files: 0,
            size: 0,
            uploaded: 0,
            peer_count: pending.peer_count,
        });
        page.pieces = Some(BrowsePieces {
            have: pending.have_pieces,
            staged: 0,
            total: pending.total_pieces,
        });
        page.members = Default::default();
        page.availability = None;
        page.details = Some(BrowseDetails {
            swarm: None,
            history: None,
            piece_length: 0,
            staged_pieces: 0,
            trackers: pending.trackers,
            configured_public_trackers,
            status_detail: pending.status_detail,
        });
        return Ok(());
    }
    let (Some(active), Some(pieces)) = (&mut page.active, page.pieces) else {
        return Ok(());
    };
    let hash = InfoHash::try_from(active.info_hash.as_str())?;
    let Some((piece_length, tiers, history)) = state
        .db
        .browse_metadata(hash.as_slice())
        .await
        .map_err(ApiError::db)?
    else {
        return Ok(());
    };
    active.uploaded = history.uploaded;
    let swarm = live_swarm(state, hash.as_slice()).await;
    if let Some(snapshot) = &swarm {
        active.peer_count = snapshot.peers.len() as i64;
    }
    page.details = Some(BrowseDetails {
        swarm,
        history: Some(history),
        piece_length,
        staged_pieces: pieces.staged,
        trackers: visible_trackers(tiers),
        configured_public_trackers,
        status_detail: None,
    });
    Ok(())
}

pub(super) async fn file_detail(
    State(state): State<AppState>,
    Path(FileDigest { id: raw }): Path<FileDigest>,
) -> Result<Json<btdefrag_web_types::FileDetailSnapshot>, ApiError> {
    use btdefrag_web_types::{FileDetailSnapshot, LocationSnapshot};
    let mut digest = [0u8; 32];
    hex::decode_to_slice(&raw, &mut digest)
        .map_err(|_| ApiError::bad_request("invalid SHA-256"))?;
    let db = &state.db;
    let file = db
        .find_by_sha256(&digest)
        .await
        .map_err(ApiError::db)?
        .ok_or_else(|| ApiError::not_found("File not found"))?;
    let paths = db
        .file_location_paths_for_id(file.id)
        .await
        .map_err(ApiError::db)?;
    let mut locations = Vec::with_capacity(paths.len());
    for path in &paths {
        let state = location_state(path).await;
        locations.push(LocationSnapshot {
            path: path.clone(),
            state,
        });
    }
    Ok(Json(FileDetailSnapshot {
        locations,
        file: ManagedFileSummary {
            id: file.id,
            sha256: hex::encode(digest),
            size: file.size,
            paused: db
                .is_managed_file_paused(file.id)
                .await
                .map_err(ApiError::db)?,
            paths,
            torrents: memberships(db, file.id, &mut HashMap::new()).await?,
        },
    }))
}

#[derive(Deserialize, Default, JsonSchema)]
#[schemars(inline)]
pub(super) struct DashboardQuery {
    /// Cursor from unfinished_scans.next.
    scan_after: Option<i64>,
    /// Omit the matched file list when there are more than 64 matches.
    #[serde(default)]
    compact: bool,
}

struct Activity {
    snapshot: btdefrag_web_types::ActivitySnapshot,
    pending_hashes: std::collections::HashSet<Vec<u8>>,
    resolving_magnets: u64,
    active_downloads: u64,
}

pub(super) async fn activity(
    Query(query): Query<ScanWindow>,
    State(state): State<AppState>,
    Extension(scans): Extension<ScanTracker>,
    Extension(uploads): Extension<Uploads>,
) -> Result<Json<btdefrag_web_types::ActivitySnapshot>, ApiError> {
    let mut data = read_activity(&state, &scans, query.scan_after)
        .await?
        .snapshot;
    data.default_download_dir = data_directory(&state, None).await.map_err(ApiError::db)?;
    data.uploads = uploads.snapshot();
    Ok(Json(data))
}

async fn read_activity(
    state: &AppState,
    scan_tracker: &ScanTracker,
    scan_after: Option<i64>,
) -> Result<Activity, ApiError> {
    let db = &state.db;
    let pending_rows = db.list_pending_magnets().await.map_err(ApiError::db)?;
    let live_magnets = state
        .pending_magnets
        .as_ref()
        .map(|pm| pm.live_all())
        .unwrap_or_default();

    let mut torrents = Vec::with_capacity(pending_rows.len());
    let mut resolving_magnets = 0u64;
    let mut shown_pending_wire_hashes: std::collections::HashSet<Vec<u8>> =
        std::collections::HashSet::new();
    for pending in pending_rows {
        // Hide the pending row only once a matching torrent (by primary v1 hash OR
        // truncated v2 wire hash for btmh-only hybrids) has finished registering durably.
        let completed = db
            .registration_complete(&pending.info_hash)
            .await
            .map_err(ApiError::db)?;
        if completed {
            continue;
        }
        shown_pending_wire_hashes.insert(pending.info_hash.clone());
        if pending.state == PendingMagnetState::Resolving {
            resolving_magnets += 1;
        }
        let live = pending
            .info_hash
            .as_slice()
            .try_into()
            .ok()
            .and_then(|hash: [u8; 20]| live_magnets.get(&hash));
        let awaiting = live.is_some_and(|p| p.awaiting_registration());
        let (have_pieces, total_pieces, peer_count, status_detail) = match (pending.state, live) {
            (PendingMagnetState::Resolving, Some(progress)) => (
                u64::from(progress.pieces_received),
                u64::from(progress.pieces_total.unwrap_or(0)),
                i64::from(progress.peers_connected),
                Some(progress.status_detail()),
            ),
            (PendingMagnetState::Resolving, None) => {
                (0, 0, 0, Some("Searching DHT & trackers\u{2026}".to_owned()))
            }
            (PendingMagnetState::Failed, _) => (
                0,
                0,
                0,
                pending
                    .last_error
                    .or_else(|| Some("Metadata resolution failed".to_owned())),
            ),
        };
        torrents.push(TorrentSummary {
            info_hash: hex::encode(&pending.info_hash),
            name: pending.display_name,
            state: if awaiting && matches!(pending.state, PendingMagnetState::Resolving) {
                "awaiting_registration"
            } else {
                pending.state.ui_state()
            }
            .to_owned(),
            meta_version: String::new(),
            have_pieces,
            staged_pieces: 0,
            total_pieces,
            uploaded: 0,
            peer_count,
            contributing_files: 0,
            downloading_files: 0,
            download_progress: None,
            status_detail,
        });
    }

    let (downloads, active_downloads) =
        match state.downloads.as_ref() {
            Some(dl) => {
                let list =
                    dl.lock().await.list_downloads().await.map_err(|e| {
                        ApiError::internal(format!("failed to list downloads: {e:#}"))
                    })?;
                let active = list
                    .iter()
                    .filter(|d| d.is_pending() || d.is_downloading())
                    .count() as u64;
                (
                    list.into_iter().map(DownloadSummary::from).collect(),
                    active,
                )
            }
            None => (Vec::new(), 0),
        };

    let scan = scan_tracker.report(db).await.map_err(ApiError::db)?;
    let unfinished_scans = db
        .unfinished_scans(scan_after, active_id(&scan))
        .await
        .map_err(ApiError::db)?;
    Ok(Activity {
        snapshot: btdefrag_web_types::ActivitySnapshot {
            default_download_dir: None,
            uploads: Vec::new(),
            pending: torrents,
            downloads,
            scan,
            unfinished_scans,
        },
        pending_hashes: shown_pending_wire_hashes,
        resolving_magnets,
        active_downloads,
    })
}

pub(super) async fn dashboard(
    Query(query): Query<DashboardQuery>,

    State(state): State<AppState>,
    Extension(scan_tracker): Extension<ScanTracker>,
) -> Result<Json<DashboardSnapshot>, ApiError> {
    let db = &state.db;

    let managed_file_count = db.count_managed_files().await.map_err(ApiError::db)?;
    let matched_file_count = db
        .count_matched_managed_files()
        .await
        .map_err(ApiError::db)?;
    let paused_files = db
        .count_paused_managed_files()
        .await
        .map_err(ApiError::db)?;
    let tracked_torrent_count = db.count_tracked_torrents().await.map_err(ApiError::db)?;
    let seeding_torrent_count = db.get_seeding_torrents().await.map_err(ApiError::db)?.len() as u64;

    let all_torrents = db.get_all_torrents().await.map_err(ApiError::db)?;
    let Activity {
        snapshot:
            btdefrag_web_types::ActivitySnapshot {
                pending: mut torrents,
                downloads,
                scan,
                unfinished_scans,
                ..
            },
        pending_hashes: shown_pending_wire_hashes,
        resolving_magnets,
        active_downloads,
    } = read_activity(&state, &scan_tracker, query.scan_after).await?;
    for torrent in all_torrents {
        // Avoid emitting a duplicate row while a pending magnet is mid-registration
        // before the manifest commits, matching either primary hash or truncated v2 hash.
        if torrent.state == TorrentState::Discovered
            && (shown_pending_wire_hashes.contains(&torrent.info_hash)
                || torrent
                    .info_hash_v2
                    .as_deref()
                    .and_then(|v2| v2.get(..20))
                    .is_some_and(|w| shown_pending_wire_hashes.contains(w)))
        {
            continue;
        }
        let (have, staged, total) = crate::swarm::downloads::Downloads::piece_counts(
            db,
            state.downloads.as_ref(),
            &torrent.info_hash,
        )
        .await
        .map_err(ApiError::db)?;
        let contributing_files = db
            .count_torrent_contributing_files(&torrent.info_hash)
            .await
            .map_err(ApiError::db)?;
        let (downloading_files, bytes_verified, total_bytes) = db
            .torrent_download_progress(&torrent.info_hash)
            .await
            .map_err(ApiError::db)?;

        torrents.push(TorrentSummary {
            info_hash: hex::encode(&torrent.info_hash),
            name: torrent.name,
            state: torrent.state.as_str().to_string(),
            meta_version: torrent.meta_version.as_str().to_string(),
            have_pieces: u64::from(have),
            staged_pieces: u64::from(staged),
            total_pieces: u64::from(total),
            uploaded: torrent.uploaded,
            peer_count: i64::from(torrent.peer_count),
            contributing_files,
            downloading_files: downloading_files as u64,
            download_progress: (total_bytes > 0).then_some(btdefrag_web_types::DownloadProgress {
                bytes_verified,
                total_bytes,
            }),
            status_detail: None,
        });
    }

    // Only return files that have at least one matching torrent (v1, v2, hybrid, or merkle).
    // The torrent tab is not a second, unbounded file browser.
    let matched_files = if query.compact && matched_file_count > 64 {
        Vec::new()
    } else {
        db.list_matched_managed_files()
            .await
            .map_err(ApiError::db)?
    };
    let mut files = Vec::with_capacity(matched_files.len());
    let mut file_sizes_cache: HashMap<Vec<u8>, Vec<(i32, i64)>> = HashMap::new();
    for (file, paused, locations) in matched_files {
        let refs = memberships(db, file.id, &mut file_sizes_cache).await?;
        files.push(ManagedFileSummary {
            sha256: hex::encode(file.content_sha256),
            id: file.id,
            size: file.size,
            paused,
            paths: locations.into_iter().map(|l| l.path).collect(),
            torrents: refs,
        });
    }

    Ok(Json(DashboardSnapshot {
        unfinished_scans,
        stats: DashboardStats {
            managed_files: managed_file_count,
            matched_files: matched_file_count,
            tracked_torrents: tracked_torrent_count,
            seeding_torrents: seeding_torrent_count,
            active_downloads,
            paused_files,
            resolving_magnets,
        },
        torrents,
        files,
        downloads,
        scan,
    }))
}

async fn pending_detail(
    state: &AppState,
    info_hash: &InfoHash,
) -> Result<Option<TorrentDetailSnapshot>, ApiError> {
    if let Some(pending) = state
        .db
        .get_pending_magnet(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?
    {
        let live = state
            .pending_magnets
            .as_ref()
            .and_then(|pm| pm.live_progress(info_hash.as_bytes()));
        let awaiting = live.as_ref().is_some_and(|p| p.awaiting_registration());
        let (have_pieces, total_pieces, peer_count, status_detail) = match (pending.state, live) {
            (PendingMagnetState::Resolving, Some(progress)) => (
                u64::from(progress.pieces_received),
                u64::from(progress.pieces_total.unwrap_or(0)),
                i64::from(progress.peers_connected),
                Some(progress.status_detail()),
            ),
            (PendingMagnetState::Resolving, None) => {
                (0, 0, 0, Some("Searching DHT & trackers\u{2026}".to_owned()))
            }
            (PendingMagnetState::Failed, _) => (
                0,
                0,
                0,
                pending
                    .last_error
                    .or_else(|| Some("Metadata resolution failed".to_owned())),
            ),
        };
        return Ok(Some(TorrentDetailSnapshot {
            swarm: None,
            info_hash: hex::encode(&pending.info_hash),
            name: pending.display_name,
            state: if awaiting && matches!(pending.state, PendingMagnetState::Resolving) {
                "awaiting_registration"
            } else {
                pending.state.ui_state()
            }
            .to_owned(),
            meta_version: String::new(),
            have_pieces,
            staged_pieces: 0,
            total_pieces,
            uploaded: 0,
            downloaded: 0,
            last_seeder_seen_at: None,
            last_download_at: None,
            last_upload_at: None,
            peer_count,
            piece_length: 0,
            total_size: 0,
            trackers: sanitized_trackers(&pending.uri),
            tracked_files: Vec::new(),
            downloading_files: Vec::new(),
            inactive_files: Vec::new(),
            status_detail,
        }));
    }
    Ok(None)
}

fn visible_trackers(tiers: Vec<Vec<String>>) -> Vec<String> {
    let mut trackers = Vec::new();
    for raw in tiers.into_iter().flatten() {
        if let Some(cleaned) = sanitize_tracker_url(&raw)
            && !trackers.contains(&cleaned)
        {
            trackers.push(cleaned);
        }
    }
    trackers
}

async fn live_swarm(state: &AppState, hash: &[u8]) -> Option<btdefrag_web_types::SwarmSnapshot> {
    let snapshot = state
        .downloads
        .as_ref()?
        .lock()
        .await
        .live_swarm(hash.try_into().ok()?);
    snapshot.await
}

pub(super) async fn torrent_swarm(
    State(state): State<AppState>,
    Path(TorrentPath { hash }): Path<TorrentPath>,
) -> Result<Json<Option<SwarmUpdate>>, ApiError> {
    let hash = InfoHash::try_from(hash.as_str())?;
    let Some(swarm) = live_swarm(&state, hash.as_slice()).await else {
        return Ok(Json(None));
    };
    let history = state
        .db
        .torrent_history(hash.as_slice())
        .await
        .map_err(ApiError::db)?;
    Ok(Json(Some(SwarmUpdate { swarm, history })))
}

pub(super) async fn torrent_detail(
    State(state): State<AppState>,
    Path(TorrentPath { hash }): Path<TorrentPath>,
) -> Result<Json<TorrentDetailSnapshot>, ApiError> {
    let info_hash = InfoHash::try_from(hash.as_str())?;
    let db = &state.db;

    let torrent = match db
        .get_torrent_info_by_wire_hash(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?
    {
        Some(torrent)
            if matches!(
                torrent.state,
                TorrentState::Registered
                    | TorrentState::Verifying
                    | TorrentState::Seeding
                    | TorrentState::Stopped
            ) =>
        {
            torrent
        }
        maybe_partial => {
            if let Some(pending) = pending_detail(&state, &info_hash).await? {
                return Ok(Json(pending));
            }
            maybe_partial.ok_or_else(|| ApiError::not_found("torrent not found"))?
        }
    };

    let canonical_hash = torrent.info_hash.as_slice();
    let (have, staged, total) = crate::swarm::downloads::Downloads::piece_counts(
        db,
        state.downloads.as_ref(),
        canonical_hash,
    )
    .await
    .map_err(ApiError::db)?;
    let contributing = db
        .get_torrent_contributing_files(canonical_hash)
        .await
        .map_err(ApiError::db)?;
    let file_sizes = db
        .get_torrent_file_sizes(canonical_hash)
        .await
        .map_err(ApiError::db)?;

    let piece_length = torrent.piece_length;
    let mut tracked_files = Vec::with_capacity(contributing.len());
    for cf in contributing {
        let (file_have, file_total) = match file_piece_bounds(
            &file_sizes,
            cf.file_index,
            piece_length,
            torrent.meta_version,
        ) {
            Some((first_piece, last_piece)) => db
                .count_have_pieces_range(canonical_hash, first_piece, last_piece)
                .await
                .map_err(ApiError::db)?,
            None => (0, 0),
        };

        tracked_files.push(ContributingFileDetail {
            sha256: hex::encode(cf.content_sha256),
            file_id: cf.file_id,
            file_index: cf.file_index,
            path_in_torrent: cf.path_in_torrent,
            size: cf.torrent_file_size,
            have_pieces: u64::from(file_have),
            total_pieces: u64::from(file_total),
            paused: cf.paused,
            disk_paths: cf.disk_paths,
        });
    }

    let downloading_rows = db
        .get_torrent_downloading_files(canonical_hash)
        .await
        .map_err(ApiError::db)?;
    let live = match &state.downloads {
        Some(downloads) if !downloading_rows.is_empty() => Some(downloads.lock().await),
        _ => None,
    };
    let downloading_files = downloading_rows
        .into_iter()
        .map(|f| DownloadingFileDetail {
            download_id: f.download_id,
            file_index: f.file_index,
            path_in_torrent: f.path_in_torrent,
            size: f.size,
            state: f.state.as_str().to_string(),
            bytes_downloaded: f.bytes_downloaded,
            bytes_verified: f.bytes_verified,
            total_size: f.total_size,
            peers_connected: live
                .as_ref()
                .map_or(0, |d| d.connected_peers(f.download_id)),
        })
        .collect();

    drop(live);
    let inactive_rows = db
        .get_torrent_inactive_files(canonical_hash)
        .await
        .map_err(ApiError::db)?;
    let inactive_files = inactive_rows
        .into_iter()
        .map(|f| InactiveFileDetail {
            file_index: f.file_index,
            path_in_torrent: f.path_in_torrent,
            size: f.size,
        })
        .collect();

    let trackers = visible_trackers(torrent.tracker_url_tiers);
    let swarm = live_swarm(&state, canonical_hash).await;

    Ok(Json(TorrentDetailSnapshot {
        info_hash: hex::encode(&torrent.info_hash),
        name: torrent.name,
        state: torrent.state.as_str().to_string(),
        meta_version: torrent.meta_version.as_str().to_string(),
        have_pieces: u64::from(have),
        staged_pieces: u64::from(staged),
        total_pieces: u64::from(total),
        uploaded: torrent.uploaded,
        downloaded: torrent.downloaded,
        last_seeder_seen_at: torrent.last_seeder_seen_at,
        last_download_at: torrent.last_download_at,
        last_upload_at: torrent.last_upload_at,
        peer_count: swarm
            .as_ref()
            .map_or(i64::from(torrent.peer_count), |s| s.peers.len() as i64),
        swarm,
        piece_length,
        total_size: torrent.total_size,
        trackers,
        tracked_files,
        downloading_files,
        inactive_files,
        status_detail: None,
    }))
}

// --- SSE invalidation stream ---

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct EventOptions {
    /// Emit scan_progress for scan-only changes. Otherwise all events are data_changed.
    #[serde(default)]
    scan_progress: bool,
}

pub(super) async fn events(
    State(state): State<AppState>,
    Query(options): Query<EventOptions>,
) -> Response {
    let mut rx = state.events.subscribe();

    let stream = async_stream::stream! {
        loop {
            match rx.recv().await {
                Ok(StateEvent::ScanProgress) if options.scan_progress=>{
                    yield Ok::<_,Infallible>(Frame::data(Bytes::from_static(b"event: scan_progress\ndata: {}\n\n")));
                }
                // Legacy clients and lagged subscribers need a full refresh.
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {
                    yield Ok::<_, Infallible>(Frame::data(Bytes::from_static(
                        DATA_CHANGED_EVENT.as_bytes(),
                    )));
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::new(StreamBody::new(stream)))
        .expect("static SSE response headers are valid")
}

// --- Mutation handlers ---

async fn file_paths(state: &AppState, file_id: i64) -> Result<Vec<String>, ApiError> {
    let managed_files = state.db.list_managed_files().await.map_err(ApiError::db)?;
    let (_, locations) = managed_files
        .into_iter()
        .find(|(f, _)| f.id == file_id)
        .ok_or_else(|| ApiError::not_found(format!("file {file_id} not found")))?;

    let paths: Vec<String> = locations.into_iter().map(|l| l.path).collect();
    if paths.is_empty() {
        return Err(ApiError::bad_request(format!(
            "no paths found for file {file_id}"
        )));
    }
    Ok(paths)
}

pub(super) async fn detach_paths(
    State(state): State<AppState>,
    Path(RecordId { id }): Path<RecordId>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;
    let paths = file_paths(&state, id).await?;

    let (reply_tx, reply_rx) = oneshot::channel();
    command_tx
        .send(Command::DetachPaths {
            info_hash: None,
            paths,
            reply: reply_tx,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;

    match reply_rx.await {
        Ok(Ok(r)) => {
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(ok_outcome(format!(
                "detached {} file(s) from torrents",
                r.files_detached
            )))
        }
        Ok(Err(e)) => Err(catalog_api_error(e)),
        Err(_) => Err(ApiError::unavailable("seeding loop dropped reply")),
    }
}

pub(super) async fn detach_file_from_torrent(
    State(state): State<AppState>,
    Path(MembershipPath { hash, id: file_id }): Path<MembershipPath>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;
    let info_hash = InfoHash::try_from(hash.as_str())?;
    let paths = file_paths(&state, file_id).await?;

    let (reply_tx, reply_rx) = oneshot::channel();
    command_tx
        .send(Command::DetachPaths {
            info_hash: Some(*info_hash.as_bytes()),
            paths,
            reply: reply_tx,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;

    match reply_rx.await {
        Ok(Ok(r)) => {
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(ok_outcome(format!(
                "detached {} file(s) from torrent",
                r.files_detached
            )))
        }
        Ok(Err(e)) => Err(catalog_api_error(e)),
        Err(_) => Err(ApiError::unavailable("seeding loop dropped reply")),
    }
}

pub(super) async fn unregister_file(
    State(state): State<AppState>,
    Path(RecordId { id }): Path<RecordId>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;

    let (reply_tx, reply_rx) = oneshot::channel();
    command_tx
        .send(Command::UnregisterFile {
            file: FileRef::Id(id),
            reply: reply_tx,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;

    match reply_rx.await {
        Ok(Ok((true, label))) => {
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(ok_outcome(format!("unregistered {label}")))
        }
        Ok(Ok((false, label))) => Err(ApiError::not_found(format!(
            "no registered file for {label}"
        ))),
        Ok(Err(e)) => Err(catalog_api_error(e)),
        Err(_) => Err(ApiError::unavailable("seeding loop dropped reply")),
    }
}

pub(super) async fn download_torrent_file(
    State(state): State<AppState>,
    Path(EntryPath { hash, index }): Path<EntryPath>,
) -> Result<Json<ActionOutcome>, ApiError> {
    start_files(
        state,
        &hash,
        DownloadFilesRequest {
            file_indices: vec![index],
            ..Default::default()
        },
    )
    .await
}

pub(super) async fn download_torrent_files(
    State(state): State<AppState>,
    Path(TorrentPath { hash }): Path<TorrentPath>,
    Json(selection): Json<DownloadFilesRequest>,
) -> Result<Json<ActionOutcome>, ApiError> {
    start_files(state, &hash, selection).await
}

async fn start_files(
    state: AppState,
    hash: &str,
    mut selection: DownloadFilesRequest,
) -> Result<Json<ActionOutcome>, ApiError> {
    let hash = InfoHash::try_from(hash)?;
    selection.file_indices.sort_unstable();
    selection.file_indices.dedup();
    let indices = &selection.file_indices;
    if (indices.is_empty() && selection.prefixes.is_empty())
        || indices
            .iter()
            .chain(&selection.excluded_indices)
            .any(|i| *i < 0)
        || !selection
            .prefixes
            .iter()
            .chain(&selection.excluded_prefixes)
            .all(|p| crate::db::own::OwnDb::valid_torrent_prefix(p))
    {
        return Err(ApiError::bad_request("Select one or more valid files."));
    }
    let downloads = state
        .downloads
        .as_ref()
        .ok_or_else(|| ApiError::unavailable("download coordinator not available"))?;
    let db = &state.db;
    let torrent = db
        .get_torrent_info(hash.as_slice())
        .await
        .map_err(ApiError::db)?
        .ok_or_else(|| ApiError::not_found("torrent not found"))?;
    let mut paths = db
        .download_paths(hash.as_bytes(), indices)
        .await
        .map_err(ApiError::db)?;
    if paths.len() != indices.len() {
        return Err(ApiError::not_found("file not found in torrent"));
    }
    if !selection.prefixes.is_empty() {
        paths.extend(
            db.download_prefixes(hash.as_bytes(), &selection)
                .await
                .map_err(ApiError::db)?,
        );
        paths.sort_unstable_by_key(|(index, _)| *index);
        paths.dedup_by_key(|(index, _)| *index);
        if paths.is_empty() {
            return Err(ApiError::conflict(
                "No available files in the selected folders.",
            ));
        }
    }

    // Preserve the existing per-torrent directory override for single files and groups.
    let directory = match db
        .get_torrent_download_dir(hash.as_slice())
        .await
        .map_err(ApiError::db)?
    {
        Some(dir) => dir,
        None => db
            .get_setting("default_download_dir")
            .await
            .map_err(ApiError::db)?
            .ok_or_else(|| {
                ApiError::bad_request(
                    "no download directory configured (set --default-download-dir)",
                )
            })?,
    };
    let message = match paths.as_slice() {
        [(_, path)] => format!(
            "Download started: {}",
            FsPath::new(path)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or(path)
        ),
        paths => format!("Started {} downloads", paths.len()),
    };
    let targets = download_targets(FsPath::new(&directory), &torrent.name, paths).await?;
    downloads
        .lock()
        .await
        .start_downloads_from_db(hash.as_bytes(), targets)
        .await
        .map_err(
            |err| match err.downcast::<crate::db::own::SelectionChanged>() {
                Ok(stale) => ApiError::Selection(stale),
                Err(err) => ApiError::internal(format!("download failed: {err:#}")),
            },
        )?;
    let _ = state.events.send(StateEvent::DataChanged);
    Ok(ok_outcome(message))
}

/// Only the configured base is trusted. Do not follow torrent-named parent
/// symlinks or let two slots write the same file.
pub(super) async fn download_targets(
    base: &FsPath,
    name: &str,
    files: Vec<(i32, String)>,
) -> Result<Vec<(i32, String)>, ApiError> {
    use std::collections::{BTreeSet, HashSet};
    use std::path::Component;
    use tokio::fs;

    if base.as_os_str().is_empty() {
        return Err(ApiError::bad_request("empty download directory"));
    }
    let mut targets = Vec::with_capacity(files.len());
    let mut seen = HashSet::new();
    let mut directories = BTreeSet::new();
    for (index, path) in files {
        let mut target = base.to_path_buf();
        if path.is_empty() || name.is_empty() {
            return Err(ApiError::bad_request("invalid torrent file path"));
        }
        let mut parts = FsPath::new(name)
            .components()
            .chain(FsPath::new(&path).components())
            .peekable();
        while let Some(part) = parts.next() {
            let Component::Normal(component) = part else {
                return Err(ApiError::bad_request("invalid torrent file path"));
            };
            target.push(component);
            if parts.peek().is_some() {
                directories.insert(target.clone());
            }
        }
        if !seen.insert(target.clone()) {
            return Err(ApiError::conflict("conflicting download paths"));
        }
        targets.push((index, target.to_string_lossy().into_owned()));
    }
    if directories.iter().any(|path| seen.contains(path)) {
        return Err(ApiError::conflict("conflicting download paths"));
    }

    let io_error = |e: std::io::Error| ApiError::internal(format!("download directory: {e}"));
    fs::create_dir_all(base).await.map_err(io_error)?;
    // BTreeSet visits each parent before its descendants.
    for dir in directories {
        match fs::create_dir(&dir).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(&dir).await.map_err(io_error)?.is_dir() {
                    return Err(ApiError::conflict("download path is not a directory"));
                }
            }
            Err(e) => return Err(io_error(e)),
        }
    }
    Ok(targets)
}

pub(super) async fn add_magnet(
    State(state): State<AppState>,
    Json(req): Json<AddMagnetRequest>,
) -> Result<Json<AddMagnetOutcome>, (StatusCode, Json<AddMagnetOutcome>)> {
    let uri = req.uri.trim();
    if uri.is_empty() || !uri.starts_with("magnet:") {
        return Err(magnet_error(
            StatusCode::BAD_REQUEST,
            "URI must be a non-empty magnet link starting with 'magnet:'",
        ));
    }

    let pending_magnets = state.pending_magnets.clone().ok_or_else(|| {
        magnet_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "magnet resolver not available",
        )
    })?;

    let data_dir = data_directory(&state, req.data_directory.as_deref())
        .await
        .map_err(|_| {
            magnet_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "cannot read default download directory",
            )
        })?;

    let outcome = pending_magnets
        .submit(uri, data_dir)
        .await
        .map_err(|e| magnet_error(StatusCode::BAD_REQUEST, format!("{e:#}")))?;

    match outcome {
        SubmitMagnetOutcome::Resolving { info_hash, name } => Ok(Json(AddMagnetOutcome {
            ok: true,
            message: format!("Fetching metadata for {name}\u{2026}"),
            info_hash: Some(info_hash),
            name: Some(name),
            state: Some("fetching_metadata".to_owned()),
            download_ids: Vec::new(),
        })),
        SubmitMagnetOutcome::AlreadyResolving { info_hash, name } => Ok(Json(AddMagnetOutcome {
            ok: true,
            message: format!("Already fetching metadata for {name}"),
            info_hash: Some(info_hash),
            name: Some(name),
            state: Some("fetching_metadata".to_owned()),
            download_ids: Vec::new(),
        })),
        SubmitMagnetOutcome::AlreadyTracked {
            info_hash,
            name,
            state,
        } => Ok(Json(AddMagnetOutcome {
            ok: true,
            message: format!("Torrent already tracked: {name}"),
            info_hash: Some(info_hash),
            name: Some(name),
            state: Some(state),
            download_ids: Vec::new(),
        })),
    }
}

pub(super) async fn cancel_magnet(
    State(state): State<AppState>,
    Path(TorrentPath { hash }): Path<TorrentPath>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let info_hash = InfoHash::try_from(hash.as_str())?;
    let pending_magnets = state
        .pending_magnets
        .clone()
        .ok_or_else(|| ApiError::unavailable("magnet resolver not available"))?;

    let removed = pending_magnets
        .cancel(*info_hash.as_bytes())
        .await
        .map_err(catalog_api_error)?;
    if !removed {
        return Err(ApiError::not_found("pending magnet not found"));
    }
    Ok(ok_outcome("Magnet removed"))
}

pub(super) async fn upload_torrent(
    State(state): State<AppState>,
    Extension(uploads): Extension<Uploads>,
    Query(query): Query<UploadQuery>,
    body: Bytes,
) -> Result<(StatusCode, Json<UploadTorrentOutcome>), (StatusCode, Json<UploadTorrentOutcome>)> {
    if body.is_empty() {
        return Err(upload_error(
            StatusCode::BAD_REQUEST,
            "torrent file body is empty",
        ));
    }

    let command_tx = state
        .command_tx
        .clone()
        .ok_or_else(|| upload_error(StatusCode::SERVICE_UNAVAILABLE, "seeding loop unavailable"))?;

    let Metainfo {
        info_hash, name, ..
    } = Metainfo::parse(&body)
        .map_err(|e| upload_error(StatusCode::BAD_REQUEST, format!("invalid torrent: {e:#}")))?;
    let data_directory = data_directory(&state, query.data_directory.as_deref())
        .await
        .map_err(|_| {
            upload_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "cannot read default download directory",
            )
        })?;
    let (reply_tx, mut reply_rx, admitted) = if query.background {
        let (tx, reply) = command_tx.try_manifest_reply().ok_or_else(|| {
            upload_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Matching queue full. Retry when a torrent finishes matching.",
            )
        })?;
        let (tx, admitted) = tx.with_admission();
        (tx, reply, Some(admitted))
    } else {
        let (tx, reply) = command_tx.manifest_reply().await;
        (tx, reply, None)
    };

    let mut temp = tempfile::NamedTempFile::new().map_err(|e| {
        upload_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to create temp file: {e}"),
        )
    })?;
    temp.write_all(&body).map_err(|e| {
        upload_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to write temp file: {e}"),
        )
    })?;
    temp.flush().map_err(|e| {
        upload_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to flush temp file: {e}"),
        )
    })?;
    drop(body);
    let torrent_path = temp.path().to_string_lossy().into_owned();

    let (progress_tx, mut progress_rx) = mpsc::channel(64);
    command_tx
        .send(Command::AddTorrent {
            torrent_path,
            data_directory,
            progress_tx,
            reply: reply_tx,
        })
        .await
        .map_err(|_| upload_error(StatusCode::SERVICE_UNAVAILABLE, "seeding loop unavailable"))?;

    // Only parsing precedes admission. Keep the temporary file alive through
    // that step and retain the synchronous response for existing API clients.
    if let Some(admitted) = admitted
        && let Ok(reads) = admitted.await
    {
        let info_hash = hex::encode(info_hash);
        uploads.track(
            btdefrag_web_types::UploadActivity {
                name: name.clone(),
                info_hash: info_hash.clone(),
                phase: btdefrag_web_types::UploadPhase::Queued,
                checks: 0,
            },
            reads,
            state.events,
            progress_rx,
            reply_rx,
        );
        return Ok((
            StatusCode::ACCEPTED,
            Json(UploadTorrentOutcome {
                ok: true,
                message: format!("Saved {name}. Follow matching in Activity."),
                info_hash: Some(info_hash),
                name: Some(name),
                state: Some("queued".into()),
                pieces_have: None,
                pieces_total: None,
            }),
        ));
    }
    let reply = loop {
        tokio::select! {
            result = &mut reply_rx => break result,
            Some(_) = progress_rx.recv() => {}
        }
    };

    match reply {
        Ok(Ok(r)) => {
            let _ = state.events.send(StateEvent::DataChanged);
            Ok((
                StatusCode::OK,
                Json(UploadTorrentOutcome {
                    ok: true,
                    message: format!("added {}", r.name),
                    info_hash: Some(r.info_hash),
                    name: Some(r.name),
                    state: Some(r.state),
                    pieces_have: Some(r.pieces_have),
                    pieces_total: Some(r.pieces_total),
                }),
            ))
        }
        Ok(Err(e)) => Err(catalog_upload_error(e)),
        Err(_) => Err(upload_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "seeding loop dropped reply",
        )),
    }
}

pub(super) async fn start_torrent(
    State(state): State<AppState>,
    Path(TorrentPath { hash }): Path<TorrentPath>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;
    let info_hash = InfoHash::try_from(hash.as_str())?;

    let (reply_tx, reply_rx) = oneshot::channel();
    command_tx
        .send(Command::StartTorrent {
            info_hash: *info_hash.as_bytes(),
            reply: reply_tx,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;

    match reply_rx.await {
        Ok(Ok(())) => {
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(ok_outcome(format!("started {hash}")))
        }
        Ok(Err(e)) => Err(catalog_api_error(e)),
        Err(_) => Err(ApiError::unavailable("seeding loop dropped reply")),
    }
}

pub(super) async fn stop_torrent(
    State(state): State<AppState>,
    Path(TorrentPath { hash }): Path<TorrentPath>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;
    let info_hash = InfoHash::try_from(hash.as_str())?;

    let (reply_tx, reply_rx) = oneshot::channel();
    command_tx
        .send(Command::StopTorrent {
            info_hash: *info_hash.as_bytes(),
            reply: reply_tx,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;

    match reply_rx.await {
        Ok(Ok(())) => {
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(ok_outcome(format!("stopped {hash}")))
        }
        Ok(Err(e)) => Err(catalog_api_error(e)),
        Err(_) => Err(ApiError::unavailable("seeding loop dropped reply")),
    }
}

pub(super) async fn pause_file(
    State(state): State<AppState>,
    Path(RecordId { id }): Path<RecordId>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;
    let disk_path = file_paths(&state, id)
        .await?
        .into_iter()
        .next()
        .expect("file_paths rejects empty lists");

    let (reply_tx, reply_rx) = oneshot::channel();
    command_tx
        .send(Command::StopFile {
            disk_path,
            reply: reply_tx,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;

    match reply_rx.await {
        Ok(Ok(stopped)) => {
            let _ = state.events.send(StateEvent::DataChanged);
            let msg = if stopped.is_empty() {
                format!("paused file {id}")
            } else {
                format!("paused file {id} (stopped {} torrent(s))", stopped.len())
            };
            Ok(ok_outcome(msg))
        }
        Ok(Err(e)) => Err(catalog_api_error(e)),
        Err(_) => Err(ApiError::unavailable("seeding loop dropped reply")),
    }
}

pub(super) async fn resume_file(
    State(state): State<AppState>,
    Path(RecordId { id }): Path<RecordId>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;
    let disk_path = file_paths(&state, id)
        .await?
        .into_iter()
        .next()
        .expect("file_paths rejects empty lists");

    let (reply_tx, reply_rx) = oneshot::channel();
    command_tx
        .send(Command::ResumeFile {
            disk_path,
            reply: reply_tx,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;

    match reply_rx.await {
        Ok(Ok(resumed)) => {
            let _ = state.events.send(StateEvent::DataChanged);
            let msg = if resumed.is_empty() {
                format!("resumed file {id}")
            } else {
                format!("resumed file {id} (seeding {} torrent(s))", resumed.len())
            };
            Ok(ok_outcome(msg))
        }
        Ok(Err(e)) => Err(catalog_api_error(e)),
        Err(_) => Err(ApiError::unavailable("seeding loop dropped reply")),
    }
}

pub(super) async fn cancel_download(
    State(state): State<AppState>,
    Path(RecordId { id }): Path<RecordId>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let dl_coord = state
        .downloads
        .clone()
        .ok_or_else(|| ApiError::unavailable("download coordinator not available"))?;

    let mut coord = dl_coord.lock().await;
    match coord.cancel_download(id).await {
        Ok(true) => {
            drop(coord);
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(ok_outcome(format!("cancelled download {id}")))
        }
        Ok(false) => Err(ApiError::not_found(format!("download {id} is not active"))),
        Err(e) => Err(ApiError::internal(format!("cancel failed: {e:#}"))),
    }
}

fn require_extra_trackers(state: &AppState) -> Result<&crate::tracker::ExtraTrackers, ApiError> {
    state
        .extra_trackers
        .as_ref()
        .ok_or_else(|| ApiError::unavailable("tracker list settings not available"))
}

fn format_tracker_settings(
    snap: &crate::tracker::ExtraTrackerSnapshot,
) -> TrackerListSettingsSnapshot {
    TrackerListSettingsSnapshot {
        urls: snap.urls.clone(),
        active_tracker_count: snap.trackers.len(),
        trackers: snap.trackers.clone(),
        sources: snap
            .sources
            .iter()
            .map(|s| TrackerListSourceStatus {
                url: s.url.clone(),
                tracker_count: s.tracker_count,
                last_error: s.last_error.clone(),
                last_fetched_at: s.last_fetched_at.clone(),
            })
            .collect(),
        last_refreshed_at: snap.last_refreshed_at.clone(),
    }
}

fn summarize_tracker_refresh(verb: &str, snap: &crate::tracker::ExtraTrackerSnapshot) -> String {
    let failed = snap
        .sources
        .iter()
        .filter(|s| s.last_error.is_some())
        .count();
    let base = format!(
        "{verb}: {} tracker(s) from {} list(s)",
        snap.trackers.len(),
        snap.urls.len()
    );
    if failed > 0 {
        format!("{base} ({failed} list(s) failed to fetch)")
    } else {
        base
    }
}

pub(super) async fn tracker_list_settings(
    State(state): State<AppState>,
) -> Result<Json<TrackerListSettingsSnapshot>, ApiError> {
    let extra = require_extra_trackers(&state)?;
    let snap = extra.snapshot();
    Ok(Json(format_tracker_settings(&snap)))
}

pub(super) async fn update_tracker_list_settings(
    State(state): State<AppState>,
    Json(req): Json<UpdateTrackerListSettingsRequest>,
) -> Result<Json<TrackerListSettingsOutcome>, ApiError> {
    let extra = require_extra_trackers(&state)?;
    let snap = extra
        .set_urls(req.urls)
        .await
        .map_err(|err| ApiError::bad_request(format!("{err:#}")))?;
    Ok(Json(TrackerListSettingsOutcome {
        ok: true,
        message: summarize_tracker_refresh("Saved tracker lists", &snap),
        settings: format_tracker_settings(&snap),
    }))
}

pub(super) async fn refresh_tracker_lists(
    State(state): State<AppState>,
) -> Result<Json<TrackerListSettingsOutcome>, ApiError> {
    let extra = require_extra_trackers(&state)?;
    let snap = extra.refresh().await;
    Ok(Json(TrackerListSettingsOutcome {
        ok: true,
        message: summarize_tracker_refresh("Refreshed tracker lists", &snap),
        settings: format_tracker_settings(&snap),
    }))
}

pub(super) async fn scan_directory(
    State(state): State<AppState>,
    Extension(scan_tracker): Extension<ScanTracker>,
    Json(req): Json<ScanDirectoryRequest>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let raw_path = req.path.trim();
    if raw_path.is_empty() {
        return Err(ApiError::bad_request("directory path is required"));
    }
    let meta = tokio::fs::metadata(raw_path)
        .await
        .map_err(|_| ApiError::bad_request(format!("directory not found: {raw_path}")))?;
    if !meta.is_dir() {
        return Err(ApiError::bad_request(format!(
            "path is not a directory: {raw_path}"
        )));
    }
    let canonical = tokio::fs::canonicalize(raw_path)
        .await
        .map_err(|e| ApiError::bad_request(format!("invalid directory path: {e}")))?;
    let dir_str = canonical.to_string_lossy().into_owned();

    let path = dir_str.clone();
    launch_scan(
        state,
        scan_tracker,
        dir_str,
        None,
        move |progress_tx, reply| Command::Scan {
            paths: vec![path],
            include_dotfiles: req.include_dotfiles,
            fast: req.fast,
            include_paths: false,
            progress_tx,
            reply,
        },
    )
}

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct ScanLease {
    /// Current lease from the scan pipeline or checkpoint.
    lease: i64,
}

pub(super) async fn pause_scan(
    Path(RecordId { id }): Path<RecordId>,
    Query(query): Query<ScanLease>,
    State(state): State<AppState>,
) -> Result<Json<ActionOutcome>, ApiError> {
    stop_scan(state, id, query, ScanStop::Pause).await
}

pub(super) async fn cancel_scan(
    Path(RecordId { id }): Path<RecordId>,
    Query(query): Query<ScanLease>,
    State(state): State<AppState>,
) -> Result<Json<ActionOutcome>, ApiError> {
    stop_scan(state, id, query, ScanStop::Cancel).await
}

async fn stop_scan(
    state: AppState,
    id: i64,
    query: ScanLease,
    action: ScanStop,
) -> Result<Json<ActionOutcome>, ApiError> {
    let (reply, rx) = oneshot::channel();
    require_command_tx(&state)?
        .send(Command::StopScan {
            action,
            id,
            lease: query.lease,
            reply,
        })
        .await
        .map_err(|_| ApiError::unavailable("seeding loop unavailable"))?;
    rx.await
        .map_err(|_| ApiError::unavailable("seeding loop dropped reply"))?
        .map_err(catalog_api_error)?;
    let _ = state.events.send(StateEvent::DataChanged);
    Ok(ok_outcome(
        match action {
            ScanStop::Pause => "Scan paused. File sharing is unchanged.",
            ScanStop::Cancel => "Scan cancelled. Registered files were kept.",
        }
        .to_owned(),
    ))
}

#[derive(Deserialize, JsonSchema)]
#[schemars(inline)]
pub(super) struct ResumeQuery {
    /// Current lease from GET /api/scans.
    lease: i64,
    /// Give exhausted reads a new retry budget after validating the roots.
    #[serde(default)]
    retry_reads: bool,
}

pub(super) async fn resume_scan(
    Path(RecordId { id }): Path<RecordId>,
    Query(query): Query<ResumeQuery>,
    State(state): State<AppState>,
    Extension(tracker): Extension<ScanTracker>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let pending = state
        .db
        .saved_scan(id, query.lease)
        .await
        .map_err(ApiError::db)?
        .ok_or_else(|| ApiError::conflict("Scan is no longer current. Refresh the list."))?;
    let pending = if query.retry_reads {
        pending.with_read_retry()
    } else {
        pending
    };
    launch_scan(
        state,
        tracker,
        pending.label(),
        Some(id),
        move |progress_tx, reply| Command::ResumeScan {
            pending,
            progress_tx,
            reply,
        },
    )
}

fn launch_scan(
    state: AppState,
    tracker: ScanTracker,
    dir_str: String,
    run_id: Option<i64>,
    command: impl FnOnce(
        mpsc::Sender<crate::storage::scan::ScanProgress>,
        oneshot::Sender<anyhow::Result<crate::storage::scan::ScanResult>>,
    ) -> Command
    + Send
    + 'static,
) -> Result<Json<ActionOutcome>, ApiError> {
    let command_tx = require_command_tx(&state)?;
    if let Err(active_path) = tracker.try_run(dir_str.clone(), run_id) {
        return Err(ApiError::conflict(format!(
            "scan already in progress for {active_path}"
        )));
    }
    let events = state.events.clone();
    tokio::spawn(async move {
        let _ = tracker.drive(command_tx, events, command, |_| {}).await;
    });

    Ok(ok_outcome(format!("Scanning {dir_str}")))
}
