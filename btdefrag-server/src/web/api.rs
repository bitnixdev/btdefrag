use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Write;
use std::path::Path as FsPath;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use btdefrag_web_types::{
    ActionOutcome, AddMagnetOutcome, AddMagnetRequest, ContributingFileDetail, DashboardSnapshot,
    DashboardStats, DownloadSummary, DownloadingFileDetail, FileTorrentRef, InactiveFileDetail,
    ManagedFileSummary, TorrentDetailSnapshot, TorrentSummary, TrackerListSettingsOutcome,
    TrackerListSettingsSnapshot, TrackerListSourceStatus, UpdateTrackerListSettingsRequest,
    UploadTorrentOutcome,
};
use bytes::Bytes;
use http_body_util::StreamBody;
use hyper::body::Frame;
use serde::Deserialize;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::swarm::catalog::CatalogError;
use crate::swarm::commands::{Command, FileRef};
use crate::torrent::Metainfo;
use crate::web::AppState;

use super::events::StateEvent;

const DATA_CHANGED_EVENT: &str = "event: data_changed\ndata: {}\n\n";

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

/// Typed HTTP error serialized as `ActionOutcome { ok: false, message }`.
pub(super) struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            message: message.into(),
        }
    }

    fn unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: message.into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
        }
    }

    fn db(err: anyhow::Error) -> Self {
        log::error!("web api database error: {err:#}");
        Self::internal(format!("database error: {err:#}"))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ActionOutcome {
                ok: false,
                message: self.message,
            }),
        )
            .into_response()
    }
}

fn catalog_api_error(err: anyhow::Error) -> ApiError {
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

#[derive(Deserialize)]
pub(super) struct UploadQuery {
    data_directory: Option<String>,
}

fn require_command_tx(state: &AppState) -> Result<mpsc::Sender<Command>, ApiError> {
    state
        .command_tx
        .clone()
        .ok_or_else(|| ApiError::unavailable("seeding loop unavailable"))
}

// --- Read handlers ---

pub(super) async fn dashboard(
    State(state): State<AppState>,
) -> Result<Json<DashboardSnapshot>, ApiError> {
    let db = &state.db;

    let managed_file_count = db.count_managed_files().await.map_err(ApiError::db)?;
    let tracked_torrent_count = db.count_tracked_torrents().await.map_err(ApiError::db)?;
    let seeding_torrent_count = db.get_seeding_torrents().await.map_err(ApiError::db)?.len() as u64;

    let all_torrents = db.get_all_torrents().await.map_err(ApiError::db)?;
    let mut torrents = Vec::with_capacity(all_torrents.len());
    for torrent in all_torrents {
        let (have, total) = db
            .count_have_pieces(&torrent.info_hash)
            .await
            .map_err(ApiError::db)?;
        let contributing_files = db
            .count_torrent_contributing_files(&torrent.info_hash)
            .await
            .map_err(ApiError::db)?;
        let downloading_files = db
            .count_torrent_downloading_files(&torrent.info_hash)
            .await
            .map_err(ApiError::db)?;

        torrents.push(TorrentSummary {
            info_hash: hex::encode(&torrent.info_hash),
            name: torrent.name,
            state: torrent.state.as_str().to_string(),
            have_pieces: u64::from(have),
            total_pieces: u64::from(total),
            uploaded: torrent.uploaded,
            peer_count: i64::from(torrent.peer_count),
            contributing_files,
            downloading_files,
        });
    }

    let managed_files = db.list_managed_files().await.map_err(ApiError::db)?;
    let mut files = Vec::with_capacity(managed_files.len());
    let mut paused_files = 0u64;
    for (file, locations) in managed_files {
        let paused = db
            .is_managed_file_paused(file.id)
            .await
            .map_err(ApiError::db)?;
        if paused {
            paused_files += 1;
        }
        let torrent_info = db
            .get_file_torrent_info(file.id)
            .await
            .map_err(ApiError::db)?;
        files.push(ManagedFileSummary {
            id: file.id,
            size: file.size,
            paused,
            paths: locations.into_iter().map(|l| l.path).collect(),
            torrents: torrent_info
                .into_iter()
                .map(|ti| FileTorrentRef {
                    info_hash: hex::encode(&ti.info_hash),
                    name: ti.torrent_name,
                    state: ti.state.as_str().to_string(),
                })
                .collect(),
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

    Ok(Json(DashboardSnapshot {
        stats: DashboardStats {
            managed_files: managed_file_count,
            tracked_torrents: tracked_torrent_count,
            seeding_torrents: seeding_torrent_count,
            active_downloads,
            paused_files,
        },
        torrents,
        files,
        downloads,
    }))
}

pub(super) async fn torrent_detail(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<Json<TorrentDetailSnapshot>, ApiError> {
    let info_hash = InfoHash::try_from(hash.as_str())?;
    let db = &state.db;

    let torrent = db
        .get_torrent_info(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?
        .ok_or_else(|| ApiError::not_found("torrent not found"))?;

    let (have, total) = db
        .count_have_pieces(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?;
    let contributing = db
        .get_torrent_contributing_files(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?;
    let file_sizes = db
        .get_torrent_file_sizes(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?;

    let piece_length = torrent.piece_length;
    let has_v2 = torrent.meta_version.has_v2();
    let mut file_offsets: Vec<(i32, i64)> = Vec::with_capacity(file_sizes.len());
    let mut offset = 0i64;
    for (idx, size) in &file_sizes {
        file_offsets.push((*idx, offset));
        offset += size;
        // V2: pad each non-empty file to piece-aligned boundary
        if has_v2 && *size > 0 && piece_length > 0 {
            offset = ((offset + piece_length - 1) / piece_length) * piece_length;
        }
    }

    let mut tracked_files = Vec::with_capacity(contributing.len());
    for cf in contributing {
        let (file_have, file_total) = if piece_length > 0 {
            let file_offset = file_offsets
                .iter()
                .find(|(idx, _)| *idx == cf.file_index)
                .map(|(_, o)| *o)
                .unwrap_or(0);
            let first_piece = (file_offset / piece_length) as u32;
            let last_piece = if cf.size > 0 {
                ((file_offset + cf.size - 1) / piece_length) as u32
            } else {
                first_piece
            };
            db.count_have_pieces_range(info_hash.as_slice(), first_piece, last_piece)
                .await
                .map_err(ApiError::db)?
        } else {
            (0, 0)
        };

        tracked_files.push(ContributingFileDetail {
            file_id: cf.file_id,
            file_index: cf.file_index,
            path_in_torrent: cf.path_in_torrent,
            size: cf.size,
            have_pieces: u64::from(file_have),
            total_pieces: u64::from(file_total),
            paused: cf.paused,
            disk_paths: cf.disk_paths,
        });
    }

    let downloading_rows = db
        .get_torrent_downloading_files(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?;
    let live_peers: HashMap<i64, u32> = match state.downloads.as_ref() {
        Some(dl) if !downloading_rows.is_empty() => dl
            .lock()
            .await
            .list_downloads()
            .await
            .map_err(|e| ApiError::internal(format!("failed to list downloads: {e:#}")))?
            .into_iter()
            .map(DownloadSummary::from)
            .map(|d| (d.download_id, d.peers_connected))
            .collect(),
        _ => HashMap::new(),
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
            peers_connected: live_peers.get(&f.download_id).copied().unwrap_or(0),
        })
        .collect();

    let inactive_rows = db
        .get_torrent_inactive_files(info_hash.as_slice())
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

    let trackers = torrent.tracker_url_tiers.into_iter().flatten().collect();

    Ok(Json(TorrentDetailSnapshot {
        info_hash: hex::encode(&torrent.info_hash),
        name: torrent.name,
        state: torrent.state.as_str().to_string(),
        have_pieces: u64::from(have),
        total_pieces: u64::from(total),
        uploaded: torrent.uploaded,
        peer_count: i64::from(torrent.peer_count),
        piece_length,
        total_size: torrent.total_size,
        trackers,
        tracked_files,
        downloading_files,
        inactive_files,
    }))
}

// --- SSE invalidation stream ---

pub(super) async fn events(State(state): State<AppState>) -> Response {
    let mut rx = state.events.subscribe();

    let stream = async_stream::stream! {
        loop {
            match rx.recv().await {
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
    Path(id): Path<i64>,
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
    Path((hash, file_id)): Path<(String, i64)>,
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
    Path(id): Path<i64>,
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
    Path((hash, file_index)): Path<(String, i32)>,
) -> Result<Json<ActionOutcome>, ApiError> {
    let info_hash = InfoHash::try_from(hash.as_str())?;
    let dl_coord = state
        .downloads
        .clone()
        .ok_or_else(|| ApiError::unavailable("download coordinator not available"))?;

    let db = &state.db;

    let torrent = db
        .get_torrent_info(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?
        .ok_or_else(|| ApiError::not_found("torrent not found"))?;

    let file_path = match db
        .get_torrent_file_path(info_hash.as_slice(), file_index)
        .await
    {
        Ok(p) => p,
        Err(e)
            if matches!(
                e.downcast_ref::<sqlx::Error>(),
                Some(sqlx::Error::RowNotFound)
            ) =>
        {
            return Err(ApiError::not_found("file not found in torrent"));
        }
        Err(e) => return Err(ApiError::db(e)),
    };

    // Resolve download directory: torrent-specific, then default setting.
    let download_dir = match db
        .get_torrent_download_dir(info_hash.as_slice())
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

    let target_path = FsPath::new(&download_dir)
        .join(&torrent.name)
        .join(&file_path);

    if let Some(parent) = target_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| ApiError::internal(format!("failed to create directory: {e}")))?;
    }

    let target_str = target_path.to_string_lossy().to_string();
    let filename = FsPath::new(&file_path)
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| file_path.clone());

    let mut coord = dl_coord.lock().await;
    match coord
        .start_download_from_db(info_hash.as_bytes(), file_index, &target_str)
        .await
    {
        Ok(_download_id) => {
            drop(coord);
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(ok_outcome(format!("Download started: {filename}")))
        }
        Err(e) => Err(ApiError::internal(format!("download failed: {e:#}"))),
    }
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

    let dl_coord = state.downloads.clone().ok_or_else(|| {
        magnet_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "download coordinator not available",
        )
    })?;

    let output_dir = match req
        .output_directory
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(dir) => dir.to_string(),
        None => state
            .db
            .get_setting("default_download_dir")
            .await
            .map_err(|e| {
                log::error!("web api database error: {e:#}");
                magnet_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("database error: {e:#}"),
                )
            })?
            .ok_or_else(|| {
                magnet_error(
                    StatusCode::BAD_REQUEST,
                    "no download directory configured (set --default-download-dir)",
                )
            })?,
    };

    std::fs::create_dir_all(&output_dir).map_err(|e| {
        magnet_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to create output directory: {e}"),
        )
    })?;

    let sources = dl_coord.lock().await.sources();
    let magnet = sources
        .select(uri)
        .await
        .map_err(|e| magnet_error(StatusCode::BAD_REQUEST, format!("{e:#}")))?;

    let mut coord = dl_coord.lock().await;
    let download_ids = magnet
        .start(&mut coord, FsPath::new(&output_dir))
        .await
        .map_err(|e| magnet_error(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))?;
    drop(coord);

    let _ = state.events.send(StateEvent::DataChanged);
    let count = download_ids.len();
    Ok(Json(AddMagnetOutcome {
        ok: true,
        message: if count == 0 {
            "magnet already selected".to_string()
        } else {
            format!("started {count} download(s)")
        },
        download_ids,
    }))
}

pub(super) async fn upload_torrent(
    State(state): State<AppState>,
    Query(query): Query<UploadQuery>,
    body: Bytes,
) -> Result<Json<UploadTorrentOutcome>, (StatusCode, Json<UploadTorrentOutcome>)> {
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

    Metainfo::parse(&body)
        .map_err(|e| upload_error(StatusCode::BAD_REQUEST, format!("invalid torrent: {e:#}")))?;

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
    let torrent_path = temp.path().to_string_lossy().into_owned();
    let data_directory = query
        .data_directory
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let (progress_tx, mut progress_rx) = mpsc::channel(64);
    let drain = tokio::spawn(async move { while progress_rx.recv().await.is_some() {} });
    let (reply_tx, reply_rx) = oneshot::channel();
    if let Err(send_err) = command_tx
        .send(Command::AddTorrent {
            torrent_path,
            data_directory,
            progress_tx,
            reply: reply_tx,
        })
        .await
    {
        drop(send_err);
        let _ = drain.await;
        return Err(upload_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "seeding loop unavailable",
        ));
    }

    let reply = reply_rx.await;
    let _ = drain.await;
    drop(temp);

    match reply {
        Ok(Ok(r)) => {
            let _ = state.events.send(StateEvent::DataChanged);
            Ok(Json(UploadTorrentOutcome {
                ok: true,
                message: format!("added {}", r.name),
                info_hash: Some(r.info_hash),
                name: Some(r.name),
                state: Some(r.state),
                pieces_have: Some(r.pieces_have),
                pieces_total: Some(r.pieces_total),
            }))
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
    Path(hash): Path<String>,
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
    Path(hash): Path<String>,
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
    Path(id): Path<i64>,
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
    Path(id): Path<i64>,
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
    Path(id): Path<i64>,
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
