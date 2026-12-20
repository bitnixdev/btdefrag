use std::convert::Infallible;
use std::path::Path as FsPath;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use btdefrag_web_types::{
    ActionOutcome, ContributingFileDetail, DashboardSnapshot, DashboardStats,
    DownloadingFileDetail, FileTorrentRef, InactiveFileDetail, ManagedFileSummary,
    TorrentDetailSnapshot, TorrentSummary,
};
use bytes::Bytes;
use http_body_util::StreamBody;
use hyper::body::Frame;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::swarm::commands::{Command, FileRef};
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

fn ok_outcome(message: impl Into<String>) -> Json<ActionOutcome> {
    Json(ActionOutcome {
        ok: true,
        message: message.into(),
    })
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
    for (file, locations) in managed_files {
        let torrent_info = db
            .get_file_torrent_info(file.id)
            .await
            .map_err(ApiError::db)?;
        files.push(ManagedFileSummary {
            id: file.id,
            size: file.size,
            paths: locations.into_iter().map(|l| l.path).collect(),
            torrents: torrent_info
                .into_iter()
                .map(|ti| FileTorrentRef {
                    info_hash: hex::encode(&ti.info_hash),
                    name: ti.torrent_name,
                })
                .collect(),
        });
    }

    Ok(Json(DashboardSnapshot {
        stats: DashboardStats {
            managed_files: managed_file_count,
            tracked_torrents: tracked_torrent_count,
            seeding_torrents: seeding_torrent_count,
        },
        torrents,
        files,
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
            disk_paths: cf.disk_paths,
        });
    }

    let downloading_rows = db
        .get_torrent_downloading_files(info_hash.as_slice())
        .await
        .map_err(ApiError::db)?;
    let downloading_files = downloading_rows
        .into_iter()
        .map(|f| DownloadingFileDetail {
            file_index: f.file_index,
            path_in_torrent: f.path_in_torrent,
            size: f.size,
            bytes_downloaded: f.bytes_downloaded,
            bytes_verified: f.bytes_verified,
            total_size: f.total_size,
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
        Ok(Err(e)) => Err(ApiError::internal(format!("{e:#}"))),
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
        Ok(Err(e)) => Err(ApiError::internal(format!("{e:#}"))),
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
        Ok(Err(e)) => Err(ApiError::internal(format!("{e:#}"))),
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
