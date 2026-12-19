use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use bluth::Element;
use bluth::datastar::{PatchElements, PatchMode};
use bytes::Bytes;
use http_body_util::StreamBody;
use hyper::body::Frame;
use std::convert::Infallible;
use tokio::sync::{mpsc, oneshot};

use crate::db::own::OwnDb;
use crate::swarm::commands::Command;
use crate::web::AppState;

use super::pages::dashboard::{StatCard, StatLabel, StatValue, TdCell, TorrentRowEl, format_bytes};

// --- Action button elements ---

#[derive(Element)]
#[element("button")]
#[attr(class = "px-2 py-1 text-xs rounded bg-yellow-900/50 text-yellow-300 hover:bg-yellow-800/50")]
struct DetachButton {
    #[attr("data-on:click")]
    action: String,
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("button")]
#[attr(class = "px-2 py-1 text-xs rounded bg-red-900/50 text-red-300 hover:bg-red-800/50")]
struct UnregisterButton {
    #[attr("data-on:click")]
    action: String,
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "flex gap-1")]
struct FileActions {
    #[element]
    detach: DetachButton,
    #[element]
    unregister: UnregisterButton,
}

// --- Torrent pill element ---

#[derive(Element)]
#[element("a")]
#[attr(
    class = "inline-block px-2 py-0.5 rounded text-xs font-mono bg-blue-900/50 text-blue-300 hover:bg-blue-800/50 mr-1 mb-1"
)]
struct TorrentPill {
    #[attr]
    href: String,
    #[attr]
    title: String,
    #[element]
    text: String,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "flex flex-wrap")]
struct TorrentPillList {
    #[element]
    pills: Vec<TorrentPill>,
}

// --- Torrent name link ---

#[derive(Element)]
#[element("a")]
#[attr(class = "text-blue-300 hover:text-blue-200 hover:underline")]
struct TorrentNameLink {
    #[attr]
    href: String,
    #[element]
    text: String,
}

// --- State badge element ---

#[derive(Element)]
#[element("span")]
struct StateBadge {
    #[attr]
    class: String,
    #[element]
    text: &'static str,
}

fn state_badge(state: &str) -> StateBadge {
    let (class, text) = match state {
        "seeding" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-green-900/50 text-green-400",
            "seeding",
        ),
        "registered" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-gray-800 text-gray-400",
            "registered",
        ),
        "verifying" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-yellow-900/50 text-yellow-400",
            "verifying",
        ),
        "stopped" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-red-900/50 text-red-400",
            "stopped",
        ),
        _ => (
            "px-2 py-0.5 rounded text-xs font-medium bg-gray-800 text-gray-400",
            "unknown",
        ),
    };
    StateBadge {
        class: class.to_string(),
        text,
    }
}

// --- Path display element ---

#[derive(Element)]
#[element("div")]
#[attr(class = "truncate max-w-xs")]
struct PathDiv {
    #[attr]
    title: String,
    #[element]
    text: String,
}

#[derive(Element)]
#[element("span")]
#[attr(class = "text-gray-500")]
struct EmptyLabel {
    #[element]
    text: &'static str,
}

// --- Empty row elements ---

#[derive(Element)]
#[element("tr")]
struct EmptyTorrentRow {
    #[element]
    cell: EmptyTd6,
}

#[derive(Element)]
#[element("td")]
#[attr(class = "px-4 py-8 text-center text-gray-500")]
#[attr(colspan = "6")]
struct EmptyTd6 {
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("tr")]
struct EmptyFileRow {
    #[element]
    cell: EmptyTd5,
}

#[derive(Element)]
#[element("td")]
#[attr(class = "px-4 py-8 text-center text-gray-500")]
#[attr(colspan = "5")]
struct EmptyTd5 {
    #[element]
    text: &'static str,
}

// --- Toast element ---

#[derive(Element)]
#[element("div")]
struct ToastMessage {
    #[attr]
    class: &'static str,
    #[element]
    text: String,
}

// --- SSE helpers ---

fn sse_response(
    stream: impl futures::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send + 'static,
) -> Response {
    let body = StreamBody::new(stream);
    let body = Body::new(body);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(body)
        .unwrap()
}

// --- Patch builders ---

async fn build_stats_patch(db: &OwnDb) -> Frame<Bytes> {
    let file_count = db.count_managed_files().await.unwrap_or(0);
    let torrent_count = db.count_tracked_torrents().await.unwrap_or(0);
    let seeding_count = db
        .get_seeding_torrents()
        .await
        .map(|t| t.len())
        .unwrap_or(0);

    let html = vec![
        StatCard {
            value: StatValue {
                text: file_count.to_string(),
            },
            label: StatLabel {
                text: "managed files",
            },
        },
        StatCard {
            value: StatValue {
                text: torrent_count.to_string(),
            },
            label: StatLabel {
                text: "tracked torrents",
            },
        },
        StatCard {
            value: StatValue {
                text: seeding_count.to_string(),
            },
            label: StatLabel { text: "seeding" },
        },
    ]
    .iter()
    .map(|c| c.to_string())
    .collect::<String>();

    let patch = PatchElements::new(vec![html])
        .selector("#stats")
        .mode(PatchMode::Inner);

    Frame::data(Bytes::from(patch.to_string()))
}

async fn build_torrents_patch(db: &OwnDb) -> Frame<Bytes> {
    let all_torrents = db.get_all_torrents().await.unwrap_or_default();

    let html = if all_torrents.is_empty() {
        EmptyTorrentRow {
            cell: EmptyTd6 {
                text: "No torrents tracked",
            },
        }
        .to_string()
    } else {
        let mut rows = String::new();
        for torrent in &all_torrents {
            let (have, total) = db
                .count_have_pieces(&torrent.info_hash)
                .await
                .unwrap_or((0, 0));
            let hex_hash = hex::encode(&torrent.info_hash);

            let file_count = db
                .count_torrent_contributing_files(&torrent.info_hash)
                .await
                .unwrap_or(0);
            let downloading_count = db
                .count_torrent_downloading_files(&torrent.info_hash)
                .await
                .unwrap_or(0);
            let files_display = match (file_count, downloading_count) {
                (0, 0) => EmptyLabel { text: "none" }.to_string(),
                (0, dl) => format!("{} downloading", dl),
                (f, 0) => format!("{} file{}", f, if f == 1 { "" } else { "s" }),
                (f, dl) => format!(
                    "{} file{} + {} downloading",
                    f,
                    if f == 1 { "" } else { "s" },
                    dl
                ),
            };

            let name_link = TorrentNameLink {
                href: format!("/torrents/{hex_hash}"),
                text: torrent.name.clone(),
            };

            let row = TorrentRowEl {
                cells: vec![
                    TdCell {
                        content: name_link.to_string(),
                    },
                    TdCell {
                        content: state_badge(&torrent.state).to_string(),
                    },
                    TdCell {
                        content: format!("{}/{}", have, total),
                    },
                    TdCell {
                        content: format_bytes(torrent.uploaded),
                    },
                    TdCell {
                        content: torrent.peer_count.to_string(),
                    },
                    TdCell {
                        content: files_display,
                    },
                ],
            };
            rows.push_str(&row.to_string());
        }
        rows
    };

    let patch = PatchElements::new(vec![html])
        .selector("#torrents-body")
        .mode(PatchMode::Inner);

    Frame::data(Bytes::from(patch.to_string()))
}

async fn build_files_patch(db: &OwnDb) -> Frame<Bytes> {
    let managed_files = db.list_managed_files().await.unwrap_or_default();

    let html = if managed_files.is_empty() {
        EmptyFileRow {
            cell: EmptyTd5 {
                text: "No managed files",
            },
        }
        .to_string()
    } else {
        let mut rows = String::new();
        for (file, locations) in &managed_files {
            let paths_display = if locations.is_empty() {
                EmptyLabel { text: "none" }.to_string()
            } else {
                locations
                    .iter()
                    .map(|l| {
                        PathDiv {
                            title: l.path.clone(),
                            text: l.path.clone(),
                        }
                        .to_string()
                    })
                    .collect::<String>()
            };

            let torrent_info = db.get_file_torrent_info(file.id).await.unwrap_or_default();
            let torrent_display = if torrent_info.is_empty() {
                EmptyLabel { text: "none" }.to_string()
            } else {
                let pills: Vec<TorrentPill> = torrent_info
                    .iter()
                    .map(|ti| {
                        let hex_hash = hex::encode(&ti.info_hash);
                        TorrentPill {
                            href: format!("/torrents/{hex_hash}"),
                            title: format!("{} ({})", ti.torrent_name, hex_hash),
                            text: hex_hash[..8].to_string(),
                        }
                    })
                    .collect();
                TorrentPillList { pills }.to_string()
            };

            let file_actions = FileActions {
                detach: DetachButton {
                    action: format!("@post('/api/files/{}/detach')", file.id),
                    text: "Detach",
                },
                unregister: UnregisterButton {
                    action: format!("@delete('/api/files/{}')", file.id),
                    text: "Unregister",
                },
            };

            let row = TorrentRowEl {
                cells: vec![
                    TdCell {
                        content: file.id.to_string(),
                    },
                    TdCell {
                        content: format_bytes(file.size),
                    },
                    TdCell {
                        content: paths_display,
                    },
                    TdCell {
                        content: torrent_display,
                    },
                    TdCell {
                        content: file_actions.to_string(),
                    },
                ],
            };
            rows.push_str(&row.to_string());
        }
        rows
    };

    let patch = PatchElements::new(vec![html])
        .selector("#files-body")
        .mode(PatchMode::Inner);

    Frame::data(Bytes::from(patch.to_string()))
}

// --- SSE stream handlers ---

pub async fn stats(State(state): State<AppState>) -> Response {
    let db = state.db.clone();
    let mut rx = state.events.subscribe();

    let stream = async_stream::stream! {
        yield Ok::<_, Infallible>(build_stats_patch(&db).await);

        while rx.recv().await.is_ok() {
            yield Ok::<_, Infallible>(build_stats_patch(&db).await);
        }
    };

    sse_response(stream)
}

pub async fn torrents(State(state): State<AppState>) -> Response {
    let db = state.db.clone();
    let mut rx = state.events.subscribe();

    let stream = async_stream::stream! {
        yield Ok::<_, Infallible>(build_torrents_patch(&db).await);

        while rx.recv().await.is_ok() {
            yield Ok::<_, Infallible>(build_torrents_patch(&db).await);
        }
    };

    sse_response(stream)
}

pub async fn files(State(state): State<AppState>) -> Response {
    let db = state.db.clone();
    let mut rx = state.events.subscribe();

    let stream = async_stream::stream! {
        yield Ok::<_, Infallible>(build_files_patch(&db).await);

        while rx.recv().await.is_ok() {
            yield Ok::<_, Infallible>(build_files_patch(&db).await);
        }
    };

    sse_response(stream)
}

// --- Command helpers ---

fn get_command_tx(state: &AppState) -> Result<mpsc::Sender<Command>, StatusCode> {
    state
        .command_tx
        .clone()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

fn toast_response(message: &str, success: bool) -> Response {
    let class = if success {
        "border rounded-lg px-4 py-3 text-sm bg-green-900/80 text-green-200 border-green-700"
    } else {
        "border rounded-lg px-4 py-3 text-sm bg-red-900/80 text-red-200 border-red-700"
    };
    let html = ToastMessage {
        class,
        text: message.to_string(),
    }
    .to_string();

    let patch = PatchElements::new(vec![html])
        .selector("#toast")
        .mode(PatchMode::Inner);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from(patch.to_string()))
        .unwrap()
}

// --- Action handlers ---

pub async fn detach_paths(State(state): State<AppState>, Path(id): Path<i64>) -> Response {
    let command_tx = match get_command_tx(&state) {
        Ok(tx) => tx,
        Err(status) => return status.into_response(),
    };

    let managed_files = state.db.list_managed_files().await.unwrap_or_default();
    let paths: Vec<String> = managed_files
        .iter()
        .filter(|(f, _)| f.id == id)
        .flat_map(|(_, locs)| locs.iter().map(|l| l.path.clone()))
        .collect();

    if paths.is_empty() {
        return toast_response(&format!("no paths found for file {id}"), false);
    }

    let (reply_tx, reply_rx) = oneshot::channel();
    if command_tx
        .send(Command::DetachPaths {
            info_hash: None,
            paths,
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return toast_response("seeding loop unavailable", false);
    }

    let events = state.events.clone();
    match reply_rx.await {
        Ok(Ok(r)) => {
            let _ = events.send(super::events::StateEvent::DataChanged);
            toast_response(
                &format!("detached {} file(s) from torrents", r.files_detached),
                true,
            )
        }
        Ok(Err(e)) => toast_response(&format!("{e:#}"), false),
        Err(_) => toast_response("seeding loop dropped reply", false),
    }
}

pub async fn detach_file_from_torrent(
    State(state): State<AppState>,
    Path((hash, file_id)): Path<(String, i64)>,
) -> Response {
    let command_tx = match get_command_tx(&state) {
        Ok(tx) => tx,
        Err(status) => return status.into_response(),
    };

    let info_hash_bytes = match hex::decode(&hash) {
        Ok(b) if b.len() == 20 => {
            let mut arr = [0u8; 20];
            arr.copy_from_slice(&b);
            arr
        }
        _ => return toast_response("invalid info_hash", false),
    };

    // Find disk paths for this managed file
    let managed_files = state.db.list_managed_files().await.unwrap_or_default();
    let paths: Vec<String> = managed_files
        .iter()
        .filter(|(f, _)| f.id == file_id)
        .flat_map(|(_, locs)| locs.iter().map(|l| l.path.clone()))
        .collect();

    if paths.is_empty() {
        return toast_response(&format!("no paths found for file {file_id}"), false);
    }

    let (reply_tx, reply_rx) = oneshot::channel();
    if command_tx
        .send(Command::DetachPaths {
            info_hash: Some(info_hash_bytes),
            paths,
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return toast_response("seeding loop unavailable", false);
    }

    let events = state.events.clone();
    match reply_rx.await {
        Ok(Ok(r)) => {
            let _ = events.send(super::events::StateEvent::DataChanged);
            toast_response(
                &format!("detached {} file(s) from torrent", r.files_detached),
                true,
            )
        }
        Ok(Err(e)) => toast_response(&format!("{e:#}"), false),
        Err(_) => toast_response("seeding loop dropped reply", false),
    }
}

pub async fn download_torrent_file(
    State(state): State<AppState>,
    Path((hash, file_index)): Path<(String, i32)>,
) -> Response {
    let info_hash_bytes = match hex::decode(&hash) {
        Ok(b) if b.len() == 20 => {
            let mut arr = [0u8; 20];
            arr.copy_from_slice(&b);
            arr
        }
        _ => return toast_response("invalid info_hash", false),
    };

    let dl_coord = match &state.download_coordinator {
        Some(dc) => dc.clone(),
        None => return toast_response("download coordinator not available", false),
    };

    let db = &state.db;

    // Resolve download directory: torrent-specific, then default setting
    let download_dir = match db
        .get_torrent_download_dir(&info_hash_bytes)
        .await
        .unwrap_or(None)
    {
        Some(dir) => dir,
        None => match db.get_setting("default_download_dir").await.unwrap_or(None) {
            Some(dir) => dir,
            None => {
                return toast_response(
                    "no download directory configured (set --default-download-dir)",
                    false,
                );
            }
        },
    };

    // Look up torrent name and file path
    let torrent = match db.get_torrent_info(&info_hash_bytes).await {
        Ok(Some(t)) => t,
        _ => return toast_response("torrent not found", false),
    };

    let file_path = match db.get_torrent_file_path(&info_hash_bytes, file_index).await {
        Ok(p) => p,
        Err(_) => return toast_response("file not found in torrent", false),
    };

    // Compute target path: download_dir / torrent_name / path_in_torrent
    let target_path = std::path::Path::new(&download_dir)
        .join(&torrent.name)
        .join(&file_path);

    // Create parent directories
    if let Some(parent) = target_path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            return toast_response(&format!("failed to create directory: {e}"), false);
        }
    }

    let target_str = target_path.to_string_lossy().to_string();
    let filename = std::path::Path::new(&file_path)
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| file_path.clone());

    // Start the download
    let mut coord = dl_coord.lock().await;
    match coord
        .start_download_from_db(&info_hash_bytes, file_index, &target_str)
        .await
    {
        Ok(_download_id) => {
            drop(coord);
            let _ = state.events.send(super::events::StateEvent::DataChanged);
            toast_response(&format!("Download started: {filename}"), true)
        }
        Err(e) => toast_response(&format!("download failed: {e:#}"), false),
    }
}

pub async fn unregister_file(State(state): State<AppState>, Path(id): Path<i64>) -> Response {
    let command_tx = match get_command_tx(&state) {
        Ok(tx) => tx,
        Err(status) => return status.into_response(),
    };

    let (reply_tx, reply_rx) = oneshot::channel();
    if command_tx
        .send(Command::UnregisterFile {
            file_id: id,
            file_path: String::new(),
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return toast_response("seeding loop unavailable", false);
    }

    let events = state.events.clone();
    match reply_rx.await {
        Ok(Ok((true, label))) => {
            let _ = events.send(super::events::StateEvent::DataChanged);
            toast_response(&format!("unregistered {label}"), true)
        }
        Ok(Ok((false, label))) => toast_response(&format!("no registered file for {label}"), false),
        Ok(Err(e)) => toast_response(&format!("{e:#}"), false),
        Err(_) => toast_response("seeding loop dropped reply", false),
    }
}
