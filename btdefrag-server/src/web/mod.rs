mod api;
mod assets;
pub mod events;
mod scan;
mod uploads;

use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::DefaultBodyLimit;
use axum::routing::{delete, get, post};
use axum::{Extension, Router};
use btdefrag_web_types::MAX_TORRENT_UPLOAD_BYTES;

use crate::db::own::OwnDb;
use crate::swarm::commands::CommandQueue;
use crate::swarm::downloads::Downloads;
use crate::swarm::pending_magnets::PendingMagnets;
use crate::tracker::ExtraTrackers;

use self::events::EventTx;
pub use self::scan::ScanTracker;

#[derive(Clone)]
pub struct AppState {
    pub db: OwnDb,
    pub events: EventTx,
    pub command_tx: Option<CommandQueue>,
    pub downloads: Option<Arc<tokio::sync::Mutex<Downloads>>>,
    pub pending_magnets: Option<Arc<PendingMagnets>>,
    pub extra_trackers: Option<ExtraTrackers>,
    pub ui_dir: Option<PathBuf>,
}

pub fn routes(state: AppState) -> Router {
    routes_with_scans(state, ScanTracker::new())
}

pub fn routes_with_scans(state: AppState, scans: ScanTracker) -> Router {
    Router::new()
        .route("/", get(assets::index))
        .route("/files", get(assets::index))
        .route("/files/{sha256}", get(assets::index))
        .route("/torrents", get(assets::index))
        .route("/torrents/{hash}", get(assets::index))
        .route("/settings", get(assets::index))
        .route("/activity", get(assets::index))
        .route("/api/browse", get(api::browse))
        .route("/api/activity", get(api::activity))
        .route("/api/dashboard", get(api::dashboard))
        .route("/api/library", get(api::library))
        .route("/api/scan", post(api::scan_directory))
        .route("/api/scans", get(api::scans))
        .route("/api/scans/status", get(api::scan_status))
        .route("/api/scans/{id}/pause", post(api::pause_scan))
        .route("/api/scans/{id}/cancel", post(api::cancel_scan))
        .route("/api/scans/{id}/resume", post(api::resume_scan))
        .route(
            "/api/settings/trackers",
            get(api::tracker_list_settings).put(api::update_tracker_list_settings),
        )
        .route(
            "/api/settings/trackers/refresh",
            post(api::refresh_tracker_lists),
        )
        .route("/api/torrents/magnet", post(api::add_magnet))
        .route("/api/magnets/{hash}", delete(api::cancel_magnet))
        .route(
            "/api/torrents/upload",
            post(api::upload_torrent).layer(DefaultBodyLimit::max(MAX_TORRENT_UPLOAD_BYTES)),
        )
        .route("/api/torrents/{hash}", get(api::torrent_detail))
        .route("/api/torrents/{hash}/start", post(api::start_torrent))
        .route("/api/torrents/{hash}/stop", post(api::stop_torrent))
        .route("/api/events", get(api::events))
        .route("/api/files/{id}/detach", post(api::detach_paths))
        .route("/api/files/{id}/pause", post(api::pause_file))
        .route("/api/files/{id}/resume", post(api::resume_file))
        .route(
            "/api/files/{id}",
            get(api::file_detail).delete(api::unregister_file),
        )
        .route("/api/downloads/{id}/cancel", post(api::cancel_download))
        .route(
            "/api/torrents/{hash}/files/{id}/detach",
            post(api::detach_file_from_torrent),
        )
        .route(
            "/api/torrents/{hash}/files/download",
            post(api::download_torrent_files),
        )
        .route(
            "/api/torrents/{hash}/files/{index}/download",
            post(api::download_torrent_file),
        )
        .fallback(assets::asset)
        .layer(Extension(scans))
        .layer(Extension(uploads::Uploads::default()))
        .with_state(state)
}

#[cfg(test)]
mod tests;
