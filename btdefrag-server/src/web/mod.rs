mod api;
mod assets;
pub mod events;
mod layout;
mod pages;

use std::sync::Arc;

use axum::routing::{delete, get, post};
use axum::Router;
use tokio::sync::mpsc;

use crate::db::own::OwnDb;
use crate::swarm::commands::Command;
use crate::swarm::download_coordinator::DownloadCoordinator;

use self::events::EventTx;

#[derive(Clone)]
pub struct AppState {
    pub db: OwnDb,
    pub events: EventTx,
    pub command_tx: Option<mpsc::Sender<Command>>,
    pub download_coordinator: Option<Arc<tokio::sync::Mutex<DownloadCoordinator>>>,
}

pub fn routes(state: AppState) -> Router {
    Router::new()
        .route("/", get(pages::dashboard))
        .route("/assets/{name}", get(assets::serve))
        .route("/api/stats", get(api::stats))
        .route("/api/torrents", get(api::torrents))
        .route("/api/files", get(api::files))
        .route("/torrents/{hash}", get(pages::torrent_detail))
        .route("/api/files/{id}/detach", post(api::detach_paths))
        .route("/api/files/{id}", delete(api::unregister_file))
        .route(
            "/api/torrents/{hash}/files/{id}/detach",
            post(api::detach_file_from_torrent),
        )
        .route(
            "/api/torrents/{hash}/files/{index}/download",
            post(api::download_torrent_file),
        )
        .with_state(state)
}
