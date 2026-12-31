mod api;
mod assets;
pub mod events;
mod openapi;
mod scan;
mod uploads;

use std::path::PathBuf;
use std::sync::Arc;

use axum::routing::get;
use axum::{Extension, Router};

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
        .merge(openapi::routes())
        .route_layer(axum::middleware::map_response(openapi::advertise))
        .fallback(assets::asset)
        .layer(Extension(scans))
        .layer(Extension(uploads::Uploads::default()))
        .with_state(state)
}

#[cfg(test)]
mod tests;
