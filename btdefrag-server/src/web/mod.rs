mod api;
mod assets;
mod layout;
mod pages;

use axum::routing::get;
use axum::Router;

use crate::db::own::OwnDb;

#[derive(Clone)]
pub struct AppState {
    pub db: OwnDb,
}

pub fn routes(state: AppState) -> Router {
    Router::new()
        .route("/", get(pages::dashboard))
        .route("/assets/{name}", get(assets::serve))
        .route("/api/stats", get(api::stats))
        .route("/api/torrents", get(api::torrents))
        .route("/api/files", get(api::files))
        .with_state(state)
}
