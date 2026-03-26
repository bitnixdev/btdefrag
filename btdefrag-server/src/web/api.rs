use axum::body::Body;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::Response;
use bluth::datastar::{PatchElements, PatchMode};
use bytes::Bytes;
use http_body_util::StreamBody;
use hyper::body::Frame;
use std::convert::Infallible;

use crate::web::AppState;

use super::pages::dashboard::{format_bytes, state_badge};

fn sse_response(stream: impl futures::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send + 'static) -> Response {
    let body = StreamBody::new(stream);
    let body = Body::new(body);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(body)
        .unwrap()
}

pub async fn stats(State(state): State<AppState>) -> Response {
    let db = state.db.clone();

    let stream = async_stream::stream! {
        let file_count = db.count_managed_files().await.unwrap_or(0);
        let torrent_count = db.count_tracked_torrents().await.unwrap_or(0);
        let seeding_count = db.get_seeding_torrents().await.map(|t| t.len()).unwrap_or(0);

        let html = format!(
            r#"<div class="bg-gray-900 rounded-lg p-4"><div class="text-2xl font-bold text-white">{}</div><div class="text-sm text-gray-400">managed files</div></div><div class="bg-gray-900 rounded-lg p-4"><div class="text-2xl font-bold text-white">{}</div><div class="text-sm text-gray-400">tracked torrents</div></div><div class="bg-gray-900 rounded-lg p-4"><div class="text-2xl font-bold text-white">{}</div><div class="text-sm text-gray-400">seeding</div></div>"#,
            file_count, torrent_count, seeding_count
        );

        let patch = PatchElements::new(vec![html])
            .selector("#stats")
            .mode(PatchMode::Inner);

        yield Ok::<_, Infallible>(Frame::data(Bytes::from(patch.to_string())));
    };

    sse_response(stream)
}

pub async fn torrents(State(state): State<AppState>) -> Response {
    let db = state.db.clone();

    let stream = async_stream::stream! {
        let all_torrents = db.get_all_torrents().await.unwrap_or_default();

        let mut rows_html = String::new();
        for torrent in &all_torrents {
            let (have, total) = db.count_have_pieces(&torrent.info_hash).await.unwrap_or((0, 0));
            let badge = state_badge(&torrent.state);
            let uploaded = format_bytes(torrent.uploaded);
            let pieces = format!("{}/{}", have, total);

            rows_html.push_str(&format!(
                r#"<tr class="border-b border-gray-800/50 hover:bg-gray-800/30"><td class="px-4 py-3 font-medium text-white">{}</td><td class="px-4 py-3">{}</td><td class="px-4 py-3 font-mono text-xs">{}</td><td class="px-4 py-3">{}</td><td class="px-4 py-3">{}</td></tr>"#,
                html_escape(&torrent.name),
                badge,
                pieces,
                uploaded,
                torrent.peer_count,
            ));
        }

        if all_torrents.is_empty() {
            rows_html = r#"<tr><td class="px-4 py-8 text-center text-gray-500" colspan="5">No torrents tracked</td></tr>"#.to_string();
        }

        let patch = PatchElements::new(vec![rows_html])
            .selector("#torrents-body")
            .mode(PatchMode::Inner);

        yield Ok::<_, Infallible>(Frame::data(Bytes::from(patch.to_string())));
    };

    sse_response(stream)
}

pub async fn files(State(state): State<AppState>) -> Response {
    let db = state.db.clone();

    let stream = async_stream::stream! {
        let managed_files = db.list_managed_files().await.unwrap_or_default();

        let mut rows_html = String::new();
        for (file, locations) in &managed_files {
            let paths: Vec<&str> = locations.iter().map(|l| l.path.as_str()).collect();
            let paths_display = if paths.is_empty() {
                "<span class=\"text-gray-500\">none</span>".to_string()
            } else {
                paths
                    .iter()
                    .map(|p| format!("<div class=\"truncate max-w-xs\" title=\"{}\">{}</div>", html_escape(p), html_escape(p)))
                    .collect::<Vec<_>>()
                    .join("")
            };

            let torrent_info = db.get_file_torrent_info(file.id).await.unwrap_or_default();
            let torrent_count = torrent_info.len();
            let torrent_display = if torrent_count == 0 {
                "<span class=\"text-gray-500\">none</span>".to_string()
            } else {
                format!("{} torrent{}", torrent_count, if torrent_count == 1 { "" } else { "s" })
            };

            rows_html.push_str(&format!(
                r#"<tr class="border-b border-gray-800/50 hover:bg-gray-800/30"><td class="px-4 py-3 font-mono text-xs">{}</td><td class="px-4 py-3">{}</td><td class="px-4 py-3 text-xs">{}</td><td class="px-4 py-3">{}</td></tr>"#,
                file.id,
                format_bytes(file.size),
                paths_display,
                torrent_display,
            ));
        }

        if managed_files.is_empty() {
            rows_html = r#"<tr><td class="px-4 py-8 text-center text-gray-500" colspan="4">No managed files</td></tr>"#.to_string();
        }

        let patch = PatchElements::new(vec![rows_html])
            .selector("#files-body")
            .mode(PatchMode::Inner);

        yield Ok::<_, Infallible>(Frame::data(Bytes::from(patch.to_string())));
    };

    sse_response(stream)
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
