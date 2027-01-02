//! Register each HTTP operation and describe it from the same Axum handler.
use aide::OperationOutput;
use aide::axum::ApiRouter;
use aide::axum::routing::{delete_with, get_with, post_with};
use aide::generate::GenContext;
use aide::openapi::{Info, MediaType, OpenApi, Operation, Response, SchemaObject};
use aide::transform::{TransformOperation, TransformResponse};
use axum::extract::DefaultBodyLimit;
use axum::http::{HeaderValue, header};
use axum::routing::get;
use axum::{Json, Router};
use btdefrag_web_types::{
    ActionOutcome, AddMagnetOutcome, MAX_TORRENT_UPLOAD_BYTES, UploadTorrentOutcome,
};
use bytes::Bytes;
use schemars::{generate::SchemaSettings, json_schema};

use super::{AppState, api};

pub(super) async fn advertise(mut response: axum::response::Response) -> axum::response::Response {
    response.headers_mut().append(
        header::LINK,
        HeaderValue::from_static(
            r#"</api/openapi.json>; rel="service-desc"; type="application/json""#,
        ),
    );
    response
}

pub(super) fn routes() -> Router<AppState> {
    // OpenAPI 3.1 uses JSON Schema 2020-12, including prefixItems for tuple rows.
    aide::generate::in_context(|ctx| {
        ctx.schema = SchemaSettings::draft2020_12()
            .with(|settings| settings.definitions_path = "/components/schemas".into())
            .into_generator();
    });
    let mut spec = OpenApi {
        info: Info {
            title: "btdefrag web API".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            description: Some(
                "The web UI and API share this listener. No authentication is required. \
                 Paths on disk refer to the server. Browse files by SHA-256 and use their \
                 numeric IDs for changes. Subscribe to /api/events to refresh snapshots."
                    .into(),
            ),
            ..Info::default()
        },
        ..OpenApi::default()
    };
    let router = library()
        .merge(scans())
        .merge(torrents())
        .merge(settings())
        .finish_api(&mut spec);
    let body = Bytes::from(serde_json::to_vec(&spec).expect("serializable OpenAPI document"));
    let document = get(move || async move {
        (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            body,
        )
    });
    router
        .route("/api", document.clone())
        .route("/api/openapi.json", document.clone())
        .route("/openapi.json", document)
}

impl OperationOutput for api::ApiError {
    type Inner = ActionOutcome;

    fn inferred_responses(
        ctx: &mut GenContext,
        op: &mut Operation,
    ) -> Vec<(Option<u16>, Response)> {
        let mut response =
            Json::<ActionOutcome>::operation_response(ctx, op).expect("JSON response schema");
        let _ = failure(TransformResponse::<ActionOutcome>::new(&mut response));
        vec![(None, response)]
    }
}

fn text() -> MediaType {
    MediaType {
        schema: Some(SchemaObject {
            json_schema: json_schema!({ "type": "string" }),
            example: None,
            external_docs: None,
        }),
        ..MediaType::default()
    }
}

fn failure<T>(mut response: TransformResponse<T>) -> TransformResponse<T> {
    response.inner().content.insert("text/plain".into(), text());
    response.description(
        "The request failed (ok=false). Invalid parameters or request bodies can return plain text.",
    )
}

fn conflict(op: TransformOperation) -> TransformOperation {
    op.response_with::<409, Json<ActionOutcome>, _>(|res| {
        res.description("The state has changed or the operation conflicts with current work.")
    })
}

fn download(op: TransformOperation) -> TransformOperation {
    op.response_with::<409, Json<api::ErrorBody>, _>(|res| {
        res.description(
            "Conflicting paths or stale selection. For a stale selection, omit the entries listed \
             in unavailable_indices and retry.",
        )
    })
}

fn upload(mut op: TransformOperation) -> TransformOperation {
    let body = op
        .inner_mut()
        .request_body
        .as_mut()
        .and_then(|body| body.as_item_mut())
        .expect("Bytes has an inline request body");
    body.description = Some(format!(
        "Raw .torrent file, up to {MAX_TORRENT_UPLOAD_BYTES} bytes."
    ));
    body.content["application/octet-stream"].schema = Some(SchemaObject {
        json_schema: json_schema!({
            "type": "string",
            "format": "binary",
            "minLength": 1,
            "maxLength": MAX_TORRENT_UPLOAD_BYTES
        }),
        example: None,
        external_docs: None,
    });
    op.id("upload_torrent")
        .summary("Import a .torrent file and match it against the library")
        .response_with::<200, Json<UploadTorrentOutcome>, _>(|res| {
            res.description("Matching finished.")
        })
        .response_with::<202, Json<UploadTorrentOutcome>, _>(|res| {
            res.description("Matching queued.")
        })
        .response_with::<413, String, _>(|res| res.description("Upload exceeds the byte limit."))
        .default_response_with::<Json<UploadTorrentOutcome>, _>(failure)
}

fn events(op: TransformOperation) -> TransformOperation {
    op.id("events")
        .summary("Subscribe to server-sent invalidations")
        .response_with::<200, String, _>(|mut res| {
            res.inner().content.clear();
            res.inner()
                .content
                .insert("text/event-stream".into(), text());
            res.example(api::DATA_CHANGED_EVENT).description(
                "Refetch the current view on data_changed and /api/scans/status on scan_progress. \
                 Each event carries {}.",
            )
        })
        .default_response::<String>()
}

fn library() -> ApiRouter<AppState> {
    ApiRouter::new()
        .api_route(
            "/api/browse",
            get_with(api::browse, |op| {
                op.id("browse")
                    .summary("Search the library and page through a selection")
                    .description("Use each list's previous and next cursors with the same filters.")
            }),
        )
        .api_route(
            "/api/activity",
            get_with(api::activity, |op| {
                op.id("activity").summary(
                    "Read transfers, imports, scan progress and the default download directory",
                )
            }),
        )
        .api_route("/api/events", get_with(api::events, events))
        .api_route(
            "/api/dashboard",
            get_with(api::dashboard, |op| {
                op.id("dashboard")
                    .summary("Read library totals, matched files, torrents and transfers")
            }),
        )
        .api_route(
            "/api/library",
            get_with(api::library, |op| {
                op.id("library")
                    .summary("List folders and files using at most one cursor")
            }),
        )
        .api_route(
            "/api/files/{id}",
            get_with(api::file_detail, |op| {
                op.id("file_detail")
                    .summary("Inspect locations and sources by file SHA-256")
            })
            .delete_with(api::unregister_file, |op| {
                op.id("unregister_file")
                    .summary("Unregister a file by numeric ID and keep its data on disk")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/files/{id}/pause",
            post_with(api::pause_file, |op| {
                op.id("pause_file")
                    .summary("Pause sharing a file across torrents by file ID")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/files/{id}/resume",
            post_with(api::resume_file, |op| {
                op.id("resume_file")
                    .summary("Recheck and resume a managed file by file ID")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/files/{id}/detach",
            post_with(api::detach_paths, |op| {
                op.id("detach_paths")
                    .summary("Detach all paths of a file from every torrent by file ID")
                    .with(conflict)
            }),
        )
}

fn scans() -> ApiRouter<AppState> {
    ApiRouter::new()
        .api_route(
            "/api/scan",
            post_with(api::scan_directory, |op| {
                op.id("scan_directory")
                    .summary("Start scanning a directory on the server")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/scans",
            get_with(api::scans, |op| {
                op.id("scans")
                    .summary("List unfinished scan checkpoints and their leases")
            }),
        )
        .api_route(
            "/api/scans/status",
            get_with(api::scan_status, |op| {
                op.id("scan_status")
                    .summary("Read the current scan status or null if unavailable")
            }),
        )
        .api_route(
            "/api/scans/{id}/pause",
            post_with(api::pause_scan, |op| {
                op.id("pause_scan")
                    .summary("Pause the active scan by run ID and keep its checkpoint")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/scans/{id}/cancel",
            post_with(api::cancel_scan, |op| {
                op.id("cancel_scan")
                    .summary("Discard a scan checkpoint by run ID and keep registered files")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/scans/{id}/resume",
            post_with(api::resume_scan, |op| {
                op.id("resume_scan")
                    .summary("Resume a saved scan by run ID")
                    .with(conflict)
            }),
        )
}

fn torrents() -> ApiRouter<AppState> {
    ApiRouter::new()
        .api_route(
            "/api/torrents/magnet",
            post_with(api::add_magnet, |op| {
                op.id("add_magnet")
                    .summary("Submit a magnet URI for metadata resolution")
                    .default_response_with::<Json<AddMagnetOutcome>, _>(failure)
            }),
        )
        .api_route(
            "/api/magnets/{hash}",
            delete_with(api::cancel_magnet, |op| {
                op.id("cancel_magnet")
                    .summary("Cancel a pending magnet")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/torrents/upload",
            post_with(api::upload_torrent, upload)
                .layer(DefaultBodyLimit::max(MAX_TORRENT_UPLOAD_BYTES)),
        )
        .api_route(
            "/api/torrents/{hash}",
            get_with(api::torrent_detail, |op| {
                op.id("torrent_detail")
                    .summary("Inspect a torrent or resolving magnet by info hash")
            }),
        )
        .api_route(
            "/api/torrents/{hash}/swarm",
            get_with(api::torrent_swarm, |op| {
                op.id("torrent_swarm").summary(
                    "Read live peers, tracker counts and saved torrent history, or null for an inactive swarm",
                )
            }),
        )
        .api_route(
            "/api/torrents/{hash}/start",
            post_with(api::start_torrent, |op| {
                op.id("start_torrent")
                    .summary("Start seeding this torrent independently of downloads")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/torrents/{hash}/stop",
            post_with(api::stop_torrent, |op| {
                op.id("stop_torrent")
                    .summary("Stop seeding this torrent while other views keep sharing")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/torrents/{hash}/files/{id}/detach",
            post_with(api::detach_file_from_torrent, |op| {
                op.id("detach_file_from_torrent")
                    .summary("Detach a managed file from one torrent")
                    .with(conflict)
            }),
        )
        .api_route(
            "/api/torrents/{hash}/files/download",
            post_with(api::download_torrent_files, |op| {
                op.id("download_torrent_files")
                    .summary("Queue selected torrent entries together")
                    .description("Supply file_indices, prefixes or both. Each prefix selects available files recursively. A more specific folder overrides its parent, and explicit file choices take precedence.")
                    .with(download)
            }),
        )
        .api_route(
            "/api/torrents/{hash}/files/{index}/download",
            post_with(api::download_torrent_file, |op| {
                op.id("download_torrent_file")
                    .summary("Download one torrent entry by its original index")
                    .with(download)
            }),
        )
        .api_route(
            "/api/downloads/{id}/cancel",
            post_with(api::cancel_download, |op| {
                op.id("cancel_download")
                    .summary("Cancel an active transfer by download ID")
            }),
        )
}

fn settings() -> ApiRouter<AppState> {
    ApiRouter::new()
        .api_route(
            "/api/settings/trackers",
            get_with(api::tracker_list_settings, |op| {
                op.id("tracker_list_settings")
                    .summary("Read public tracker lists, sources and refresh status")
            })
            .put_with(api::update_tracker_list_settings, |op| {
                op.id("update_tracker_list_settings")
                    .summary("Replace and refresh public tracker list URLs")
            }),
        )
        .api_route(
            "/api/settings/trackers/refresh",
            post_with(api::refresh_tracker_lists, |op| {
                op.id("refresh_tracker_lists")
                    .summary("Refresh configured public tracker lists")
            }),
        )
}
