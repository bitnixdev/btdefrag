use std::cell::RefCell;

use btdefrag_web_types::{
    ActionOutcome, ActivitySnapshot, AddMagnetOutcome, AddMagnetRequest, DownloadFilesRequest,
    ScanDirectoryRequest, TorrentDetailSnapshot, TrackerListSettingsOutcome,
    TrackerListSettingsSnapshot, UpdateTrackerListSettingsRequest, UploadTorrentOutcome,
};
use js_sys::Uint8Array;
use js_sys::futures::{JsFuture, spawn_local};
use serde::de::DeserializeOwned;
use wasm_bindgen::closure::Closure;
use wasm_bindgen::{JsCast, JsValue};
use web_sys::{
    Event, EventSource, File, Headers, HtmlElement, HtmlInputElement, RequestInit, Response,
};

use crate::backend::{
    Backend, BackendError, BackendReply, BackendSink, EventSink, EventSubscription, FilePickSink,
    Invalidation,
};
use crate::domain::{
    ActionKind, ActivityViewData, InfoHashHex, TorrentDetailViewData, TrackerListSettingsViewData,
    parse_http_error_message,
};

struct ActiveFilePicker {
    input: HtmlInputElement,
    _on_change: Closure<dyn FnMut(Event)>,
}

impl Drop for ActiveFilePicker {
    fn drop(&mut self) {
        self.input.remove();
    }
}

thread_local! {
    static ACTIVE_PICKER: RefCell<Option<ActiveFilePicker>> = const { RefCell::new(None) };
}

/// Browser `fetch` + `EventSource` implementation of `Backend`.
#[derive(Default)]
pub struct HttpBackend;

impl HttpBackend {
    pub fn new() -> Self {
        Self
    }
}

/// Owns a browser `EventSource` and its named listeners, closing cleanly on drop.
struct SseSubscription {
    source: EventSource,
    on_data_changed: Closure<dyn FnMut(Event)>,
    on_scan: Closure<dyn FnMut(Event)>,
    on_open: Closure<dyn FnMut(Event)>,
}

impl EventSubscription for SseSubscription {}

impl Drop for SseSubscription {
    fn drop(&mut self) {
        let _ = self.source.remove_event_listener_with_callback(
            "data_changed",
            self.on_data_changed.as_ref().unchecked_ref(),
        );
        let _ = self
            .source
            .remove_event_listener_with_callback("open", self.on_open.as_ref().unchecked_ref());
        let _ = self.source.remove_event_listener_with_callback(
            "scan_progress",
            self.on_scan.as_ref().unchecked_ref(),
        );
        self.source.close();
    }
}

// Debug formatting a JS exception includes the entire WASM stack. Keep
// diagnostics in the browser and show the exception's message in the UI.
fn browser_message(err: JsValue) -> String {
    err.dyn_ref::<js_sys::Error>()
        .map(|error| String::from(error.message()))
        .or_else(|| err.as_string())
        .filter(|message| !message.trim().is_empty())
        .unwrap_or_else(|| "The browser could not complete the request.".to_owned())
}

fn network_error(err: JsValue) -> BackendError {
    BackendError::Network(browser_message(err))
}

async fn request_json<T: DeserializeOwned>(method: &str, url: &str) -> Result<T, BackendError> {
    request_json_with_body(method, url, None, None).await
}

async fn request_json_with_body<T: DeserializeOwned>(
    method: &str,
    url: &str,
    content_type: Option<&str>,
    body: Option<&JsValue>,
) -> Result<T, BackendError> {
    let window =
        web_sys::window().ok_or_else(|| BackendError::Network("no browser window".to_owned()))?;
    let headers = Headers::new().map_err(network_error)?;
    headers
        .set("Accept", "application/json")
        .map_err(network_error)?;
    if let Some(ct) = content_type {
        headers.set("Content-Type", ct).map_err(network_error)?;
    }

    let init = RequestInit::new();
    init.set_method(method);
    init.set_headers(&headers);
    if let Some(payload) = body {
        init.set_body(payload);
    }

    let promise = window.fetch_with_str_and_init(url, &init);
    let response: Response = JsFuture::from(promise)
        .await
        .map_err(|_| {
            BackendError::Network("Couldn’t reach btdefrag. Check your connection.".into())
        })?
        .dyn_into()
        .map_err(|_| BackendError::Network("unexpected fetch response".to_owned()))?;

    let status = response.status();
    let text_promise = response.text().map_err(network_error)?;
    let body_text = JsFuture::from(text_promise)
        .await
        .map_err(network_error)?
        .as_string()
        .ok_or_else(|| BackendError::Decode("non-string response body".to_owned()))?;

    if !response.ok() {
        let message = parse_http_error_message(status, &body_text);
        return Err(BackendError::from_status(status, message));
    }

    serde_json::from_str(&body_text).map_err(|err| BackendError::Decode(err.to_string()))
}

async fn read_browser_file(file: File) -> Result<(String, Vec<u8>), String> {
    let name = file.name();
    let buf = JsFuture::from(file.array_buffer())
        .await
        .map_err(|err| format!("Couldn’t read {name}. {}", browser_message(err)))?;
    let bytes = Uint8Array::new(&buf).to_vec();
    Ok((name, bytes))
}

/// Opens an ephemeral `<input type="file" accept=".torrent">` and delivers `(expected_gen, filename, bytes)`.
pub fn pick_torrent_file(expected_gen: u64, sink: FilePickSink) {
    let Some(document) = web_sys::window().and_then(|w| w.document()) else {
        sink(expected_gen, Err("no browser document".to_owned()));
        return;
    };
    let Some(body) = document.body() else {
        sink(expected_gen, Err("no document body".to_owned()));
        return;
    };
    let Ok(el) = document.create_element("input") else {
        sink(expected_gen, Err("failed to create file input".to_owned()));
        return;
    };
    let Ok(input) = el.dyn_into::<HtmlInputElement>() else {
        sink(expected_gen, Err("unexpected input element".to_owned()));
        return;
    };
    input.set_type("file");
    input.set_accept(".torrent");
    if let Some(html_el) = input.dyn_ref::<HtmlElement>() {
        let _ = html_el.style().set_property("display", "none");
    }

    let input_for_cb = input.clone();
    let on_change = Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
        let file = input_for_cb.files().and_then(|list| list.get(0));
        input_for_cb.remove();
        let sink = sink.clone();
        spawn_local(async move {
            ACTIVE_PICKER.with(|slot| {
                slot.borrow_mut().take();
            });
            if let Some(file) = file {
                sink(expected_gen, read_browser_file(file).await);
            }
        });
    });

    if input
        .add_event_listener_with_callback("change", on_change.as_ref().unchecked_ref())
        .is_err()
    {
        return;
    }

    let _ = body.append_child(&input);
    ACTIVE_PICKER.with(|slot| {
        *slot.borrow_mut() = Some(ActiveFilePicker {
            input: input.clone(),
            _on_change: on_change,
        });
    });
    input.click();
}

impl Backend for HttpBackend {
    fn fetch_scan(&self, epoch: u64, reply: BackendSink) {
        spawn_local(async move {
            let result = request_json("GET", "/api/scans/status").await;
            reply(BackendReply::Scan { epoch, result });
        });
    }
    fn fetch_library(
        &self,
        query: btdefrag_web_types::BrowseQuery,
        scan_after: Option<i64>,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    ) {
        spawn_local(async move {
            let path = crate::domain::Route::scan_window(
                crate::domain::Route::library_path("/api/browse", &query),
                scan_after,
            );
            let result = request_json::<btdefrag_web_types::BrowsePage>("GET", &path)
                .await
                .map(std::sync::Arc::new);
            reply(BackendReply::Library {
                epoch,
                initial,
                result,
            });
        });
    }
    fn fetch_activity(
        &self,
        scan_after: Option<i64>,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    ) {
        spawn_local(async move {
            let path = crate::domain::Route::scan_window("/api/activity".into(), scan_after);
            let result = request_json::<ActivitySnapshot>("GET", &path)
                .await
                .map(ActivityViewData::from_wire);
            reply(BackendReply::Activity {
                epoch,
                initial,
                result,
            });
        });
    }

    fn fetch_file(
        &self,
        hash: crate::domain::FileHash,
        epoch: u64,
        initial: bool,
        reply: BackendSink,
    ) {
        spawn_local(async move {
            let result =
                request_json::<btdefrag_web_types::FileDetailSnapshot>("GET", &hash.api_path())
                    .await
                    .map(|data| std::sync::Arc::new(crate::domain::FileViewData::from(data)));
            reply(BackendReply::File {
                epoch,
                initial,
                result,
            });
        });
    }

    fn fetch_torrent(&self, hash: InfoHashHex, epoch: u64, initial: bool, reply: BackendSink) {
        let url = hash.api_path();
        spawn_local(async move {
            let result = request_json::<TorrentDetailSnapshot>("GET", &url)
                .await
                .map(TorrentDetailViewData::from_wire);
            reply(BackendReply::Torrent {
                epoch,
                initial,
                result,
            });
        });
    }

    fn fetch_tracker_settings(&self, epoch: u64, initial: bool, reply: BackendSink) {
        spawn_local(async move {
            let result =
                request_json::<TrackerListSettingsSnapshot>("GET", "/api/settings/trackers")
                    .await
                    .map(TrackerListSettingsViewData::from_wire);
            reply(BackendReply::TrackerSettings {
                epoch,
                initial,
                result,
            });
        });
    }

    fn execute_action(&self, action: ActionKind, action_id: u64, reply: BackendSink) {
        let key = action.key();
        let (method, url) = action.method_and_path();
        match action {
            ActionKind::AddMagnet {
                uri,
                data_directory,
            } => {
                spawn_local(async move {
                    let payload = AddMagnetRequest {
                        uri,
                        data_directory,
                    };
                    let (result, info_hash) = match serde_json::to_string(&payload) {
                        Ok(json) => {
                            let body = JsValue::from_str(&json);
                            match request_json_with_body::<AddMagnetOutcome>(
                                method,
                                &url,
                                Some("application/json"),
                                Some(&body),
                            )
                            .await
                            {
                                Ok(out) => {
                                    let hash =
                                        out.info_hash.as_deref().and_then(InfoHashHex::parse);
                                    (
                                        Ok(ActionOutcome {
                                            ok: out.ok,
                                            message: out.message,
                                        }),
                                        hash,
                                    )
                                }
                                Err(err) => (Err(err), None),
                            }
                        }
                        Err(err) => (Err(BackendError::Decode(err.to_string())), None),
                    };
                    reply(BackendReply::MagnetAdded {
                        key,
                        action_id,
                        result,
                        info_hash,
                    });
                });
            }
            ActionKind::UploadTorrent { bytes, .. } => {
                spawn_local(async move {
                    let array = Uint8Array::from(bytes.as_slice());
                    let body: JsValue = array.into();
                    let outcome = request_json_with_body::<UploadTorrentOutcome>(
                        method,
                        &url,
                        Some("application/octet-stream"),
                        Some(&body),
                    )
                    .await;
                    let (result, info_hash) = match outcome {
                        Ok(out) => {
                            let hash = out.info_hash.as_deref().and_then(InfoHashHex::parse);
                            (
                                Ok(ActionOutcome {
                                    ok: out.ok,
                                    message: out.message,
                                }),
                                hash,
                            )
                        }
                        Err(err) => (Err(err), None),
                    };
                    reply(BackendReply::TorrentUploaded {
                        key,
                        action_id,
                        result,
                        info_hash,
                    });
                });
            }
            ActionKind::SaveTrackerListUrls(urls) => {
                spawn_local(async move {
                    let payload = UpdateTrackerListSettingsRequest { urls };
                    let result = match serde_json::to_string(&payload) {
                        Ok(json) => {
                            let body = JsValue::from_str(&json);
                            request_json_with_body::<TrackerListSettingsOutcome>(
                                method,
                                &url,
                                Some("application/json"),
                                Some(&body),
                            )
                            .await
                            .map(|out| {
                                (
                                    ActionOutcome {
                                        ok: out.ok,
                                        message: out.message,
                                    },
                                    TrackerListSettingsViewData::from_wire(out.settings),
                                )
                            })
                        }
                        Err(err) => Err(BackendError::Decode(err.to_string())),
                    };
                    reply(BackendReply::TrackerSettingsUpdated {
                        key,
                        action_id,
                        result,
                    });
                });
            }
            ActionKind::RefreshTrackerLists => {
                spawn_local(async move {
                    let result = request_json::<TrackerListSettingsOutcome>(method, &url)
                        .await
                        .map(|out| {
                            (
                                ActionOutcome {
                                    ok: out.ok,
                                    message: out.message,
                                },
                                TrackerListSettingsViewData::from_wire(out.settings),
                            )
                        });
                    reply(BackendReply::TrackerSettingsUpdated {
                        key,
                        action_id,
                        result,
                    });
                });
            }
            other => {
                let payload = match other {
                    ActionKind::ScanDirectory {
                        path,
                        include_dotfiles,
                    } => Some(serde_json::to_string(&ScanDirectoryRequest {
                        path,
                        include_dotfiles,
                    })),
                    ActionKind::DownloadFiles { file_indices, .. } => {
                        Some(serde_json::to_string(&DownloadFilesRequest {
                            file_indices,
                        }))
                    }
                    _ => None,
                };
                spawn_local(async move {
                    let result = match payload {
                        Some(Ok(json)) => {
                            let body = JsValue::from_str(&json);
                            request_json_with_body::<ActionOutcome>(
                                method,
                                &url,
                                Some("application/json"),
                                Some(&body),
                            )
                            .await
                        }
                        Some(Err(err)) => Err(BackendError::Decode(err.to_string())),
                        None => request_json::<ActionOutcome>(method, &url).await,
                    };
                    reply(BackendReply::Action {
                        key,
                        action_id,
                        result,
                    });
                });
            }
        }
    }

    fn subscribe_events(&self, sink: EventSink) -> Option<Box<dyn EventSubscription>> {
        let source = EventSource::new("/api/events?scan_progress=true").ok()?;
        let scan_sink = sink.clone();
        let on_scan =
            Closure::<dyn FnMut(Event)>::new(move |_ev: Event| scan_sink(Invalidation::Scan));
        let _ = source
            .add_event_listener_with_callback("scan_progress", on_scan.as_ref().unchecked_ref());

        let data_sink = sink.clone();
        let on_data_changed = Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
            data_sink(Invalidation::Page);
        });
        let open_sink = sink;
        let on_open = Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
            open_sink(Invalidation::Page);
        });

        let _ = source.add_event_listener_with_callback(
            "data_changed",
            on_data_changed.as_ref().unchecked_ref(),
        );
        let _ = source.add_event_listener_with_callback("open", on_open.as_ref().unchecked_ref());

        Some(Box::new(SseSubscription {
            source,
            on_data_changed,
            on_scan,
            on_open,
        }))
    }

    fn pick_torrent_file(&self, expected_gen: u64, sink: FilePickSink) {
        pick_torrent_file(expected_gen, sink);
    }
}
