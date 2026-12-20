use btdefrag_web_types::{ActionOutcome, DashboardSnapshot, TorrentDetailSnapshot};
use js_sys::futures::{JsFuture, spawn_local};
use serde::de::DeserializeOwned;
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;
use web_sys::{Event, EventSource, Headers, RequestInit, Response};

use crate::backend::{
    Backend, BackendError, BackendReply, BackendSink, EventSink, EventSubscription,
};
use crate::domain::{
    ActionKind, DashboardViewData, InfoHashHex, TorrentDetailViewData, parse_http_error_message,
};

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
        self.source.close();
    }
}

async fn request_json<T: DeserializeOwned>(method: &str, url: &str) -> Result<T, BackendError> {
    let window =
        web_sys::window().ok_or_else(|| BackendError::Network("no browser window".to_owned()))?;
    let headers = Headers::new().map_err(|err| BackendError::Network(format!("{err:?}")))?;
    headers
        .set("Accept", "application/json")
        .map_err(|err| BackendError::Network(format!("{err:?}")))?;

    let init = RequestInit::new();
    init.set_method(method);
    init.set_headers_headers(&headers);

    let promise = window.fetch_with_str_and_init(url, &init);
    let response: Response = JsFuture::from(promise)
        .await
        .map_err(|err| BackendError::Network(format!("{err:?}")))?
        .dyn_into()
        .map_err(|_| BackendError::Network("unexpected fetch response".to_owned()))?;

    let status = response.status();
    let text_promise = response
        .text()
        .map_err(|err| BackendError::Network(format!("{err:?}")))?;
    let body = JsFuture::from(text_promise)
        .await
        .map_err(|err| BackendError::Network(format!("{err:?}")))?
        .as_string()
        .ok_or_else(|| BackendError::Decode("non-string response body".to_owned()))?;

    if !response.ok() {
        let message = parse_http_error_message(status, &body);
        return Err(BackendError::from_status(status, message));
    }

    serde_json::from_str(&body).map_err(|err| BackendError::Decode(err.to_string()))
}

impl Backend for HttpBackend {
    fn fetch_dashboard(&self, epoch: u64, initial: bool, reply: BackendSink) {
        spawn_local(async move {
            let result = request_json::<DashboardSnapshot>("GET", "/api/dashboard")
                .await
                .map(DashboardViewData::from_wire);
            reply(BackendReply::Dashboard {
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

    fn execute_action(&self, action: ActionKind, action_id: u64, reply: BackendSink) {
        let key = action.key();
        let (method, url) = action.method_and_path();
        spawn_local(async move {
            let result = request_json::<ActionOutcome>(method, &url).await;
            reply(BackendReply::Action {
                key,
                action_id,
                result,
            });
        });
    }

    fn subscribe_events(&self, sink: EventSink) -> Option<Box<dyn EventSubscription>> {
        let source = EventSource::new("/api/events").ok()?;

        let data_sink = sink.clone();
        let on_data_changed = Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
            data_sink();
        });
        let open_sink = sink;
        let on_open = Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
            open_sink();
        });

        let _ = source.add_event_listener_with_callback(
            "data_changed",
            on_data_changed.as_ref().unchecked_ref(),
        );
        let _ = source.add_event_listener_with_callback("open", on_open.as_ref().unchecked_ref());

        Some(Box::new(SseSubscription {
            source,
            on_data_changed,
            on_open,
        }))
    }
}
