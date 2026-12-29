#![forbid(unsafe_code)]

pub mod backend;
pub mod domain;
#[cfg(target_arch = "wasm32")]
mod http_backend;
#[cfg(feature = "design-preview")]
mod preview;
pub mod state;
mod style;
pub mod views;

use std::cell::RefCell;
use std::sync::Arc;

use rune::{App, AppSpec, Cx, El, Tx};
use rune_kit_core::Kit;

use crate::backend::{Backend, BackendSink, EventSink, EventSubscription, FilePickSink};
use crate::domain::Route;
use crate::state::UiState;
use crate::views::{
    ActivityView, NotFoundView, PageShell, SettingsView, TorrentDetailView, View, WithToast,
};

thread_local! {
    /// Holds the active SSE `EventSubscription` separately from immutable `Arc` snapshots
    /// and `UiState` so non-`Send` browser closures drop cleanly on window close.
    static EVENT_SUBSCRIPTION: RefCell<Option<Box<dyn EventSubscription>>> = const { RefCell::new(None) };
}

fn store_event_subscription(sub: Option<Box<dyn EventSubscription>>) {
    EVENT_SUBSCRIPTION.with(|slot| {
        *slot.borrow_mut() = sub;
    });
}

fn clear_event_subscription() {
    EVENT_SUBSCRIPTION.with(|slot| {
        slot.borrow_mut().take();
    });
}

pub fn build_app() -> App<UiState> {
    #[cfg(target_arch = "wasm32")]
    let backend: Arc<dyn Backend> = Arc::new(http_backend::HttpBackend::new());
    #[cfg(not(target_arch = "wasm32"))]
    let backend: Arc<dyn Backend> = Arc::new(backend::IdleBackend);

    let initial_route = initial_route();
    build_app_with_backend(backend, initial_route)
}

fn initial_route() -> Route {
    #[cfg(target_arch = "wasm32")]
    if let Some(url) = rune::web::current_url() {
        return Route::parse(&url);
    }
    Route::home()
}

pub fn build_app_with_backend(backend: Arc<dyn Backend>, initial_route: Route) -> App<UiState> {
    let mut spec = AppSpec::without_init("btdefrag", (1280.0, 800.0), view);
    spec.poll = Some(|state: &mut UiState, now: f64, tx: &mut Tx| state.poll(now, tx));

    let app = App::new_with(spec, move || UiState::new(initial_route, backend));
    let handle = app.handle();
    let reply_handle = handle.clone();
    let file_handle = handle.clone();
    let ready_handle = handle.clone();
    let event_handle = handle;

    let reply_sink: BackendSink = Arc::new(move |reply| {
        reply_handle.update_if(move |state, tx| state.apply_reply(reply, tx));
    });
    let file_sink: FilePickSink = Arc::new(move |expected_gen, result| {
        file_handle.update_if(move |state, _tx| state.apply_picked_file(expected_gen, result));
    });
    let event_sink: EventSink = Arc::new(move |scope| {
        event_handle.update_if(move |state, _tx| state.invalidate(scope));
    });

    app.on_url_change(|state: &mut UiState, url: &str, tx: &mut Tx| {
        state.on_url_change(url, tx);
    })
    .on_ready(move |_| {
        let sink = reply_sink.clone();
        let file_sink = file_sink.clone();
        let events = event_sink.clone();
        ready_handle.update(move |state, tx| {
            state.attach_sink(sink);
            state.attach_file_sink(file_sink);
            let sub = state.subscribe_events(events);
            store_event_subscription(sub);
            #[cfg(target_arch = "wasm32")]
            let initial_url = rune::web::current_url();
            #[cfg(not(target_arch = "wasm32"))]
            let initial_url: Option<String> = None;
            state.start_initial_load(initial_url.as_deref(), tx);
        });
    })
    .on_close(|_state: &mut UiState, _tx: &mut Tx| {
        clear_event_subscription();
    })
}

fn view(state: &UiState, cx: &mut Cx<UiState>) -> El {
    let kit = Kit::neutral(true);
    match state.route() {
        Route::FileDetail(_) => {
            WithToast::new(PageShell::new(views::FileDetailView)).element(state, cx, &kit)
        }
        Route::Browse(_) => WithToast::new(views::Browse).element(state, cx, &Kit::neutral(false)),
        Route::Activity => {
            WithToast::new(PageShell::new(ActivityView::new())).element(state, cx, &kit)
        }
        Route::TorrentDetail(_) => {
            WithToast::new(PageShell::new(TorrentDetailView::new())).element(state, cx, &kit)
        }
        Route::Settings => {
            WithToast::new(PageShell::new(SettingsView::new())).element(state, cx, &kit)
        }
        Route::NotFound(path) => {
            WithToast::new(PageShell::new(NotFoundView::new(path.clone()))).element(state, cx, &kit)
        }
    }
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen::prelude::wasm_bindgen(start))]
pub fn start() {
    #[cfg(feature = "design-preview")]
    preview::run();
    #[cfg(not(feature = "design-preview"))]
    build_app().run();
}

#[cfg(test)]
mod tests;
