mod actions;
mod activity;
mod browse;
mod files;
mod navigation;
mod scans;
mod settings;

use rune::{Align, Color, Cx, El, Tx, col, el, icon, row};
use rune_kit_core::{Kit, Loader, Progress, Toast, ToastRegion, root};

use crate::domain::{DownloadStatus, Route, ToastNotice};
use crate::state::{LoadState, Matches, UiState};
use crate::style::*;
use std::sync::Arc;

pub use activity::ActivityView;
pub use browse::Browse;
pub use settings::SettingsView;

pub trait View {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El;
}

/// The application bar stays in place while the panes below it scroll.
pub struct PageShell;

impl View for PageShell {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let [top, right, bottom, left] = cx.safe_area();
        let p = Palette::browse();
        let page: &dyn View = match state.route() {
            Route::Browse(_) => &Browse,
            Route::Activity => &ActivityView,
            Route::Settings => &SettingsView,
            Route::NotFound(path) => &NotFoundView::new(path),
        };
        col()
            .w_full()
            .h_full()
            .min_h(0.)
            .pt(top)
            .pr(right)
            .pb(bottom)
            .pl(left)
            .child(navigation::bar(state, kit, p, width(cx)))
            .child(page.element(state, cx, kit).grow(1.).shrink().min_h(0.))
    }
}

fn width(cx: &Cx<UiState>) -> f32 {
    let [_, right, _, left] = cx.safe_area();
    cx.window_size().0 - left - right
}

fn scroll() -> El {
    flex()
        .key("page-scroll")
        .w_full()
        .scroll(Default::default())
}

const TWO_PANES: f32 = 840.;

/// On phones a single scroll surface keeps both sets of controls reachable.
fn columns(width: f32, main: El, aside: El) -> El {
    let p = Palette::browse();
    if width < TWO_PANES {
        return scroll().child(main).child(aside);
    }
    row().w_full().min_h(0.).child(scroll().child(main)).child(
        col()
            .key("page-aside")
            .min_h(0.)
            .w((width * 0.36).clamp(340., 560.))
            .scroll(Default::default())
            .border_sides([0., 0., 0., 1.], p.line)
            .fill(p.stripe)
            .child(aside),
    )
}

/// Keep row identities and actions tied to the same immutable snapshot, even
/// when a search changes the positions or a refresh replaces the collection.
fn snapshot_rows<D: 'static, T: 'static>(
    data: &Arc<D>,
    positions: &Matches,
    height: f32,
    rows: fn(&D) -> &[T],
    key: impl Fn(usize, &T) -> String + 'static,
    render: impl Fn(&UiState, &D, usize, &T) -> El + 'static,
) -> El {
    let keys = Arc::clone(data);
    let snapshot = Arc::clone(data);
    let key_positions = positions.clone();
    let row_positions = positions.clone();
    col()
        .w_full()
        .growth(rune::GrowthSpec::default())
        .virtual_rows(
            positions.len(rows(data).len()),
            height,
            move |_: &UiState, i| {
                let idx = key_positions.position(i);
                key(idx, &rows(&keys)[idx]).into()
            },
            move |state, i| {
                let idx = row_positions.position(i);
                render(state, &snapshot, idx, &rows(&snapshot)[idx])
            },
        )
}

fn list_heading(title: &str, total: usize) -> El {
    let p = Palette::browse();
    section(title, total, p)
        .fill(p.stripe)
        .border_sides([0., 0., 1., 0.], p.line)
}

fn band(title: &str) -> El {
    let p = Palette::browse();
    row()
        .w_full()
        .items_center()
        .gap(8.)
        .px(14.)
        .min_h(33.)
        .fill(p.stripe)
        .border_sides([0., 0., 1., 0.], p.line)
        .child(
            label(title.to_ascii_uppercase(), SMALL, p.dim)
                .role("heading")
                .label(title),
        )
}

fn item() -> El {
    let p = Palette::browse();
    col()
        .w_full()
        .px(14.)
        .py(11.)
        .gap(7.)
        .fill(p.base)
        .border_sides([0., 0., 1., 0.], p.line)
}

fn line() -> El {
    row().w_full().flex_wrap().items_center().gap(9.)
}

fn status(title: impl Into<String>, ink: Color) -> El {
    row()
        .items_center()
        .gap(6.)
        .child(dot(ink))
        .child(label(title, STRONG, ink))
}

fn download_ink(state: DownloadStatus) -> Color {
    let p = Palette::browse();
    match state {
        DownloadStatus::Downloading => p.accent,
        DownloadStatus::Complete => p.good,
        DownloadStatus::Failed => p.bad,
        DownloadStatus::Cancelled => p.warn,
        DownloadStatus::Pending | DownloadStatus::Unknown => p.dim,
    }
}

fn download_status(state: DownloadStatus) -> El {
    status(state.label(), download_ink(state))
}

fn timestamp(time: &str) -> String {
    match time
        .strip_suffix('Z')
        .and_then(|stamp| stamp.split_once('T'))
    {
        Some((date, clock)) => format!("{date} {clock} UTC"),
        None => time.to_owned(),
    }
}

fn fact(name: &str, value: impl ToString) -> El {
    let p = Palette::browse();
    row()
        .items_center()
        .gap(5.)
        .child(label(name, CAPTION, p.dim))
        .child(label(value.to_string(), NUM, p.ink))
}

fn progress(kit: &Kit, fraction: f32, summary: &str, name: String, ink: Color) -> El {
    Progress::new(Some(fraction))
        .color(ink)
        .track_color(Palette::browse().line)
        .value_text(summary.to_owned())
        .build(kit)
        .label(name)
}

fn empty(message: &str) -> El {
    let p = Palette::browse();
    item()
        .py(18.)
        .child(label(message, BODY, p.dim).w_full().wrap())
}

fn loading(kit: &Kit, message: &str) -> El {
    let p = Palette::browse();
    row()
        .w_full()
        .items_center()
        .justify_center()
        .gap(8.)
        .role("status")
        .label(message)
        .child(Loader::new().color(p.accent).build(kit).a11y_hidden())
        .child(label(message, NAME, p.dim).a11y_hidden())
}

fn notice(title: &str, detail: &str, ink: Color) -> El {
    let p = Palette::browse();
    item()
        .fill(p.stripe)
        .child(status(title, ink))
        .child(label(detail, BODY, p.ink).w_full().wrap_anywhere())
}

fn retry() -> El {
    button("Retry", Palette::browse())
        .key("retry-page")
        .on_press(|s: &mut UiState, tx: &mut Tx| {
            s.navigate(s.route().clone(), false, tx);
        })
}

fn problem(title: &str, detail: &str, ink: Color, actions: El) -> El {
    let p = Palette::browse();
    col()
        .w_full()
        .role("alert")
        .label(title)
        .items_center()
        .px(16.)
        .py(24.)
        .gap(10.)
        .child(icon(BROWSE_KIT.glyph.circle_x, 28.).color(ink))
        .child(
            label(title, TITLE, p.ink)
                .role("heading")
                .wrap()
                .align(Align::Center),
        )
        .child(
            label(detail, BODY, p.dim)
                .w_full()
                .max_w(460.)
                .align(Align::Center)
                .wrap_anywhere()
                .selectable(true),
        )
        .child(actions)
}

fn retry_notice(title: &str, detail: &str, ink: Color) -> El {
    problem(title, detail, ink, retry())
}

// Growing spacers keep short messages centered. Long server responses can
// still scroll from their first line through to the recovery controls.
fn page_message(body: El) -> El {
    scroll()
        .child(el().grow(1.))
        .child(body)
        .child(el().grow(1.))
}

fn error(title: &str, detail: &str) -> El {
    page_message(retry_notice(title, detail, Palette::browse().bad))
}

pub struct NotFoundView {
    path: String,
}

impl NotFoundView {
    pub fn new(path: impl Into<String>) -> Self {
        Self { path: path.into() }
    }
}

impl View for NotFoundView {
    fn element(&self, _state: &UiState, _cx: &mut Cx<UiState>, _kit: &Kit) -> El {
        let p = Palette::browse();
        let back = button("Back to Browse", p).on_press(|s: &mut UiState, tx: &mut Tx| {
            s.navigate(s.browse_route(), true, tx);
        });
        page_message(
            problem(
                "Page not found",
                &format!("No page at “{}”.", self.path),
                p.warn,
                back,
            )
            .key("not-found-callout"),
        )
    }
}

/// Dismissible notifications share the same safe area as the app bar.
pub struct WithToast<V> {
    inner: V,
}

impl<V> WithToast<V> {
    pub fn new(inner: V) -> Self {
        Self { inner }
    }
}

impl<V: View> View for WithToast<V> {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let body = self.inner.element(state, cx, kit);
        let mut layer = Vec::new();
        browse::inspector_drawer(state, cx, kit, &mut layer);
        if let Some(notice) = state.toast() {
            let [_, right, bottom, _] = cx.safe_area();
            let toast = notification(notice, kit, (width(cx) - 24.).clamp(0., 340.));
            layer.push(
                ToastRegion::new()
                    .pin(None, None, Some(right + 12.), Some(bottom + 12.))
                    .toast(toast)
                    .build(kit)
                    .key("toast-region"),
            );
        }
        // Rune matches pop-up surfaces to the outermost opaque fill.
        root(body, layer).fill(kit.c.page)
    }
}

fn notification(notice: &ToastNotice, kit: &Kit, width: f32) -> El {
    let p = Palette::browse();
    let (ink, role, glyph) = if notice.is_ok() {
        (p.good, "status", kit.glyph.check)
    } else {
        (p.bad, "alert", kit.glyph.circle_x)
    };
    Toast::custom(
        "btdefrag-toast",
        col().w_full().max_h(130.).scroll(Default::default()).child(
            label(notice.message(), STRONG, p.ink)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        ),
    )
    .lead(icon(glyph, 16.).color(ink))
    .role(role)
    .width(width)
    .on_hover_change(UiState::hover_toast)
    .on_focus_within_change(UiState::focus_toast)
    .on_close(|s: &mut UiState| s.dismiss_toast())
    .build(kit)
    .fill(p.base)
    .border_sides([1., 1., 1., 3.], ink)
    .radius(5.)
    .key("toast-banner")
}
