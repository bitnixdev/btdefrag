mod dashboard;
mod torrent_detail;

use rune::{Color, Cx, El, ScrollSpec, TextStyle, Tx, col, el, row, text};
use rune_kit_core::{
    Badge, Callout, CalloutVariant, Kit, Link, LinkVariant, Loader, Toast, ToastRegion, root,
};

use crate::domain::{ToastNotice, TorrentStatus};
use crate::state::UiState;

pub use dashboard::DashboardView;
pub use torrent_detail::TorrentDetailView;

// Tailwind dark palette matching the legacy btdefrag web UI.
pub(crate) const BG_PAGE: Color = rgb(0x03, 0x07, 0x12); // gray-950
pub(crate) const BG_CARD: Color = rgb(0x11, 0x18, 0x27); // gray-900
pub(crate) const BG_SUBTLE: Color = rgb(0x1f, 0x29, 0x37); // gray-800
pub(crate) const BORDER_SUBTLE: Color = rgb(0x1f, 0x29, 0x37); // gray-800
pub(crate) const BORDER_ROW: Color = rgba(0x1f, 0x29, 0x37, 0.65);

pub(crate) const TEXT_PRIMARY: Color = rgb(0xf9, 0xfa, 0xfb); // gray-50
pub(crate) const TEXT_BODY: Color = rgb(0xd1, 0xd5, 0xdb); // gray-300
pub(crate) const TEXT_MUTED: Color = rgb(0x9c, 0xa3, 0xaf); // gray-400
pub(crate) const TEXT_FAINT: Color = rgb(0x6b, 0x72, 0x80); // gray-500

pub(crate) const ACCENT_BLUE: Color = rgb(0x93, 0xc5, 0xfd); // blue-300
pub(crate) const PROGRESS_BLUE: Color = rgb(0x3b, 0x82, 0xf6); // blue-500
pub(crate) const BG_BLUE_PILL: Color = rgba(0x1e, 0x3a, 0x8a, 0.50); // blue-900/50
pub(crate) const BG_WARN_BTN: Color = rgba(0x71, 0x3f, 0x12, 0.50); // yellow-900/50
pub(crate) const TEXT_WARN: Color = rgb(0xfd, 0xe0, 0x47); // yellow-300
pub(crate) const BG_DANGER_BTN: Color = rgba(0x7f, 0x1d, 0x1d, 0.50); // red-900/50
pub(crate) const TEXT_DANGER: Color = rgb(0xfc, 0xa5, 0xa5); // red-300
pub(crate) const BG_OK_TOAST: Color = rgba(0x14, 0x53, 0x2d, 0.90); // green-900/90
pub(crate) const BORDER_OK_TOAST: Color = rgb(0x15, 0x80, 0x3d); // green-700
pub(crate) const TEXT_OK_TOAST: Color = rgb(0xbb, 0xf7, 0xd0); // green-200
pub(crate) const BG_ERR_TOAST: Color = rgba(0x7f, 0x1d, 0x1d, 0.90); // red-900/90
pub(crate) const BORDER_ERR_TOAST: Color = rgb(0xb9, 0x1c, 0x1c); // red-700
pub(crate) const TEXT_ERR_TOAST: Color = rgb(0xfe, 0xca, 0xca); // red-200

pub(crate) const TITLE_STYLE: TextStyle = TextStyle::new(28.0, 700.0);
pub(crate) const DETAIL_TITLE_STYLE: TextStyle = TextStyle::new(24.0, 700.0);
pub(crate) const STAT_VALUE_STYLE: TextStyle = TextStyle::new(24.0, 700.0);
pub(crate) const SECTION_STYLE: TextStyle = TextStyle::new(18.0, 600.0);

pub(crate) const fn rgb(r: u8, g: u8, b: u8) -> Color {
    rgba(r, g, b, 1.0)
}

pub(crate) const fn rgba(r: u8, g: u8, b: u8, a: f32) -> Color {
    Color {
        r: r as f32 / 255.0,
        g: g as f32 / 255.0,
        b: b as f32 / 255.0,
        a,
    }
}

/// Primary UI view interface matching EO principles and Rune's element builder signature.
pub trait View {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El;
}

/// Centered, scrollable dark page container respecting safe-area insets.
pub struct PageShell<V> {
    inner: V,
}

impl<V> PageShell<V> {
    pub fn new(inner: V) -> Self {
        Self { inner }
    }
}

impl<V: View> View for PageShell<V> {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let [top, right, bottom, left] = cx.safe_area();
        let pad_x = if cx.window_size().0 < 640.0 {
            16.0
        } else {
            24.0
        };
        let content = self.inner.element(state, cx, kit);

        col()
            .key("page-scroll")
            .w_full()
            .h_full()
            .min_h(0.0)
            .items_center()
            .fill(BG_PAGE)
            .scroll(ScrollSpec {
                stick_bottom: false,
            })
            .pt(32.0 + top)
            .pb(40.0 + bottom)
            .pl(pad_x + left)
            .pr(pad_x + right)
            .child(
                col()
                    .key("page-container")
                    .w_full()
                    .max_w(1152.0)
                    .min_h(0.0)
                    .gap(24.0)
                    .child(content),
            )
    }
}

/// Reusable dark card surface decorator.
pub struct CardFrame<V> {
    inner: V,
    padding: f32,
}

impl<V> CardFrame<V> {
    pub fn new(inner: V) -> Self {
        Self {
            inner,
            padding: 16.0,
        }
    }

    pub fn padding(mut self, padding: f32) -> Self {
        self.padding = padding;
        self
    }
}

impl<V: View> View for CardFrame<V> {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        card_box(self.padding).child(self.inner.element(state, cx, kit))
    }
}

/// Overlay decorator mounting global dismissible notifications above the page body.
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
        if let Some(notice) = state.toast() {
            let [top, right, _, _] = cx.safe_area();
            layer.push(build_toast_overlay(notice, kit, top + 16.0, right + 16.0));
        }
        root(body, layer)
    }
}

fn build_toast_overlay(notice: &ToastNotice, kit: &Kit, top: f32, right: f32) -> El {
    let (bg, border, fg) = if notice.is_ok() {
        (BG_OK_TOAST, BORDER_OK_TOAST, TEXT_OK_TOAST)
    } else {
        (BG_ERR_TOAST, BORDER_ERR_TOAST, TEXT_ERR_TOAST)
    };
    let role = if notice.is_ok() { "status" } else { "alert" };
    let message = text(notice.message().to_owned())
        .font(kit.ty.body)
        .color(fg)
        .wrap()
        .w_full();
    let toast = Toast::custom(
        "btdefrag-toast",
        el().w_full()
            .px(14.0)
            .py(10.0)
            .radius(8.0)
            .fill(bg)
            .border(1.0, border)
            .child(message),
    )
    .role(role)
    .width(340.0)
    .on_close(|s: &mut UiState| s.dismiss_toast())
    .build(kit)
    .key("toast-banner");

    ToastRegion::new()
        .pin(None, Some(top), Some(right), None)
        .toast(toast)
        .build(kit)
        .key("toast-region")
}

/// View rendered for unrecognized SPA routes.
pub struct NotFoundView {
    path: String,
}

impl NotFoundView {
    pub fn new(path: impl Into<String>) -> Self {
        Self { path: path.into() }
    }
}

impl View for NotFoundView {
    fn element(&self, _state: &UiState, _cx: &mut Cx<UiState>, kit: &Kit) -> El {
        col()
            .key("not-found-view")
            .w_full()
            .gap(16.0)
            .child(back_dashboard_link(kit))
            .child(
                Callout::warning()
                    .title("Page not found")
                    .description(format!("No route matches \"{}\".", self.path))
                    .role("alert")
                    .build(kit)
                    .key("not-found-callout"),
            )
    }
}

pub(crate) fn card_box(padding: f32) -> El {
    col()
        .w_full()
        .padding(padding)
        .radius(8.0)
        .fill(BG_CARD)
        .border(1.0, BORDER_SUBTLE)
}

pub(crate) fn section_heading(title: &'static str, style: TextStyle) -> El {
    text(title).font(style).color(TEXT_PRIMARY)
}

pub(crate) fn state_badge(kit: &Kit, status: TorrentStatus) -> El {
    Badge::new(status.label())
        .variant(status.badge_variant())
        .non_live()
        .build(kit)
}

pub(crate) fn back_dashboard_link(kit: &Kit) -> El {
    Link::new("\u{2190} Dashboard")
        .variant(LinkVariant::Muted)
        .href("/")
        .on_press(|s: &mut UiState, tx: &mut Tx| {
            s.open_dashboard(tx);
        })
        .build(kit)
        .key("back-dashboard")
}

pub(crate) fn loading_card(kit: &Kit, message: &'static str, key: &'static str) -> El {
    card_box(24.0).key(key).items_center().child(
        row()
            .gap(10.0)
            .items_center()
            .child(Loader::new().color(TEXT_MUTED).build(kit))
            .child(text(message).font(kit.ty.body).color(TEXT_MUTED)),
    )
}

pub(crate) fn status_callout(
    kit: &Kit,
    variant: CalloutVariant,
    title: &'static str,
    detail: &str,
    key: &'static str,
) -> El {
    Callout::new()
        .variant(variant)
        .title(title)
        .description(detail.to_owned())
        .role("alert")
        .build(kit)
        .key(key)
}

pub(crate) fn empty_card(kit: &Kit, message: &'static str, key: &'static str) -> El {
    card_box(28.0)
        .key(key)
        .items_center()
        .child(text(message).font(kit.ty.body).color(TEXT_FAINT))
}

pub(crate) fn detail_pair(kit: &Kit, label: &'static str, value: String) -> El {
    row()
        .gap(4.0)
        .items_center()
        .child(text(label).font(kit.ty.text_small).color(TEXT_FAINT))
        .child(text(value).font(kit.ty.text_small).color(TEXT_MUTED))
}
