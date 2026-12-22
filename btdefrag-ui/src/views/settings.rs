use rune::{Cx, El, Tx, col, row, text};
use rune_kit_core::{
    Badge, BadgeVariant, Button, ButtonSkin, ButtonVariant, CalloutVariant, ControlSize, Kit,
    TextInput,
};

use crate::domain::{ActionKey, TrackerListSettingsViewData, TrackerListSourceItem};
use crate::state::{LoadState, UiState};
use crate::views::{
    ACCENT_BLUE, BG_BLUE_PILL, BG_DANGER_BTN, BG_SUBTLE, BORDER_ROW, DETAIL_TITLE_STYLE,
    SECTION_STYLE, TEXT_BODY, TEXT_DANGER, TEXT_FAINT, TEXT_MUTED, TEXT_PRIMARY, View,
    back_dashboard_link, card_box, empty_card, loading_card, section_heading, status_callout,
};

/// Settings page for managing global public tracker list URLs and inspecting resolved endpoints.
pub struct SettingsView;

impl SettingsView {
    pub fn new() -> Self {
        Self
    }
}

impl Default for SettingsView {
    fn default() -> Self {
        Self::new()
    }
}

impl View for SettingsView {
    fn element(&self, state: &UiState, _cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let back = back_dashboard_link(kit);

        let body = match state.tracker_settings() {
            LoadState::Idle | LoadState::Loading => {
                loading_card(kit, "Loading settings\u{2026}", "settings-loading")
            }
            LoadState::Unavailable(msg) => status_callout(
                kit,
                CalloutVariant::Warning,
                "Settings unavailable",
                msg,
                "settings-unavailable",
            ),
            LoadState::NotFound(msg) => status_callout(
                kit,
                CalloutVariant::Warning,
                "Settings not found",
                msg,
                "settings-not-found",
            ),
            LoadState::Error(msg) => status_callout(
                kit,
                CalloutVariant::Danger,
                "Failed to load settings",
                msg,
                "settings-error",
            ),
            LoadState::Ready(data) => col()
                .key("settings-ready")
                .w_full()
                .gap(24.0)
                .child(header(kit, state, data))
                .child(tracker_lists_card(kit, state, data))
                .child(resolved_trackers_card(kit, data)),
        };

        col()
            .key("settings-view")
            .w_full()
            .gap(18.0)
            .child(back)
            .child(body)
    }
}

fn header(kit: &Kit, state: &UiState, data: &TrackerListSettingsViewData) -> El {
    let busy = state.is_action_pending(&ActionKey::new("tracker-settings"));
    let refresh_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
        .fill(BG_SUBTLE)
        .ink(TEXT_PRIMARY)
        .icon(TEXT_PRIMARY);

    let title_col = col()
        .grow(1.0)
        .shrink()
        .min_w(0.0)
        .gap(4.0)
        .child(text("Settings").font(DETAIL_TITLE_STYLE).color(TEXT_PRIMARY))
        .child(
            text("Global public tracker lists always announced on active public torrents. Private torrents are excluded.")
                .font(kit.ty.body)
                .color(TEXT_FAINT)
                .wrap(),
        );

    let refresh_btn = Button::new(if busy {
        "Working\u{2026}"
    } else {
        "Refresh now"
    })
    .control_size(ControlSize::Small)
    .skin(refresh_skin)
    .disabled(busy || data.urls.is_empty())
    .on_press(|s: &mut UiState| {
        s.refresh_tracker_lists();
    })
    .build(kit)
    .key("refresh-tracker-lists");

    row()
        .key("settings-header")
        .w_full()
        .gap(12.0)
        .items_center()
        .justify_between()
        .flex_wrap()
        .child(title_col)
        .child(refresh_btn)
}

fn tracker_lists_card(kit: &Kit, state: &UiState, data: &TrackerListSettingsViewData) -> El {
    let busy = state.is_action_pending(&ActionKey::new("tracker-settings"));
    let can_add = !busy && !state.tracker_url_edit().text.trim().is_empty();

    let add_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
        .fill(BG_BLUE_PILL)
        .ink(ACCENT_BLUE)
        .icon(ACCENT_BLUE);

    let input = TextInput::new(state.tracker_url_edit())
        .label("Tracker list URL")
        .placeholder("https://raw.githubusercontent.com/ngosang/trackerslist/refs/heads/master/trackers_best.txt")
        .width(None)
        .on_edit(|s: &mut UiState| s.tracker_url_edit_mut())
        .on_submit(|s: &mut UiState, _tx: &mut Tx| {
            s.add_tracker_list_url();
        })
        .build(kit)
        .key("tracker-list-url-input");

    let add_btn = Button::new(if busy { "Saving\u{2026}" } else { "+ Add URL" })
        .control_size(ControlSize::Small)
        .skin(add_skin)
        .disabled(!can_add)
        .on_press(|s: &mut UiState| {
            s.add_tracker_list_url();
        })
        .build(kit)
        .key("add-tracker-list-url");

    let add_row = row()
        .key("tracker-list-add-row")
        .w_full()
        .gap(10.0)
        .items_end()
        .child(col().grow(1.0).shrink().min_w(0.0).child(input))
        .child(add_btn);

    let list = if data.sources.is_empty() {
        empty_card(
            kit,
            "No tracker list URLs configured. Add an HTTP(S) plain-text tracker list URL above.",
            "tracker-lists-empty",
        )
    } else {
        col().key("tracker-list-sources").w_full().children(
            data.sources
                .iter()
                .enumerate()
                .map(|(idx, source)| source_row(kit, source, idx, busy)),
        )
    };

    card_box(18.0)
        .key("tracker-lists-card")
        .gap(16.0)
        .child(section_heading(
            format!("Tracker List URLs ({})", data.urls.len()),
            SECTION_STYLE,
        ))
        .child(add_row)
        .child(list)
}

fn source_row(kit: &Kit, source: &TrackerListSourceItem, idx: usize, saving: bool) -> El {
    let badge = if source.last_error.is_some() {
        Badge::new("Fetch error")
            .variant(BadgeVariant::Danger)
            .non_live()
            .build(kit)
    } else if source.last_fetched_at.is_some() {
        Badge::new(format!("{} tracker(s)", source.tracker_count))
            .variant(BadgeVariant::Success)
            .non_live()
            .build(kit)
    } else {
        Badge::new("Pending")
            .variant(BadgeVariant::Neutral)
            .non_live()
            .build(kit)
    };

    let remove_skin = ButtonSkin::for_variant(kit, ButtonVariant::Danger)
        .fill(BG_DANGER_BTN)
        .ink(TEXT_DANGER)
        .icon(TEXT_DANGER);
    let url_to_remove = source.url.clone();
    let remove_btn = Button::new("Remove")
        .control_size(ControlSize::Small)
        .skin(remove_skin)
        .disabled(saving)
        .on_press(move |s: &mut UiState| {
            s.remove_tracker_list_url(&url_to_remove);
        })
        .build(kit)
        .key(format!("remove-tracker-list-{idx}"));

    let mut info = col().grow(1.0).shrink().min_w(0.0).gap(4.0).child(
        text(source.url.clone())
            .font(kit.ty.body)
            .color(TEXT_BODY)
            .wrap(),
    );

    let mut meta = row().gap(8.0).items_center().flex_wrap().child(badge);
    if let Some(fetched) = &source.last_fetched_at {
        meta = meta.child(
            text(format!("Fetched: {fetched}"))
                .font(kit.ty.text_small)
                .color(TEXT_FAINT),
        );
    }
    info = info.child(meta);

    if let Some(err) = &source.last_error {
        info = info.child(
            text(err.clone())
                .font(kit.ty.text_small)
                .color(TEXT_DANGER)
                .wrap(),
        );
    }

    let mut container = row()
        .key(format!("tracker-source-{idx}"))
        .w_full()
        .py(10.0)
        .gap(12.0)
        .items_center()
        .justify_between()
        .child(info)
        .child(remove_btn);
    if idx > 0 {
        container = container.border_sides([1.0, 0.0, 0.0, 0.0], BORDER_ROW);
    }
    container
}

fn resolved_trackers_card(kit: &Kit, data: &TrackerListSettingsViewData) -> El {
    let mut header_row = row()
        .w_full()
        .gap(10.0)
        .items_center()
        .justify_between()
        .flex_wrap()
        .child(section_heading(
            format!("Active Public Trackers ({})", data.active_tracker_count),
            SECTION_STYLE,
        ));
    if let Some(refreshed) = &data.last_refreshed_at {
        header_row = header_row.child(
            text(format!("Last refresh: {refreshed}"))
                .font(kit.ty.text_small)
                .color(TEXT_FAINT),
        );
    }

    let body = if data.trackers.is_empty() {
        text("No extra public trackers currently active.")
            .font(kit.ty.body)
            .color(TEXT_FAINT)
    } else {
        col()
            .w_full()
            .gap(4.0)
            .children(data.trackers.iter().enumerate().map(|(i, url)| {
                text(url.clone())
                    .font(kit.ty.text_small)
                    .color(TEXT_MUTED)
                    .wrap()
                    .key(format!("active-tracker-{i}"))
            }))
    };

    card_box(18.0)
        .key("resolved-trackers-card")
        .gap(12.0)
        .child(header_row)
        .child(body)
}
