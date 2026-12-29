use super::*;
use crate::domain::{ActionKey, TrackerListSettingsViewData, TrackerListSourceItem};
use rune_kit_core::TextInput;

#[derive(Default)]
pub struct SettingsView;

impl SettingsView {
    pub fn new() -> Self {
        Self
    }
}

impl View for SettingsView {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        match state.tracker_settings() {
            LoadState::Idle | LoadState::Loading => {
                loading(kit, "Loading settings…").key("settings-loading")
            }
            LoadState::Unavailable(msg) => {
                error("Settings unavailable", msg).key("settings-unavailable")
            }
            LoadState::NotFound(msg) => error("Settings not found", msg).key("settings-not-found"),
            LoadState::Error(msg) => error("Failed to load settings", msg).key("settings-error"),
            LoadState::Ready(data) => columns(
                width(cx),
                sources(kit, state, data).key("settings-view"),
                resolved(data),
            ),
        }
    }
}

fn sources(kit: &Kit, state: &UiState, data: &TrackerListSettingsViewData) -> El {
    let p = Palette::browse();
    let busy = state.is_action_pending(&ActionKey::new("tracker-settings"));
    let refresh = actions::control(
        if busy { "Working…" } else { "Refresh now" },
        p.accent,
        !busy && !data.urls.is_empty(),
        |s: &mut UiState| {
            s.refresh_tracker_lists();
        },
    )
    .key("refresh-tracker-lists");

    let field = TextInput::new(state.tracker_url_edit())
        .label("Tracker list URL")
        .placeholder("https://example.org/trackers.txt")
        .width(None)
        .height(30.)
        .text_style(BODY)
        .on_edit(UiState::tracker_url_edit_mut)
        .on_submit(|s: &mut UiState, _| {
            s.add_tracker_list_url();
        })
        .build(kit)
        .key("tracker-list-url-input");
    let add = actions::control(
        if busy { "Saving…" } else { "+ Add URL" },
        p.accent,
        !busy && !state.tracker_url_edit().text.trim().is_empty(),
        |s: &mut UiState| {
            s.add_tracker_list_url();
        },
    )
    .key("add-tracker-list-url");
    let heading = row()
        .w_full()
        .items_center()
        .gap(8.)
        .child(
            label("Public trackers", HEADING, p.ink)
                .wrap()
                .grow(1.)
                .shrink(),
        )
        .child(refresh);
    let description = label(
        "Active public torrents announce to these trackers. Private torrents are excluded.",
        BODY,
        p.dim,
    )
    .w_full()
    .wrap();
    let entry = row()
        .key("tracker-list-add-row")
        .w_full()
        .gap(8.)
        .items_center()
        .child(flex().child(field))
        .child(add);
    let mut list = col()
        .w_full()
        .child(item().gap(9.).py(14.).child(heading).child(description))
        .child(band(format!("Tracker List URLs ({})", data.urls.len())))
        .child(
            item()
                .child(
                    label(
                        "Add an HTTP or HTTPS URL for a plain-text tracker list.",
                        BODY,
                        p.dim,
                    )
                    .w_full()
                    .wrap(),
                )
                .child(entry),
        );
    if data.sources.is_empty() {
        list = list.child(empty("No tracker list URLs configured.").key("tracker-lists-empty"));
    }
    list.children(
        data.sources
            .iter()
            .enumerate()
            .map(|(i, source)| source_row(source, i, busy)),
    )
}

fn source_row(source: &TrackerListSourceItem, idx: usize, busy: bool) -> El {
    let p = Palette::browse();
    let fetched = if source.last_error.is_some() {
        status("Fetch error", p.bad)
    } else if source.last_fetched_at.is_some() {
        let n = source.tracker_count;
        status(
            format!("{n} tracker{}", if n == 1 { "" } else { "s" }),
            p.good,
        )
    } else {
        status("Pending", p.dim)
    };
    let url = source.url.clone();
    let remove = actions::control("Remove", p.bad, !busy, move |s: &mut UiState| {
        s.remove_tracker_list_url(&url);
    })
    .key(format!("remove-tracker-list-{idx}"));
    let mut details = line().child(fetched);
    if let Some(time) = &source.last_fetched_at {
        details = details.child(label(format!("Fetched {time}"), CAPTION, p.dim).wrap_anywhere());
    }
    let mut entry = item()
        .key(format!("tracker-source-{idx}"))
        .child(
            row()
                .w_full()
                .gap(10.)
                .items_center()
                .child(flex().child(endpoint(&source.url)))
                .child(remove),
        )
        .child(details);
    if let Some(err) = &source.last_error {
        entry = entry.child(label(err, CAPTION, p.bad).w_full().wrap_anywhere());
    }
    entry
}

pub(super) fn endpoint(url: &str) -> El {
    label(url, NUM, Palette::browse().ink)
        .w_full()
        .wrap_anywhere()
        .selectable(true)
}

fn resolved(data: &TrackerListSettingsViewData) -> El {
    let p = Palette::browse();
    let mut list = col().w_full().child(band(format!(
        "Active Public Trackers ({})",
        data.active_tracker_count
    )));
    if let Some(time) = &data.last_refreshed_at {
        list = list.child(
            item().child(
                label(format!("Last refresh {time}"), CAPTION, p.dim)
                    .w_full()
                    .wrap_anywhere(),
            ),
        );
    }
    if data.trackers.is_empty() {
        return list.child(empty("No extra public trackers currently active."));
    }
    list.children(data.trackers.iter().enumerate().map(|(idx, url)| {
        item()
            .key(format!("active-tracker-{idx}"))
            .py(8.)
            .child(endpoint(url))
    }))
}
