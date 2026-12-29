use super::*;
use crate::domain::{ActionKey, TrackerListSettingsViewData, TrackerListSourceItem};
use rune::GrowthSpec;
use std::sync::Arc;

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
                sources(kit, state, data, width(cx)).key("settings-view"),
                resolved(kit, state, data),
            ),
        }
    }
}

fn sources(kit: &Kit, state: &UiState, data: &TrackerListSettingsViewData, width: f32) -> El {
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

    let field = text_field(state.tracker_url_edit())
        .label("Tracker list URL")
        .placeholder("https://example.org/trackers.txt")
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
            label(
                "Public trackers",
                if width < 500. { TITLE } else { HEADING },
                p.ink,
            )
            .role("heading")
            .wrap()
            .grow(1.)
            .shrink(),
        )
        .child(refresh);
    let description = label(
        "Active public torrents use these lists for peer discovery. Private torrents are excluded.",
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
    let sources = &state.trackers().sources;
    let visible = sources.len(data.sources.len());
    let mut list = col()
        .w_full()
        .child(item().gap(9.).py(14.).child(heading).child(description))
        .child(list_heading(
            "Tracker list URLs",
            sources.len(data.urls.len()),
        ))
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
    if visible == 0 {
        list = list.child(
            empty(if data.urls.is_empty() {
                "No tracker list URLs configured."
            } else {
                "No matching lists"
            })
            .key("tracker-lists-empty"),
        );
    }
    list.children((0..visible).map(|i| {
        let idx = sources.position(i);
        source_row(&data.sources[idx], idx, busy, width < 500.)
    }))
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

fn source_row(source: &TrackerListSourceItem, idx: usize, busy: bool, narrow: bool) -> El {
    let p = Palette::browse();
    let fetched = if source.last_error.is_some() {
        status("Fetch error", p.bad)
    } else if source.last_fetched_at.is_some() {
        status(count(source.tracker_count as u64, "tracker"), p.good)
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
        details = details
            .child(label(format!("Fetched {}", timestamp(time)), CAPTION, p.dim).wrap_anywhere());
    }
    let title = label(&source.url, if narrow { STRONG } else { NAME }, p.ink)
        .w_full()
        .wrap_anywhere()
        .selectable(true);
    let mut content = flex().gap(5.).child(title);
    let mut line = row()
        .w_full()
        .gap(9.)
        .items_center()
        .child(icon(&FILE, 16.).color(p.dim));
    let trailing = if narrow {
        content = content.child(
            row()
                .w_full()
                .gap(6.)
                .items_center()
                .child(flex().child(details))
                .child(remove),
        );
        None
    } else {
        content = content.child(details);
        Some(remove)
    };
    if let Some(err) = &source.last_error {
        content = content.child(label(err, CAPTION, p.bad).w_full().wrap_anywhere());
    }
    line = line.child(content);
    if let Some(remove) = trailing {
        line = line.child(remove);
    }
    item().key(format!("tracker-source-{idx}")).child(line)
}

pub(super) fn endpoint(kit: &Kit, url: &str, idx: usize) -> El {
    let p = Palette::browse();
    item().py(6.).child(
        row()
            .w_full()
            .items_center()
            .gap(6.)
            .child(
                flex().child(
                    label(url, BODY, p.ink)
                        .w_full()
                        .wrap_anywhere()
                        .selectable(true),
                ),
            )
            .child(actions::copy(kit, "tracker URL", url, p).key(format!("copy-tracker-{idx}"))),
    )
}

fn resolved(kit: &Kit, state: &UiState, data: &Arc<TrackerListSettingsViewData>) -> El {
    let p = Palette::browse();
    let positions = state.trackers().active.clone();
    let visible = positions.len(data.trackers.len());
    let mut list = col().w_full().child(list_heading(
        "Active public trackers",
        positions.len(data.active_tracker_count),
    ));
    if let Some(time) = &data.last_refreshed_at {
        list = list.child(
            item().py(8.).child(
                label(format!("Last refresh {}", timestamp(time)), CAPTION, p.dim)
                    .w_full()
                    .wrap_anywhere(),
            ),
        );
    }
    if visible == 0 {
        return list.child(empty(if data.trackers.is_empty() {
            "No extra public trackers currently active."
        } else {
            "No matching trackers"
        }));
    }
    let kit = kit.clone();
    let snapshot = Arc::clone(data);
    let keys = positions.clone();
    list.child(
        col()
            .w_full()
            .key("active-trackers")
            .growth(GrowthSpec::default())
            .virtual_rows(
                visible,
                35.,
                move |_: &UiState, i| format!("active-tracker-{}", keys.position(i)).into(),
                move |_: &UiState, i| {
                    let idx = positions.position(i);
                    endpoint(&kit, &snapshot.trackers[idx], idx)
                },
            ),
    )
}
