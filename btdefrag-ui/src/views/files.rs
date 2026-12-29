//! File identity is independent of each swarm's piece boundaries.
use super::*;
use crate::domain::{FileHash, FileViewData, ManagedFileItem, Route, TorrentRefItem};
use crate::state::LoadState;
use btdefrag_web_types::{BrowseQuery, LocationState};
use rune_kit_core::LinkUnderline;

pub(super) fn file_link(kit: &Kit, name: String, hash: Option<&FileHash>) -> El {
    let Some(hash) = hash.cloned() else {
        return text(name)
            .wrap()
            .font(kit.ty.body_medium)
            .color(TEXT_PRIMARY);
    };
    Link::new(name.clone())
        .font(kit.ty.body_medium)
        .color(ACCENT_BLUE)
        .underline(LinkUnderline::None)
        .truncate()
        .href(hash.detail_path())
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.navigate(Route::FileDetail(hash.clone()), true, tx);
        })
        .build(kit)
        .label(name)
}

pub(super) fn tabs(kit: &Kit, state: &UiState) -> El {
    row().gap(20.0).items_center().children(
        [
            ("Browse", state.browse_route(), "nav-browse"),
            ("Activity", Route::Activity, "nav-activity"),
        ]
        .into_iter()
        .map(|(title, route, key)| {
            let active = *state.route() == route;
            Link::new(title)
                .font(kit.ty.body_medium)
                .color(if active { TEXT_PRIMARY } else { ACCENT_BLUE })
                .href(route.canonical_path())
                .on_press(move |s: &mut UiState, tx: &mut Tx| {
                    s.navigate(route.clone(), true, tx);
                })
                .build(kit)
                .key(key)
        }),
    )
}

fn swarm_count(file: &ManagedFileItem) -> usize {
    file.torrents
        .iter()
        .map(|r| &r.info_hash)
        .collect::<std::collections::HashSet<_>>()
        .len()
}

fn browse_link(kit: &Kit, label: String, route: Route) -> El {
    Link::new(label.clone())
        .font(kit.ty.text_small_medium)
        .color(ACCENT_BLUE)
        .underline(LinkUnderline::None)
        .truncate()
        .href(route.canonical_path())
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.navigate(route.clone(), true, tx);
        })
        .build(kit)
        .label(label)
}

fn directory(path: &str) -> Route {
    Route::browse(BrowseQuery {
        folder: path.to_owned(),
        ..Default::default()
    })
}

pub struct FileDetailView;
impl View for FileDetailView {
    fn element(&self, state: &UiState, _cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let body = match state.file() {
            LoadState::Idle | LoadState::Loading => {
                loading_card(kit, "Loading file…", "file-loading")
            }
            LoadState::NotFound(msg) => status_callout(
                kit,
                CalloutVariant::Warning,
                "File not found",
                msg,
                "file-not-found",
            ),
            LoadState::Unavailable(msg) | LoadState::Error(msg) => status_callout(
                kit,
                CalloutVariant::Danger,
                "Cannot load file",
                msg,
                "file-error",
            ),
            LoadState::Ready(data) => detail(kit, state, data),
        };
        col()
            .key("file-view")
            .w_full()
            .gap(20.0)
            .child(tabs(kit, state))
            .child(body)
    }
}

fn detail(kit: &Kit, state: &UiState, data: &FileViewData) -> El {
    let f = &data.file;
    let mut header = col()
        .w_full()
        .gap(8.0)
        .child(
            text(f.display_name())
                .font(TITLE_STYLE)
                .color(TEXT_PRIMARY)
                .wrap_anywhere()
                .w_full(),
        )
        .child(
            text(format!("{}  ·  {} bytes", f.size, data.size))
                .font(kit.ty.body)
                .color(TEXT_MUTED),
        );
    if let Some(hash) = &f.sha256 {
        let digest = hash.full().to_owned();
        header = header
            .child(
                row()
                    .gap(10.0)
                    .items_center()
                    .child(
                        text("SHA-256")
                            .font(kit.ty.text_small_medium)
                            .color(TEXT_MUTED),
                    )
                    .child(
                        Button::new("Copy hash")
                            .control_size(ControlSize::Small)
                            .on_press(move |_: &mut UiState, tx: &mut Tx| {
                                tx.copy_then(digest.clone(), |s: &mut UiState, result, _| {
                                    s.hash_copied(result.is_ok())
                                });
                            })
                            .build(kit)
                            .key("copy-sha256"),
                    ),
            )
            .child(
                text(hash.full().to_owned())
                    .font(kit.ty.text_small.mono())
                    .color(TEXT_BODY)
                    .wrap_anywhere()
                    .selectable(true)
                    .w_full(),
            );
    }
    header = header.child(activity::file_action_buttons(kit, state, f));
    let mut body = col()
        .w_full()
        .gap(14.0)
        .child(header)
        .child(section_heading(
            format!("Locations ({})", data.locations.len()),
            SECTION_STYLE,
        ));
    if data.locations.is_empty() {
        body = body.child(empty_card(kit, "No tracked paths", "locations-empty"));
    }
    for loc in &data.locations {
        let (label, color) = match loc.state {
            LocationState::Missing => ("Missing".to_owned(), TEXT_DANGER),
            LocationState::Unavailable => ("Unavailable".to_owned(), TEXT_WARN),
            LocationState::Present(bytes) if i64::try_from(bytes) == Ok(data.size) => {
                ("Full size".to_owned(), TEXT_SUCCESS)
            }
            LocationState::Present(0) => ("Empty".to_owned(), TEXT_WARN),
            LocationState::Present(bytes) if bytes < data.size as u64 => {
                (format!("Partial · {bytes} bytes"), TEXT_WARN)
            }
            LocationState::Present(bytes) => {
                (format!("Size mismatch · {bytes} bytes"), TEXT_DANGER)
            }
        };
        body = body.child(
            card_box(14.0)
                .gap(6.0)
                .child(
                    text(loc.path.clone())
                        .font(kit.ty.body.mono())
                        .color(TEXT_BODY)
                        .wrap_anywhere()
                        .selectable(true)
                        .w_full(),
                )
                .child(
                    row()
                        .w_full()
                        .items_center()
                        .gap(12.)
                        .child(text(label).font(kit.ty.text_small_medium).color(color))
                        .child(if let Some(i) = loc.path.rfind('/') {
                            browse_link(kit, "Browse folder".into(), directory(&loc.path[..=i]))
                        } else {
                            el()
                        }),
                ),
        );
    }
    body = body.child(section_heading(
        format!("Swarms ({})", swarm_count(f)),
        SECTION_STYLE,
    ));
    if f.torrents.is_empty() {
        body = body.child(empty_card(
            kit,
            "No torrent references this file.",
            "swarms-empty",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for tr in &f.torrents {
        if seen.insert(&tr.info_hash) {
            body = body.child(swarm(kit, f, tr));
        }
    }
    body
}

fn swarm(kit: &Kit, f: &ManagedFileItem, tr: &TorrentRefItem) -> El {
    let hash = tr.info_hash.clone();
    let link = Link::new(tr.name.clone())
        .color(ACCENT_BLUE)
        .font(kit.ty.body_medium)
        .truncate()
        .href(hash.detail_path())
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.open_torrent(hash.clone(), tx);
        })
        .build(kit)
        .key(format!("swarm-link-{}", tr.info_hash.full()));
    let mut stats = row()
        .w_full()
        .flex_wrap()
        .items_center()
        .gap(12.0)
        .child(state_badge(kit, tr.status, false));
    if let Some(version) = version_badge(kit, tr.meta_version) {
        stats = stats.child(version);
    }
    if f.paused {
        stats = stats.child(file_status_badge(kit, true));
    }
    stats = stats
        .child(detail_pair(kit, "Peers", tr.peer_count.to_string()))
        .child(detail_pair(
            kit,
            "Torrent uploaded",
            tr.uploaded.to_string(),
        ));
    let mut card = card_box(16.0)
        .gap(10.0)
        .child(link)
        .child(
            text(tr.info_hash.full().to_owned())
                .font(kit.ty.text_small.mono())
                .color(TEXT_MUTED)
                .wrap_anywhere()
                .selectable(true)
                .w_full(),
        )
        .child(stats);
    for member in f
        .torrents
        .iter()
        .filter(|other| other.info_hash == tr.info_hash)
    {
        card = card
            .child(
                text(member.path_in_torrent.clone())
                    .font(kit.ty.body)
                    .color(TEXT_BODY)
                    .wrap_anywhere()
                    .w_full(),
            )
            .child(
                text(format!(
                    "File #{}  ·  {} pieces available for this file",
                    member.file_index, member.pieces
                ))
                .font(kit.ty.text_small)
                .color(if member.is_partial() {
                    TEXT_WARN
                } else {
                    TEXT_MUTED
                })
                .wrap(),
            );
    }
    card
}
