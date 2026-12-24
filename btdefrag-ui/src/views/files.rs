//! File identity is independent of each swarm's piece boundaries.
use super::*;
use crate::domain::{
    DashboardViewData, FileHash, FileViewData, ManagedFileItem, Route, TorrentRefItem,
};
use crate::state::LoadState;
use btdefrag_web_types::LocationState;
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
            ("Files", Route::Files, "nav-files"),
            ("Torrents", Route::Dashboard, "nav-torrents"),
        ]
        .into_iter()
        .map(|(title, route, key)| {
            let active = *state.route() == route
                || matches!(
                    (state.route(), &route),
                    (Route::FileDetail(_), Route::Files)
                        | (Route::TorrentDetail(_), Route::Dashboard)
                );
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

pub(super) fn library(kit: &Kit, state: &UiState, data: &DashboardViewData, narrow: bool) -> El {
    const PER_PAGE: usize = 40;
    let visible: Vec<_> = data
        .files
        .iter()
        .filter(|f| state.filter().matches_file(f) && f.matches_query(state.search_query()))
        .collect();
    let pages = visible.len().div_ceil(PER_PAGE).max(1);
    let page = state.file_page().min(pages - 1);
    let mut header = row()
        .w_full()
        .justify_between()
        .items_center()
        .flex_wrap()
        .gap(8.0)
        .child(section_heading(
            format!("Files ({})", visible.len()),
            SECTION_STYLE,
        ));
    if pages > 1 {
        let mut pager = row().gap(12.0).items_center();
        if page > 0 {
            pager = pager.child(
                Button::new("Previous")
                    .control_size(ControlSize::Small)
                    .on_press(move |s: &mut UiState| s.set_file_page(page - 1))
                    .build(kit)
                    .key("files-prev"),
            );
        }
        pager = pager.child(
            text(format!("{} / {pages}", page + 1))
                .font(kit.ty.text_small)
                .color(TEXT_MUTED),
        );
        if page + 1 < pages {
            pager = pager.child(
                Button::new("Next")
                    .control_size(ControlSize::Small)
                    .on_press(move |s: &mut UiState| s.set_file_page(page + 1))
                    .build(kit)
                    .key("files-next"),
            );
        }
        header = header.child(pager);
    }
    let list = col().key("library").w_full().gap(10.0).child(header);
    if visible.is_empty() {
        return list.child(empty_card(
            kit,
            if data.files.is_empty() {
                "Scan a directory or download a file to get started."
            } else {
                "No files match this search or filter."
            },
            "library-empty",
        ));
    }
    let rows = visible
        .into_iter()
        .skip(page * PER_PAGE)
        .take(PER_PAGE)
        .map(|f| {
            let mut identity = col().gap(4.0).min_w(0.0).shrink().grow(1.0).child(
                file_link(kit, f.display_name(), f.sha256.as_ref())
                    .key(format!("file-link-{}", f.id)),
            );
            if let Some(path) = f.paths.first() {
                identity = identity.child(
                    text(path.clone())
                        .font(kit.ty.text_small)
                        .color(TEXT_MUTED)
                        .truncate()
                        .w_full(),
                );
            }
            let mut facts = row()
                .gap(14.0)
                .items_center()
                .flex_wrap()
                .child(
                    text(f.size.to_string())
                        .font(kit.ty.text_small_medium)
                        .color(TEXT_BODY),
                )
                .child(detail_pair(kit, "Paths", f.paths.len().to_string()))
                .child(detail_pair(kit, "Swarms", swarm_count(f).to_string()));
            if f.paused {
                facts = facts.child(file_status_badge(kit, true));
            }
            if let Some(hash) = &f.sha256 {
                facts = facts.child(
                    text(hash.full()[..12].to_owned())
                        .font(kit.ty.text_small.mono())
                        .color(TEXT_FAINT),
                );
            }
            let layout = if narrow { col() } else { row().items_center() };
            layout
                .key(format!("library-row-{}", f.id))
                .w_full()
                .px(16.0)
                .py(12.0)
                .gap(10.0)
                .border_sides([0.0, 0.0, 1.0, 0.0], BORDER_ROW)
                .child(identity)
                .child(facts)
        });
    list.child(col().w_full().fill(BG_CARD).radius(8.0).children(rows))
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
    header = header.child(dashboard::file_action_buttons(kit, state, f));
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
                .child(text(label).font(kit.ty.text_small_medium).color(color)),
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
