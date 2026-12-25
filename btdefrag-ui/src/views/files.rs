//! File identity is independent of each swarm's piece boundaries.
use super::*;
use crate::domain::{ByteSize, FileHash, FileViewData, ManagedFileItem, Route, TorrentRefItem};
use crate::state::LoadState;
use btdefrag_web_types::{LibraryEntry, LibraryQuery, LocationState};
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
                        | (Route::Browse(_), Route::Files)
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
    Route::browse(LibraryQuery {
        folder: path.to_owned(),
        ..Default::default()
    })
}

pub(super) fn library(kit: &Kit, state: &UiState, query: LibraryQuery, narrow: bool) -> El {
    let mut crumbs = row()
        .items_center()
        .gap(8.0)
        .flex_wrap()
        .min_w(0.0)
        .shrink()
        .child(browse_link(kit, "Root".into(), Route::Files).key("files-root"));
    let mut path = String::from("/");
    for part in query.folder.split('/').filter(|p| !p.is_empty()) {
        path.push_str(part);
        path.push('/');
        crumbs = crumbs
            .child(text("/").font(kit.ty.text_small).color(TEXT_FAINT))
            .child(
                browse_link(kit, part.to_owned(), directory(&path)).max_w(if narrow {
                    195.0
                } else {
                    400.0
                }),
            );
    }
    if !query.q.is_empty() {
        crumbs = crumbs.child(
            browse_link(kit, "Clear search".into(), directory(&query.folder)).key("library-clear"),
        );
    }
    let mut list = col().w_full().gap(6.0).key("library");
    let page = match state.library() {
        LoadState::Ready(p) => p,
        LoadState::Idle | LoadState::Loading => {
            return list.child(crumbs).child(loading_card(
                kit,
                "Loading files…",
                "library-loading",
            ));
        }
        LoadState::Unavailable(msg) | LoadState::Error(msg) | LoadState::NotFound(msg) => {
            return list.child(crumbs).child(status_callout(
                kit,
                CalloutVariant::Danger,
                "Failed to load files",
                msg,
                "library-error",
            ));
        }
    };
    let pager = |suffix: &str| {
        let mut pager = row().items_center().gap(12.0);
        for (label, cursor, prev, key) in [
            ("Previous", &page.previous, true, "files-prev"),
            ("Next", &page.next, false, "files-next"),
        ] {
            if let Some(cursor) = cursor {
                let mut q = query.clone();
                q.before.clear();
                q.after.clear();
                if prev {
                    q.before = cursor.clone()
                } else {
                    q.after = cursor.clone()
                }
                pager = pager.child(
                    browse_link(kit, label.into(), Route::browse(q)).key(format!("{key}{suffix}")),
                );
            }
        }
        pager
    };
    list = list.child(
        row()
            .w_full()
            .justify_between()
            .items_center()
            .gap(8.0)
            .flex_wrap()
            .child(crumbs)
            .child(pager("")),
    );
    if page.entries.is_empty() {
        let message = if !query.q.is_empty() {
            "No matching files."
        } else if query.folder.is_empty() {
            "No files indexed. Scan a directory to get started."
        } else {
            "No indexed files in this folder."
        };
        return list.child(text(message).font(kit.ty.body).color(TEXT_MUTED).wrap());
    }
    let heading = |label: &str| {
        text(label.to_owned())
            .font(kit.ty.text_small_medium)
            .color(TEXT_MUTED)
    };
    let line = || {
        row()
            .w_full()
            .px(10.0)
            .gap(12.0)
            .items_center()
            .border_sides([0.0, 0.0, 1.0, 0.0], BORDER_ROW)
    };
    let mut head = line()
        .py(5.0)
        .fill(BG_SUBTLE)
        .child(
            heading(if query.q.is_empty() {
                "Name"
            } else {
                "Matching path"
            })
            .grow(1.0)
            .min_w(0.0),
        )
        .child(heading("Size").w(82.0));
    if !narrow {
        head = head
            .child(heading("Paths").w(50.0))
            .child(heading("Swarms").w(65.0))
            .child(heading("SHA-256").w(110.0));
    }
    let rows = page.entries.iter().enumerate().map(|(i, entry)| {
        let mut row = line()
            .py(if narrow { 8.0 } else { 3.0 })
            .key(format!("library-row-{i}"));
        let name = col().min_w(0.0).shrink().grow(1.0);
        let cell = |s: String| text(s).font(kit.ty.text_small).color(TEXT_BODY);
        match entry {
            LibraryEntry::Folder { path } => {
                let label = path
                    .strip_prefix(if query.folder.is_empty() {
                        "/"
                    } else {
                        &query.folder
                    })
                    .unwrap_or(path);
                row.child(name.child(
                    browse_link(kit, label.to_owned(), directory(path)).key(format!("folder-{i}")),
                ))
                .child(
                    cell("Folder".into())
                        .w(if narrow { 82.0 } else { 343.0 })
                        .color(TEXT_MUTED),
                )
            }
            LibraryEntry::File {
                path,
                sha256,
                size,
                paused,
                locations,
                swarms,
            } => {
                let label = if query.q.is_empty() {
                    path.rsplit('/').next().unwrap_or(path)
                } else {
                    path
                };
                let hash = FileHash::parse(sha256);
                let title = match hash {
                    Some(hash) => browse_link(kit, label.into(), Route::FileDetail(hash))
                        .key(format!("file-link-{i}")),
                    None => cell(label.into()).truncate(),
                };
                row = row.child(name.child(title));
                if *paused {
                    row = row.child(cell("Paused".into()).color(TEXT_WARN));
                }
                row = row.child(cell(ByteSize::new(*size).to_string()).w(82.0));
                if !narrow {
                    row = row
                        .child(cell(locations.to_string()).w(50.0))
                        .child(cell(swarms.to_string()).w(65.0))
                        .child(
                            text(sha256.chars().take(12).collect::<String>())
                                .font(kit.ty.text_small.mono())
                                .color(TEXT_MUTED)
                                .w(110.0),
                        );
                }
                row
            }
        }
    });
    list = list.child(
        col()
            .w_full()
            .fill(BG_CARD)
            .radius(6.0)
            .child(head)
            .children(rows),
    );
    if page.entries.len() > 12 && (page.previous.is_some() || page.next.is_some()) {
        list = list.child(
            row()
                .w_full()
                .justify_between()
                .items_center()
                .child(heading(&format!("{} entries", page.entries.len())))
                .child(pager("-bottom")),
        );
    }
    list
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
