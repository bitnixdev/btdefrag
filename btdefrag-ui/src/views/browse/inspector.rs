use super::*;
use crate::domain::{ActionKind, FileId, TorrentRefItem};
use crate::views::{
    actions,
    files::{file_status, location},
};
use btdefrag_web_types::{BrowseFile, FileTorrentRef};

fn pause(s: &UiState, f: &BrowseFile, p: Palette) -> El {
    let id = FileId::new(f.id);
    let (title, action) = if f.paused {
        ("Resume", ActionKind::ResumeFile(id))
    } else {
        ("Pause", ActionKind::PauseFile(id))
    };
    if s.is_action_pending(&action.key()) {
        return label("Saving…", STRONG, p.dim).key("toggle-pause");
    }
    if s.browse_update().is_some() {
        return label(title, STRONG, p.dim).key("toggle-pause");
    }
    button(title, p)
        .key("toggle-pause")
        .label(format!("{title} file"))
        .help("Applies to this file across all torrents")
        .on_press(move |s: &mut UiState| {
            if s.browse_update().is_none() {
                s.trigger_action(action.clone());
            }
        })
}

fn identity(s: &UiState, f: &BrowseFile, path: &str, p: Palette, kit: &Kit) -> El {
    let id = FileId::new(f.id);
    let managing = s.managing_file(id);
    let manage = actions::control(
        if managing { "Done" } else { "Manage" },
        p.accent,
        s.browse_update().is_none(),
        move |s: &mut UiState, tx: &mut Tx| s.toggle_file_options(id, tx),
    )
    .label(if managing {
        "Close file actions"
    } else {
        "Manage file"
    })
    .key("manage-file");
    let title = row()
        .w_full()
        .items_center()
        .gap(7.)
        .child(label("FILE", SMALL, p.dim))
        .child(if f.size == 0 && !f.paused {
            label("Empty file", CAPTION, p.dim)
        } else {
            file_status(f.paused, f.sources, p)
        })
        .child(el().grow(1.))
        .child(manage)
        .child(pause(s, f, p));
    let copy = actions::copy(kit, "SHA-256", &f.sha256, p).key("copy-digest");
    col()
        .w_full()
        .gap(8.)
        .px(14.)
        .py(13.)
        .fill(p.chrome)
        .child(title)
        .child(
            clipped(filename(path), TITLE, p.ink)
                .w_full()
                .truncate_middle()
                .help(path),
        )
        .child(
            row()
                .w_full()
                .items_center()
                .gap(7.)
                .child(label(ByteSize::new(f.size).to_string(), NUM, p.ink))
                .child(label("SHA-256", SMALL, p.dim))
                .child(
                    label(&f.sha256, NUM, p.dim)
                        .min_w(0.)
                        .shrink()
                        .truncate_middle()
                        .selectable(true),
                )
                .child(copy),
        )
}

fn options(
    s: &UiState,
    f: &BrowseFile,
    current: Option<&btdefrag_web_types::BrowseTorrent>,
    p: Palette,
) -> El {
    let id = FileId::new(f.id);
    let ready = s.browse_update().is_none();
    let mut body = col()
        .key("file-actions")
        .w_full()
        .px(14.)
        .py(12.)
        .gap(9.)
        .border_sides([0., 0., 1., 0.], p.line)
        .child(label(format!("{} bytes", number(f.size)), NUM, p.ink).selectable(true))
        .child(
            label(&f.sha256, NUM, p.dim)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        );
    if let Some(t) = current {
        body = body
            .child(label("CURRENT TORRENT", SMALL, p.dim).mt(4.))
            .child(label(&t.name, BODY, p.ink).w_full().wrap_anywhere())
            .child(
                actions::mutation(
                    s,
                    ActionKind::DetachTorrentFile {
                        hash: InfoHashHex::new(&t.info_hash),
                        file_id: id,
                    },
                    "Detach from this torrent",
                    "Detaching…",
                    p.warn,
                    ready,
                )
                .key(format!("detach-torrent-file-{id}")),
            );
    }
    body.child(label("ENTIRE LIBRARY", SMALL, p.dim).mt(4.))
        .child(
            row()
                .flex_wrap()
                .gap(6.)
                .child(
                    actions::mutation(
                        s,
                        ActionKind::DetachFile(id),
                        "Detach all",
                        "Detaching…",
                        p.warn,
                        ready,
                    )
                    .key(format!("detach-file-{id}"))
                    .help("Detach this file from all torrents"),
                )
                .child(
                    actions::mutation(
                        s,
                        ActionKind::UnregisterFile(id),
                        "Unregister",
                        "Unregistering…",
                        p.bad,
                        ready,
                    )
                    .key(format!("unregister-file-{id}"))
                    .help("Stop tracking this file across all torrents"),
                ),
        )
}

pub(super) fn pane(
    s: &UiState,
    q: &BrowseQuery,
    page: &BrowsePage,
    kit: &Kit,
    p: Palette,
    compact: bool,
) -> El {
    let mut panel = col()
        .key("inspector-pane")
        .w_full()
        .h_full()
        .min_h(0.)
        .fill(p.base)
        .border_sides([0., 0., 0., 1.], p.line);
    if compact {
        let back = button(
            if q.info
                && page
                    .active
                    .as_ref()
                    .is_none_or(|t| TorrentStatus::parse(&t.state).is_pending_magnet())
            {
                "Back to results"
            } else {
                "Back to files"
            },
            p,
        )
        .on_press(UiState::dismiss_inspector);
        panel = panel.child(
            row()
                .w_full()
                .h(40.)
                .px(12.)
                .items_center()
                .child(back.key("back-to-files")),
        );
    }
    if let Some(t) = &page.active {
        let choices = selection::Choices::new(s, t, kit);
        let show_checks = !compact
            && !q.info
            && q.file.is_empty()
            && page.inspector.is_none()
            && s.selection().entry(page).is_none()
            && s.selection().len() > 0;
        if s.selection().reviewing() || show_checks {
            return panel.child(choices.review(p));
        }
        if let Some(entry) = s.selection().entry(page) {
            return panel.child(choices.inspector(entry, p));
        }
    }
    if q.info && q.view == BrowseView::Torrents {
        return panel.child(torrent::pane(s, page, kit, p, compact));
    }
    let Some(i) = page.inspector.as_ref() else {
        return panel.child(pane_message(
            if q.file.is_empty() {
                "Select a file to see its details"
            } else {
                "File no longer available"
            },
            p,
        ));
    };
    let f = &i.file;
    let path = i
        .paths
        .rows
        .iter()
        .find(|loc| !q.folder.is_empty() && loc.path.starts_with(&q.folder))
        .map(|loc| loc.path.as_str())
        .or_else(|| {
            page.files
                .rows
                .iter()
                .find(|r| r.id == f.id)
                .and_then(|a| a.path.as_deref())
        })
        .or_else(|| {
            page.members
                .rows
                .iter()
                .find(|m| m.file.as_ref().is_some_and(|a| a.id == f.id))
                .and_then(|m| m.disk_path.as_deref())
        })
        .or(f.path.as_deref())
        .unwrap_or(&f.sha256);
    // A window only knows its own rows. Never present a page subtotal as a file total.
    let active = (i.sources.next.is_none() && i.sources.previous.is_none()).then(|| {
        i.sources
            .rows
            .iter()
            .filter(|source| source.state == "seeding")
            .map(|source| &source.info_hash)
            .collect::<std::collections::HashSet<_>>()
            .len()
    });
    let sources = source_heading(f.sources as usize, active, p);
    let mut list = flex()
        .w_full()
        .key(format!("inspector-{}", f.sha256))
        .scroll(Default::default());
    if s.managing_file(FileId::new(f.id)) {
        let current = page.active.as_ref().filter(|t| {
            i.sources.rows.iter().any(|r| r.info_hash == t.info_hash)
                || page
                    .members
                    .rows
                    .iter()
                    .any(|m| m.file.as_ref().is_some_and(|linked| linked.id == f.id))
        });
        list = list.child(options(s, f, current, p));
    }
    if f.size > 0 {
        list = list.child(sources).child(separator(p));
    }
    if f.size > 0 && i.sources.rows.is_empty() {
        list = list.child(label("No source torrent", BODY, p.dim).px(14.).py(14.));
    }
    // Keep every original slot and its coverage, including repeated content
    // in one torrent. Source pages may start in the middle of a group.
    for group in i.sources.rows.chunk_by(|a, b| a.info_hash == b.info_hash) {
        let current = page
            .active
            .as_ref()
            .is_some_and(|t| t.info_hash == group[0].info_hash);
        list = list.child(entry(group, &f.sha256, current, p));
    }
    list = list.child(pager(&i.sources, Window::Sources, "sources", p));
    let full = (i.paths.previous.is_none() && i.paths.next.is_none()).then(|| {
        i.paths
            .rows
            .iter()
            .filter(|loc| PathSize::at(loc, f.size) == PathSize::Full)
            .count()
    });
    let header = path_heading(f.locations as usize, full, p);
    list = list.child(header).child(separator(p));
    for loc in &i.paths.rows {
        list = list.child(location(loc, f.size, p));
    }
    list = list.child(pager(&i.paths, Window::Paths, "paths", p));
    panel
        .child(identity(s, f, path, p, kit).key("file-identity"))
        .child(list)
}

fn entry(group: &[FileTorrentRef], sha: &str, current: bool, p: Palette) -> El {
    let source = &group[0];
    let member = TorrentRefItem::from(source.clone());
    let mut item = source_entry(&member, source_title(&member, current, p), p)
        .key(format!("source-{}-{}", source.info_hash, source.file_index))
        .help(&source.info_hash)
        .child(
            label(&source.info_hash, NUM, p.dim)
                .w_full()
                .truncate_middle()
                .selectable(true),
        );
    for slot in group {
        item = item.child(source_slot(&TorrentRefItem::from(slot.clone()), true, p));
    }
    if current {
        item.fill(p.stripe)
    } else {
        go(
            action(item, p).label(format!("Open source {}", source.name)),
            Go::Source {
                torrent: source.info_hash.clone(),
                file: sha.to_owned(),
            },
        )
    }
}
