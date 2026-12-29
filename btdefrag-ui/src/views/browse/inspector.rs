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
    let mut title = row()
        .w_full()
        .items_center()
        .gap(7.)
        .child(label("FILE", SMALL, p.dim))
        .child(file_status(f.paused, f.sources, p))
        .child(el().grow(1.));
    if let Some(hash) = FileHash::parse(&f.sha256) {
        title = title.child(
            button("Details", p)
                .label("File details")
                .key("file-details")
                .on_press(move |s: &mut UiState, tx: &mut Tx| {
                    s.navigate(Route::FileDetail(hash.clone()), true, tx);
                }),
        );
    }
    let copy = actions::copy(kit, "SHA-256", &f.sha256, p).key("copy-digest");
    col()
        .w_full()
        .gap(8.)
        .px(14.)
        .py(13.)
        .fill(p.chrome)
        .child(title.child(pause(s, f, p)))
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
                        .truncate_middle()
                        .selectable(true),
                )
                .child(copy),
        )
}

pub(super) fn pane(
    s: &UiState,
    q: &BrowseQuery,
    page: &BrowsePage,
    kit: &Kit,
    p: Palette,
    w: f32,
    compact: bool,
) -> El {
    let mut panel = col()
        .key("inspector-pane")
        .w(w)
        .h_full()
        .min_h(0.)
        .fill(p.base)
        .border_sides([0., 0., 0., 1.], p.line);
    if compact {
        let back = if q.view == BrowseView::Files {
            Pane::Results
        } else {
            Pane::Contents
        };
        panel = panel.child(
            row()
                .w_full()
                .h(40.)
                .px(12.)
                .items_center()
                .child(show("Back to files", back, p).key("back-to-files")),
        );
    }
    if let Some(t) = &page.active {
        let choices = selection::Choices::new(s, t, kit);
        if s.selection().reviewing() {
            return panel.child(choices.review(p));
        }
        if let Some(entry) = s.selection().entry(page) {
            return panel.child(choices.inspector(entry, p));
        }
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
        .scroll(Default::default())
        .child(sources)
        .child(separator(p));
    if i.sources.rows.is_empty() {
        list = list.child(label("No source torrent", BODY, p.dim).px(14.).py(14.));
    }
    for source in &i.sources.rows {
        let current = page
            .active
            .as_ref()
            .is_some_and(|t| t.info_hash == source.info_hash);
        list = list.child(entry(source, &f.sha256, current, p));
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
        list = list.child(location(loc, f.size, p, s.route()));
    }
    list = list.child(pager(&i.paths, Window::Paths, "paths", p));
    panel
        .child(identity(s, f, path, p, kit).key("file-identity"))
        .child(list)
}

fn entry(source: &FileTorrentRef, sha: &str, current: bool, p: Palette) -> El {
    let member = TorrentRefItem::from(source.clone());
    let item = source_entry(&member, source_title(&member, current, p), p)
        .key(format!("source-{}-{}", source.info_hash, source.file_index))
        .help(&source.info_hash)
        .child(source_slot(&member, false, p));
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
