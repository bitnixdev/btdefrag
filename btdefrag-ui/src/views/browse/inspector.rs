use super::*;
use crate::domain::{ActionKind, FileId};
use btdefrag_web_types::{BrowseFile, FileTorrentRef, LocationSnapshot, LocationState};

fn pause(s: &UiState, f: &BrowseFile, p: Palette) -> El {
    let id = FileId::new(f.id);
    let (title, action) = if f.paused {
        ("Resume", ActionKind::ResumeFile(id))
    } else {
        ("Pause", ActionKind::PauseFile(id))
    };
    if s.is_action_pending(&action.key()) {
        return label("Saving…", STRONG, p.dim);
    }
    if s.browse_loading() {
        return label(title, STRONG, p.dim).key("toggle-pause");
    }
    button(title, p)
        .key("toggle-pause")
        .label(format!("{title} file"))
        .help("Applies to this file across all torrents")
        .on_press(move |s: &mut UiState| {
            if !s.browse_loading() {
                s.trigger_action(action.clone());
            }
        })
}

fn identity(s: &UiState, f: &BrowseFile, path: &str, p: Palette, kit: &Kit) -> El {
    let (state, color) = if f.paused {
        ("Paused", p.idle)
    } else if f.sources == 0 {
        ("Unmatched", p.warn)
    } else if f.sources > 1 {
        ("Shared", p.good)
    } else {
        ("Linked", p.dim)
    };
    let mut title = row()
        .w_full()
        .items_center()
        .gap(7.)
        .child(label("FILE", SMALL, p.dim))
        .child(dot(color))
        .child(label(state, STRONG, color))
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
    let digest = f.sha256.clone();
    let copy = action(
        row()
            .size(22., 22.)
            .items_center()
            .justify_center()
            .radius(3.),
        p,
    )
    .key("copy-digest")
    .label("Copy SHA-256")
    .help("Copy SHA-256")
    .child(icon(kit.glyph.copy, 15.).color(p.dim))
    .on_press(move |_: &mut UiState, tx: &mut Tx| {
        tx.copy_then(digest.clone(), |s: &mut UiState, result, _| {
            s.hash_copied(result.is_ok())
        });
    });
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
    let Some(i) = page.inspector.as_ref() else {
        return panel.child(message(
            if q.file.is_empty() {
                "Select a linked file"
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
    let mut sources = section("SOURCE TORRENTS", f.sources as usize, p)
        .help("Distinct torrents. Each original entry has its own piece coverage.");
    if !i.sources.rows.is_empty() && i.sources.next.is_none() && i.sources.previous.is_none() {
        let active = i
            .sources
            .rows
            .iter()
            .filter(|source| source.state == "seeding")
            .map(|source| &source.info_hash)
            .collect::<std::collections::HashSet<_>>()
            .len();
        sources =
            sources
                .child(el().grow(1.))
                .child(label(format!("{active} seeding"), CAPTION, p.dim));
    }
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
    let mut header = section("DISK PATHS", f.locations as usize, p)
        .help("Size on disk is independent of piece verification.");
    if i.paths.previous.is_none() && i.paths.next.is_none() {
        let full = i
            .paths
            .rows
            .iter()
            .filter(|loc| PathSize::at(loc, f.size) == PathSize::Full)
            .count();
        header =
            header
                .child(el().grow(1.))
                .child(label(format!("{full} full size"), CAPTION, p.dim));
    }
    list = list.child(header).child(separator(p));
    for loc in &i.paths.rows {
        list = list.child(location(loc, f.size, p));
    }
    list = list.child(pager(&i.paths, Window::Paths, "paths", p));
    panel.child(identity(s, f, path, p, kit)).child(list)
}

fn entry(source: &FileTorrentRef, sha: &str, current: bool, p: Palette) -> El {
    let color = p.swarm(TorrentStatus::parse(&source.state));
    let title = row()
        .w_full()
        .items_center()
        .gap(6.)
        .child(dot(color))
        .child(
            clipped(&source.name, NAME, if current { p.ink } else { p.accent }).truncate_middle(),
        )
        .child(label(
            TorrentMetaVersion::parse(&source.meta_version).label(),
            SMALL,
            p.dim,
        ))
        .child(el().grow(1.))
        .child(if current {
            label("CURRENT", SMALL, p.dim)
        } else {
            icon(&NEXT, 15.).color(p.accent)
        });
    let mut item = col()
        .w_full()
        .px(13.)
        .py(10.)
        .gap(6.)
        .border_sides([0., 0., 1., 0.], p.line)
        .key(format!("source-{}-{}", source.info_hash, source.file_index))
        .help(&source.info_hash)
        .child(title)
        .child(
            row()
                .w_full()
                .items_center()
                .gap(7.)
                .child(label(&source.state, STRONG, color))
                .child(clipped(
                    format!(
                        "{} · {} uploaded",
                        count(source.peer_count, "peer"),
                        ByteSize::new(source.uploaded)
                    ),
                    CAPTION,
                    p.dim,
                )),
        )
        .child(
            label(&source.path_in_torrent, NUM, p.dim)
                .w_full()
                .wrap_anywhere(),
        );
    if source.total_pieces > 0 {
        item = item.child(
            row()
                .w_full()
                .gap(8.)
                .items_center()
                .child(coverage(source.have_pieces, source.total_pieces, p, 60.))
                .child(clipped(
                    format!("{}/{} pieces", source.have_pieces, source.total_pieces),
                    NUM,
                    p.dim,
                )),
        );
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

fn location(loc: &LocationSnapshot, expected: i64, p: Palette) -> El {
    let state = PathSize::at(loc, expected);
    let mut meta =
        row()
            .w_full()
            .items_center()
            .gap(8.)
            .child(label(state.label(), STRONG, p.path(state)));
    if let LocationState::Present(bytes) = loc.state {
        meta = meta.child(clipped(
            format!("{} on disk", ByteSize::new(bytes as i64)),
            CAPTION,
            p.dim,
        ));
    }
    if let Some(end) = loc.path.rfind('/')
        && loc.path.starts_with('/')
    {
        let folder = &loc.path[..=end];
        let link = action(row().items_center().gap(5.).h(22.).px(4.).radius(3.), p)
            .key(format!("folder-{}", loc.path))
            .label(format!("Browse folder {folder}"))
            .child(icon(&FOLDER, 14.).color(p.accent))
            .child(label("Folder", STRONG, p.accent));
        meta = meta.child(el().grow(1.)).child(go(
            link,
            Go::Location(if folder == "/" {
                String::new()
            } else {
                folder.to_owned()
            }),
        ));
    }
    row()
        .w_full()
        .gap(8.)
        .px(13.)
        .py(8.)
        .border_sides([0., 0., 1., 0.], p.line)
        .child(icon(&DRIVE, 15.).color(p.dim))
        .child(
            flex()
                .gap(5.)
                .child(
                    label(&loc.path, NUM, p.ink)
                        .w_full()
                        .wrap_anywhere()
                        .selectable(true),
                )
                .child(meta),
        )
}
