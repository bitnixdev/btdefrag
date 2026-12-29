//! Content identity and physical copies are independent of per-source piece coverage.
use super::*;
use crate::domain::{ByteSize, FileHash, FileViewData, TorrentRefItem, TorrentStatus};
use crate::state::BrowseAction;
use btdefrag_web_types::{BrowseQuery, BrowseView, LocationSnapshot, LocationState};
use std::collections::HashMap;

pub(super) fn link(title: &str, route: Route) -> El {
    let p = Palette::browse();
    action(
        label(title, NAME, p.accent)
            .min_w(0.)
            .max_w_full()
            .wrap_anywhere(),
        p,
    )
    .label(title)
    .href(route.canonical_path())
    .on_press(move |s: &mut UiState, tx: &mut Tx| {
        s.navigate(route.clone(), true, tx);
    })
}

pub(super) fn file_link(name: &str, hash: Option<&FileHash>) -> El {
    if let Some(hash) = hash {
        link(name, Route::FileDetail(hash.clone()))
    } else {
        label(name, NAME, Palette::browse().ink)
            .w_full()
            .wrap_anywhere()
    }
}

pub(super) fn file_status(paused: bool, sources: i64, p: Palette) -> El {
    if paused {
        status("Paused", p.idle)
    } else if sources == 0 {
        status("Unmatched", p.warn)
    } else if sources > 1 {
        status("Shared", p.good)
    } else {
        status("Linked", p.dim)
    }
}

pub(super) fn copy_hash(kit: &Kit, digest: &str, p: Palette) -> El {
    let digest = digest.to_owned();
    action(
        row()
            .size(22., 22.)
            .items_center()
            .justify_center()
            .radius(3.),
        p,
    )
    .label("Copy SHA-256")
    .help("Copy SHA-256")
    .child(icon(kit.glyph.copy, 15.).color(p.dim))
    .on_press(move |_: &mut UiState, tx: &mut Tx| {
        tx.copy_then(digest.clone(), |s: &mut UiState, result, _| {
            s.hash_copied(result.is_ok())
        });
    })
}

pub(super) fn location(loc: &LocationSnapshot, expected: i64, p: Palette, route: &Route) -> El {
    let size = PathSize::at(loc, expected);
    let mut meta =
        row()
            .w_full()
            .items_center()
            .gap(8.)
            .child(label(size.label(), STRONG, p.path(size)));
    if let LocationState::Present(bytes) = loc.state {
        if matches!(route, Route::FileDetail(_))
            && matches!(size, PathSize::Short(_) | PathSize::Oversized)
        {
            meta = meta.flex_wrap().child(
                label(format!("{} on disk", count(bytes, "byte")), NUM, p.dim).selectable(true),
            );
        } else {
            meta = meta.child(
                clipped(
                    format!("{} on disk", ByteSize::new(bytes as i64)),
                    CAPTION,
                    p.dim,
                )
                .help(format!("{} on disk", count(bytes, "byte"))),
            );
        }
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
        let folder = if folder == "/" {
            String::new()
        } else {
            folder.to_owned()
        };
        let link = if let Route::FileDetail(hash) = route {
            let route = Route::browse(BrowseQuery {
                folder,
                view: BrowseView::Files,
                file: hash.full().to_owned(),
                ..Default::default()
            });
            link.href(route.canonical_path())
                .on_press(move |s: &mut UiState, tx: &mut Tx| {
                    s.navigate(route.clone(), true, tx);
                })
        } else {
            link.on_press(move |s: &mut UiState, tx: &mut Tx| {
                s.browse(BrowseAction::Location(folder.clone()), tx);
            })
        };
        meta = meta.child(el().grow(1.)).child(link);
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

pub struct FileDetailView;

impl View for FileDetailView {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        match state.file() {
            LoadState::Idle | LoadState::Loading => {
                loading(kit, "Loading file…").key("file-loading")
            }
            LoadState::NotFound(msg) => error("File not found", msg).key("file-not-found"),
            LoadState::Unavailable(msg) | LoadState::Error(msg) => {
                error("Cannot load file", msg).key("file-error")
            }
            LoadState::Ready(data) => detail(kit, state, data, width(cx)),
        }
    }
}

fn detail(kit: &Kit, state: &UiState, data: &FileViewData, width: f32) -> El {
    let p = Palette::browse();
    let f = &data.file;
    // Keep the original source order and every slot, including repeated content.
    let mut positions = HashMap::new();
    let mut groups = Vec::<Vec<&TorrentRefItem>>::new();
    for source in &f.torrents {
        let index = positions.entry(&source.info_hash).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[*index].push(source);
    }
    let summary = line()
        .child(label("FILE", SMALL, p.dim))
        .child(file_status(f.paused, groups.len() as i64, p))
        .child(label(
            format!("{}  ·  {} bytes", f.size, data.size),
            NUM,
            p.ink,
        ));
    let actions = || actions::file_actions(state, f.id, f.paused, None);
    let mut header = item().fill(p.chrome).gap(8.).py(13.);
    header = if width >= 620. {
        header.child(summary.child(el().grow(1.)).child(actions()))
    } else {
        header.child(summary)
    };
    header = header.child(
        label(
            f.display_name(),
            if width < 450. { TITLE } else { HEADING },
            p.ink,
        )
        .w_full()
        .wrap_anywhere(),
    );
    if let Some(hash) = &f.sha256 {
        header = header.child(
            row()
                .w_full()
                .gap(7.)
                .items_center()
                .child(label("SHA-256", SMALL, p.dim))
                .child(
                    label(hash.full(), NUM, p.dim)
                        .min_w(0.)
                        .shrink()
                        .wrap_anywhere()
                        .selectable(true),
                )
                .child(copy_hash(kit, hash.full(), p).key("copy-sha256")),
        );
    }
    if width < 620. {
        header = header.child(actions());
    }
    let full = data
        .locations
        .iter()
        .filter(|loc| PathSize::at(loc, data.size) == PathSize::Full)
        .count();
    let mut main = col()
        .w_full()
        .child(header)
        .child(path_heading(data.locations.len(), Some(full), p))
        .child(separator(p));
    if data.locations.is_empty() {
        main = main.child(empty("No tracked paths").key("locations-empty"));
    }
    for loc in &data.locations {
        main = main.child(location(loc, data.size, p, state.route()));
    }
    let active = groups
        .iter()
        .filter(|g| g[0].status == TorrentStatus::Seeding)
        .count();
    let mut sources = col()
        .w_full()
        .child(source_heading(groups.len(), Some(active), p))
        .child(separator(p));
    if groups.is_empty() {
        sources = sources.child(empty("No torrent references this file.").key("swarms-empty"));
    }
    for members in groups {
        sources = sources.child(swarm(&members, p));
    }
    columns(width, main.key("file-view"), sources)
}

fn swarm(members: &[&TorrentRefItem], p: Palette) -> El {
    let source = members[0];
    let hash = &source.info_hash;
    let route = Route::TorrentDetail(hash.clone());
    let title = action(source_title(source, false, p), p)
        .key(format!("swarm-link-{}", hash.full()))
        .label(source.accessible_label())
        .href(route.canonical_path())
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.navigate(route.clone(), true, tx);
        });
    source_entry(source, title, p)
        .key(format!("swarm-{}", hash.full()))
        .child(
            label(hash.full(), NUM, p.dim)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        )
        .children(members.iter().map(|member| source_slot(member, true, p)))
}
