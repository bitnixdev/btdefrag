use btdefrag_web_types::LocationState;
use rune::{El, Tx, col, el, icon, row};
use rune_kit_core::Kit;

use super::{
    file::{PathSize, SeedFile},
    jump,
    model::Preview,
    relocate,
    style::*,
};
use crate::domain::{ByteSize, FileViewData};

pub(super) fn pane(s: &Preview, f: &FileViewData, p: Palette, kit: &Kit, w: f32) -> El {
    let name = s
        .nav
        .filters
        .disk_name(f)
        .map(str::to_owned)
        .unwrap_or_else(|| f.file.display_name());
    let color = p.status(f.status());
    let title = col()
        .w_full()
        .gap(8.0)
        .px(15.0)
        .py(13.0)
        .fill(p.chrome)
        .child(
            row()
                .w_full()
                .items_center()
                .gap(7.0)
                .child(label("FILE", SMALL, p.dim))
                .child(dot(color))
                .child(label(f.status().label(), STRONG, color))
                .child(el().grow(1.0))
                .child(pause(f, p)),
        )
        .child(label(name, TITLE, p.ink).w_full().wrap_anywhere())
        .child(
            row()
                .items_center()
                .gap(7.0)
                .w_full()
                .child(label(f.file.size.to_string(), NUM, p.ink))
                .child(label("SHA-256", SMALL, p.dim))
                .child(clipped(f.digest(), NUM, p.dim).selectable(true))
                .child(copy(s, f, p, kit)),
        );
    col()
        .w(w)
        .h_full()
        .min_h(0.0)
        .fill(p.base)
        .border_sides([0.0, 0.0, 0.0, 1.0], p.line)
        .child(title)
        .child(relocate::notice(s, f, p))
        .child(
            flex()
                .w_full()
                .key(format!("detail-{}", f.digest()))
                .scroll(Default::default())
                .child(torrents(s, f, p))
                .child(paths(s, f, p)),
        )
}

pub(super) fn pause(f: &FileViewData, p: Palette) -> El {
    let name = if f.file.paused { "Resume" } else { "Pause" };
    button(name, p)
        .label(format!("{name} file"))
        .key("toggle-pause")
        .help("Applies to this sample file across all torrents")
        .on_press(Preview::pause)
}

pub(super) fn copy(s: &Preview, f: &FileViewData, p: Palette, kit: &Kit) -> El {
    let digest = f.digest().to_owned();
    let (glyph, ink, help) = match s.copied {
        None => (kit.glyph.copy, p.dim, "Copy SHA-256"),
        Some(true) => (kit.glyph.check, p.good, "Copied SHA-256"),
        Some(false) => (kit.glyph.close, p.bad, "Clipboard unavailable"),
    };
    action(
        row()
            .size(22.0, 22.0)
            .items_center()
            .justify_center()
            .radius(3.0),
        p,
    )
    .key("copy-digest")
    .label(help)
    .help(help)
    .child(icon(glyph, 15.0).color(ink))
    .on_press(move |_: &mut Preview, tx: &mut Tx| {
        let original = digest.clone();
        tx.copy_then(digest.clone(), move |s: &mut Preview, result, _| {
            if s.selected().is_some_and(|f| f.digest() == original) {
                s.copied = Some(result.is_ok());
            }
        });
    })
}

pub(super) fn paths(s: &Preview, f: &FileViewData, p: Palette) -> El {
    let mut list = col().w_full().child(separator(p)).child(
        section("DISK PATHS", f.locations.len(), p)
            .child(el().grow(1.0))
            .child(label(format!("{} full size", f.full()), CAPTION, p.dim))
            .help(
                "Full size means the observed length matches. See each torrent for piece coverage.",
            ),
    );
    let highlight = s
        .nav
        .filters
        .location(f)
        .filter(|_| s.nav.filters.files_scoped());
    let mut locations: Vec<_> = f.locations.iter().enumerate().collect();
    locations.sort_by_key(|(_, loc)| highlight != Some(loc));
    for (index, loc) in locations {
        let state = PathSize::at(loc, f.size);
        let mut item = flex().gap(5.0).child(
            label(&loc.path, NUM, p.ink)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        );
        let mut meta =
            row()
                .items_center()
                .gap(8.0)
                .child(label(state.label(), STRONG, p.path(state)));
        if let LocationState::Present(n) = loc.state {
            meta = meta.child(label(
                format!("{} on disk", ByteSize::new(n as i64)),
                CAPTION,
                p.dim,
            ));
        }
        let path = loc.path.clone();
        let dir = super::catalog::directory(&path).to_owned();
        meta = meta.w_full().flex_wrap().child(el().grow(1.)).child(
            action(row().h(22.).items_center().gap(4.), p)
                .key(format!("show-folder-{index}"))
                .label(format!("Browse folder {dir}"))
                .child(icon(&FOLDER, 14.).color(p.accent))
                .child(label("Folder", STRONG, p.accent))
                .on_press(move |s: &mut Preview, tx: &mut Tx| s.follow_folder(dir.clone(), tx)),
        );
        if state == PathSize::Full {
            meta = meta.child(
                button("Move", p)
                    .h(22.)
                    .key(format!("move-{index}"))
                    .label(format!("Move {path}"))
                    .on_press(move |s: &mut Preview| {
                        s.movement = Some(relocate::Draft::new(path.clone()));
                    }),
            );
        }
        item = item.child(meta);
        list = list.child(
            row()
                .w_full()
                .px(14.0)
                .py(9.0)
                .gap(8.0)
                .child(icon(&DRIVE, 15.0).color(if highlight == Some(loc) {
                    p.accent
                } else {
                    p.dim
                }))
                .child(item)
                .border_sides([1.0, 0.0, 0.0, 0.0], p.line),
        );
    }
    list
}

pub(super) fn torrents(s: &Preview, f: &FileViewData, p: Palette) -> El {
    let (active, total) = f.views();
    let mut list = col().w_full().child(separator(p)).child(
        section("SOURCE TORRENTS", total, p)
            .child(el().grow(1.0))
            .child(label(format!("{active} seeding"), CAPTION, p.dim)),
    );
    if total == 0 {
        return list.child(label("No linked torrent", BODY, p.dim).px(14.0).py(9.0));
    }
    for r in f.swarms() {
        let here = r.info_hash == s.focus.base;
        let mut name = row()
            .w_full()
            .items_center()
            .gap(6.0)
            .child(dot(p.swarm(r.status)))
            .child(clipped(&r.name, NAME, if here { p.ink } else { p.accent }))
            .child(label(r.meta_version.label(), SMALL, p.dim))
            .child(el().grow(1.0));
        name = if here {
            name.child(label("CURRENT", SMALL, p.dim))
        } else {
            name.child(icon(&NEXT, 15.0).color(p.accent))
        };
        let mut entry = col()
            .w_full()
            .px(14.0)
            .py(10.0)
            .gap(6.0)
            .border_sides([1.0, 0.0, 0.0, 0.0], p.line)
            .child(name)
            .child(
                row()
                    .items_center()
                    .gap(7.0)
                    .child(label(r.status.label(), CAPTION, p.swarm(r.status)))
                    .child(label(
                        format!("{} peers · {} uploaded", r.peer_count, r.uploaded),
                        CAPTION,
                        p.dim,
                    )),
            );
        for link in f
            .file
            .torrents
            .iter()
            .filter(|l| l.info_hash == r.info_hash)
        {
            let pieces = link.pieces;
            let ink = if pieces.is_complete() { p.good } else { p.warn };
            let mut bar = row().w_full().items_center().gap(8.0);
            if pieces.is_complete() || pieces.is_partial() {
                bar = bar
                    .child(meter(pieces.fraction(), ink, p, 60.0))
                    .child(label(piece_percent(pieces), NUM, ink));
            }
            entry = entry
                .child(clipped(&link.path_in_torrent, NUM, p.dim))
                .child(bar.child(label(format!("{pieces} pieces"), NUM, p.dim)));
        }
        if here {
            entry = entry.fill(p.stripe);
        } else {
            entry = jump(entry, r, f, p).key(format!("jump-{}", r.info_hash.short()));
        }
        list = list.child(entry.help(r.info_hash.full()));
    }
    list
}
