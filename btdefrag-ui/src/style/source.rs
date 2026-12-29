//! A file can have several original entries per source, each with its own coverage.
use super::*;
use crate::domain::TorrentRefItem;
use rune::icon;

pub(crate) fn source_heading(total: usize, active: Option<usize>, p: Palette) -> El {
    let mut heading = section("Source torrents", total, p)
        .help("Distinct torrents. Each original entry has its own piece coverage.");
    if let Some(n) = active {
        heading = heading.child(el().grow(1.)).child(label(
            format!("{} seeding", number(n)),
            CAPTION,
            p.dim,
        ));
    }
    heading
}

pub(crate) fn path_heading(total: usize, full: Option<usize>, p: Palette) -> El {
    let mut heading =
        section("Disk paths", total, p).help("Size on disk is independent of piece verification.");
    if let Some(n) = full {
        heading = heading.child(el().grow(1.)).child(label(
            format!("{} full size", number(n)),
            CAPTION,
            p.dim,
        ));
    }
    heading
}

pub(crate) fn source_title(source: &TorrentRefItem, current: bool, p: Palette) -> El {
    let mut title = row()
        .w_full()
        .items_center()
        .gap(6.)
        .child(dot(p.swarm(source.status)))
        .child(
            clipped(&source.name, NAME, if current { p.ink } else { p.accent }).truncate_middle(),
        );
    if source.meta_version.is_known() {
        title = title.child(label(source.meta_version.label(), SMALL, p.dim));
    }
    title.child(el().grow(1.)).child(if current {
        label("CURRENT", SMALL, p.dim)
    } else {
        icon(&NEXT, 15.).color(p.accent)
    })
}

pub(crate) fn source_entry(source: &TorrentRefItem, title: El, p: Palette) -> El {
    col()
        .w_full()
        .px(13.)
        .py(10.)
        .gap(6.)
        .fill(p.base)
        .border_sides([0., 0., 1., 0.], p.line)
        .child(title)
        .child(
            row()
                .w_full()
                .items_center()
                .gap(7.)
                .child(label(source.status.label(), STRONG, p.swarm(source.status)))
                .child(clipped(
                    format!(
                        "{} · {} uploaded",
                        count(source.peer_count, "peer"),
                        source.uploaded
                    ),
                    CAPTION,
                    p.dim,
                )),
        )
}

pub(crate) fn source_slot(source: &TorrentRefItem, numbered: bool, p: Palette) -> El {
    let pieces = source.pieces;
    let mut slot = col().w_full().gap(6.).child(
        label(&source.path_in_torrent, NUM, p.dim)
            .w_full()
            .wrap_anywhere(),
    );
    if numbered || pieces.is_partial() || pieces.is_complete() {
        let mut bar = row().w_full().items_center().gap(8.).flex_wrap();
        if numbered {
            bar = bar.child(label(format!("File #{}", source.file_index), NUM, p.dim));
        }
        slot = slot.child(bar.child(piece_meter(pieces, 60., p)).child(label(
            format!("{pieces} pieces"),
            NUM,
            p.dim,
        )));
    }
    slot
}
