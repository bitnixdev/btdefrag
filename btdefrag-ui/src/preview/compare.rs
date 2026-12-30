use rune::{Color, El, Tx, col, el, icon, row};
use rune_kit_core::Kit;

use super::{
    Design, chooser, detail,
    file::SeedFile,
    model::{Focus, Link, Preview, amount, bytes, count},
    open_file,
    style::*,
};
use crate::domain::{ByteSize, FileViewData, TorrentRefItem};

pub(super) struct Partition<'a> {
    pub left: Vec<&'a FileViewData>,
    pub both: Vec<&'a FileViewData>,
    pub right: Vec<&'a FileViewData>,
}

impl<'a> Partition<'a> {
    pub fn of(s: &'a Preview, other: &TorrentRefItem) -> Self {
        let mut set = Self {
            left: Vec::new(),
            both: Vec::new(),
            right: Vec::new(),
        };
        for f in &s.files {
            match (f.in_torrent(&s.focus.base), f.in_torrent(&other.info_hash)) {
                (true, true) => set.both.push(f),
                (true, false) => set.left.push(f),
                (false, true) => set.right.push(f),
                _ => {}
            }
        }
        set
    }
}

pub(super) fn view(s: &Preview, p: Palette, kit: &Kit, w: f32, h: f32) -> El {
    let links = s.links(&s.focus.base);
    let wide = w >= 900.0;
    let rail = if wide {
        (w * 0.205).clamp(230.0, 310.0)
    } else {
        0.0
    };
    if s.picking_other && !wide {
        return candidates(s, p, &links, w);
    }
    let Some(other) = s.other() else {
        return flex()
            .w_full()
            .items_center()
            .justify_center()
            .gap(12.0)
            .child(label(
                "A second torrent is needed for comparison",
                NAME,
                p.dim,
            ))
            .child(chooser(p));
    };
    let sets = Partition::of(s, other);
    let mut page = row().w_full();
    if wide {
        page = page.child(candidates(s, p, &links, rail));
    }
    let mut board = flex().h_full();
    // Keep a full file row usable below the pinned pair, even in landscape.
    let side_by_side = w >= 560.0;
    let min_height = if side_by_side { 210.0 } else { 265.0 };
    let pin_summary = wide || h >= min_height;
    if !pin_summary {
        board = board.key("compact-comparison").scroll(Default::default());
    }
    let swap = button("Swap", p)
        .key("swap")
        .on_press(|s: &mut Preview, tx: &mut Tx| {
            if let Some(id) = s.focus.other.clone() {
                let mut next = s.focus.clone();
                next.other = Some(next.base);
                next.base = id;
                s.navigate(next, tx);
            }
        });
    let a = identity(s, s.base(), "A", p.accent, p, wide);
    let b = identity(s, other, "B", p.idle, p, wide);
    if wide {
        board = board.child(
            row()
                .w_full()
                .items_center()
                .padding(14.0)
                .gap(12.0)
                .child(a)
                .child(swap)
                .child(b),
        );
    } else {
        let names = if side_by_side {
            row()
                .items_center()
                .child(flex().w(0.0).child(a))
                .child(flex().w(0.0).child(b))
        } else {
            col().child(a).child(b)
        };
        board = board
            .child(
                row()
                    .w_full()
                    .h(41.0)
                    .px(12.0)
                    .items_center()
                    .justify_between()
                    .child(change_base(p))
                    .child(swap)
                    .child(
                        button("Change B", p)
                            .key("choose-other")
                            .on_press(|s: &mut Preview| s.picking_other = true),
                    ),
            )
            .child(names.w_full().px(14.0).pt(5.0).pb(10.0).gap(7.0));
    }
    let parts = [
        ("Only A", &sets.left, p.accent),
        ("In both", &sets.both, p.good),
        ("Only B", &sets.right, p.idle),
    ];
    let mut bar = row().w_full().h(10.0).radius(4.0).fill(p.line);
    for (title, files, color) in parts {
        let n = bytes(files);
        if n > 0 {
            bar = bar.child(
                el().grow(n as f32)
                    .h_full()
                    .fill(color)
                    .help(format!("{title} · {}", amount(files))),
            );
        }
    }
    let union = bytes(&sets.left) + bytes(&sets.both) + bytes(&sets.right);
    let mut totals = row()
        .w_full()
        .items_center()
        .gap(8.0)
        .flex_wrap()
        .child(label(
            format!("{} shared", ByteSize::new(bytes(&sets.both))),
            NAME,
            p.good,
        ))
        .child(el().grow(1.0))
        .child(
            label(format!("{} combined", ByteSize::new(union)), CAPTION, p.dim)
                .help("Total size of distinct files across both torrents"),
        );
    if union > 0 {
        totals = totals.child(
            label(
                format!("{} overlap", overlap(bytes(&sets.both), union)),
                STRONG,
                p.ink,
            )
            .help("Shared bytes divided by the combined size, counting each file once"),
        );
    }
    board = board
        .child(
            col()
                .w_full()
                .gap(7.0)
                .px(14.0)
                .pb(14.0)
                .child(bar)
                .child(totals),
        )
        .child(separator(p));
    // A single row carries both names, so renamed files stay aligned on scroll.
    let mut listing = if pin_summary {
        flex().scroll(Default::default())
    } else {
        col()
    };
    listing = listing
        .w_full()
        .key(format!(
            "pair-{}-{}",
            s.focus.base.full(),
            other.info_hash.full()
        ))
        .child(shared(s, other, &sets.both, p, wide));
    let left = unique(s, s.base(), &sets.left, p.accent, p, wide);
    let right = unique(s, other, &sets.right, p.idle, p, wide);
    listing = if wide {
        listing.child(row().w_full().child(left).child(right))
    } else {
        listing.child(left).child(right)
    };
    board = board.child(listing);
    if wide && let Some(f) = s.selected() {
        board = board.child(dock(s, f, p, kit, h));
    }
    page.child(board)
}

fn change_base(p: Palette) -> El {
    button("Change A", p)
        .key("choose-torrent")
        .on_press(|s: &mut Preview| {
            s.choosing = true;
            s.nav.panel = super::navigator::Panel::Torrents;
        })
}

fn identity(
    s: &Preview,
    r: &TorrentRefItem,
    letter: &str,
    color: Color,
    p: Palette,
    wide: bool,
) -> El {
    let pane = if wide { flex() } else { col().w_full() };
    let mut pane = pane.gap(7.0).child(
        row()
            .w_full()
            .items_center()
            .gap(7.0)
            .child(
                row()
                    .size(21.0, 21.0)
                    .radius(5.0)
                    .fill(color)
                    .items_center()
                    .justify_center()
                    .child(label(letter, STRONG, p.base)),
            )
            .child(
                label(&r.name, if wide { TITLE } else { STRONG }, p.ink)
                    .wrap_anywhere()
                    .min_w(0.0)
                    .shrink(),
            )
            .child(icon(&NEXT, 14.0).color(color)),
    );
    if wide {
        pane = pane.child(
            row()
                .w_full()
                .items_center()
                .gap(6.0)
                .child(dot(p.swarm(r.status)))
                .child(label(r.status.label(), CAPTION, p.swarm(r.status)))
                .child(label(
                    format!(
                        "{} · {} peers · {} up",
                        r.meta_version.label(),
                        r.peer_count,
                        r.uploaded
                    ),
                    CAPTION,
                    p.dim,
                )),
        );
    }
    let id = r.info_hash.clone();
    let with = if letter == "A" {
        s.focus.other.clone()
    } else {
        Some(s.focus.base.clone())
    };
    action(pane, p)
        .label(format!("Browse {}", r.name))
        .key(format!("browse-{letter}"))
        .help(format!("Open {} in Browse", r.name))
        .on_press(move |s: &mut Preview, tx: &mut Tx| {
            let file = s
                .selected()
                .filter(|f| f.in_torrent(&id))
                .and_then(|f| f.file.sha256.clone());
            s.navigate(
                Focus {
                    design: Design::Browse,
                    base: id.clone(),
                    other: with.clone(),
                    file,
                },
                tx,
            );
        })
}

fn candidates(s: &Preview, p: Palette, links: &[Link<'_>], width: f32) -> El {
    let mut list = flex().w_full().scroll(Default::default());
    let mut separated = false;
    for link in links {
        let id = link.torrent.info_hash.clone();
        let active = Some(&id) == s.focus.other.as_ref();
        if link.files.is_empty() && !separated {
            list = list
                .child(separator(p))
                .child(label("NO FILES IN COMMON", SMALL, p.dim).px(13.0).py(10.0));
            separated = true;
        }
        let mut item = action(col().w_full().gap(6.0).px(14.0).py(10.0), p)
            .key(format!("pair-{}", id.short()))
            .label(format!("Compare with {}", link.torrent.name))
            .child(
                row()
                    .w_full()
                    .items_center()
                    .gap(8.0)
                    .child(clipped(
                        &link.torrent.name,
                        NAME,
                        if active { p.idle } else { p.ink },
                    ))
                    .child(el().grow(1.0))
                    .child(label(link.torrent.meta_version.label(), SMALL, p.dim)),
            );
        if !link.files.is_empty() {
            let count = link.files.len() as f32 / s.members(&s.focus.base).len() as f32;
            item = item.child(
                row()
                    .items_center()
                    .gap(7.0)
                    .w_full()
                    .child(label(amount(&link.files), CAPTION, p.dim))
                    .child(el().grow(1.0))
                    .child(meter((count * 60.).round(), p.good, p, 60.))
                    .help("Share of A's files present in B"),
            );
        }
        if active {
            item = item
                .fill(p.selected)
                .border_sides([0.0, 0.0, 0.0, 3.0], p.idle);
        }
        list = list
            .child(item.on_press(move |s: &mut Preview, tx: &mut Tx| s.compare(id.clone(), tx)));
    }
    let change = if s.picking_other {
        button("Close", p).on_press(|s: &mut Preview| s.picking_other = false)
    } else {
        change_base(p)
    };
    col()
        .w(width)
        .h_full()
        .fill(p.chrome)
        .border_sides([0.0, 1.0, 0.0, 0.0], p.line)
        .child(
            row()
                .w_full()
                .h(45.0)
                .items_center()
                .px(13.0)
                .justify_between()
                .child(label("COMPARE WITH", SMALL, p.dim))
                .child(change),
        )
        .child(separator(p))
        .child(list)
}

fn shared(
    s: &Preview,
    other: &TorrentRefItem,
    files: &[&FileViewData],
    p: Palette,
    wide: bool,
) -> El {
    let mut list = col().w_full().child(heading("In both", files, p.good, p));
    if files.is_empty() {
        return list.child(label("No shared files", BODY, p.dim).padding(14.0));
    }
    for f in files {
        let active = f.file.sha256 == s.focus.file;
        let mut line = if wide {
            row()
                .items_center()
                .child(occurrence(s.base(), f, p.accent, p, true))
                .child(
                    row()
                        .w(114.0)
                        .justify_center()
                        .items_center()
                        .gap(6.0)
                        .child(icon(&RELATED, 15.0).color(p.good))
                        .child(label(f.file.size.to_string(), NUM, p.dim)),
                )
                .child(occurrence(other, f, p.idle, p, true))
        } else {
            col()
                .gap(5.0)
                .child(occurrence(s.base(), f, p.accent, p, false))
                .child(occurrence(other, f, p.idle, p, false))
                .child(
                    row()
                        .items_center()
                        .gap(6.0)
                        .child(icon(&RELATED, 14.0).color(p.good))
                        .child(label(f.file.size.to_string(), NUM, p.dim))
                        .child(label(count(f.locations.len(), "path"), CAPTION, p.dim)),
                )
        };
        line = line
            .px(14.0)
            .py(10.0)
            .w_full()
            .border_sides([0.0, 0.0, 1.0, 0.0], p.line);
        if active {
            line = line
                .fill(p.base.mix(p.good, 0.09))
                .border_sides([0.0, 0.0, 0.0, 3.0], p.good);
        }
        list = list.child(open_file(line, f, p));
    }
    list
}

fn occurrence(r: &TorrentRefItem, f: &FileViewData, color: Color, p: Palette, wide: bool) -> El {
    let mut info = row()
        .items_center()
        .gap(7.0)
        .child(icon(&FILE, 14.0).color(color))
        .child(
            label(f.name_in(&r.info_hash), STRONG, p.ink)
                .shrink()
                .min_w(0.0)
                .wrap_anywhere(),
        )
        .child(el().grow(1.0));
    let n = f
        .file
        .torrents
        .iter()
        .filter(|m| m.info_hash == r.info_hash)
        .count();
    if n > 1 {
        info = info
            .child(label(format!("×{n}"), STRONG, color).help("Multiple paths in this torrent"));
    }
    if f.file.paused {
        info = info.child(label("Paused", CAPTION, p.idle));
    } else if let Some(pieces) = f.coverage(&r.info_hash) {
        let ink = if pieces.is_complete() { p.good } else { p.warn };
        info = info.child(
            label(piece_percent(pieces), NUM, ink).help(format!("{pieces} pieces in {}", r.name)),
        );
    }
    if wide {
        info.grow(1.0).shrink().min_w(0.0).w(0.0)
    } else {
        info.w_full()
    }
}

fn heading(title: &str, files: &[&FileViewData], color: Color, p: Palette) -> El {
    row()
        .items_center()
        .px(14.0)
        .h(36.0)
        .w_full()
        .gap(7.0)
        .fill(p.stripe)
        .child(dot(color))
        .child(clipped(title, NAME, color))
        .child(label(files.len().to_string(), NUM, p.ink))
        .child(el().grow(1.0))
        .child(label(ByteSize::new(bytes(files)).to_string(), NUM, p.dim))
}

fn unique(
    s: &Preview,
    r: &TorrentRefItem,
    files: &[&FileViewData],
    color: Color,
    p: Palette,
    wide: bool,
) -> El {
    let pane = if wide { flex().w(0.0) } else { col().w_full() };
    let mut items = pane
        .border_sides([0.0, 1.0, 0.0, 0.0], p.line)
        .child(heading(&format!("Only in {}", r.name), files, color, p));
    if files.is_empty() {
        items = items.child(label("All files shared", BODY, p.dim).padding(15.0));
    }
    for f in files {
        let mut item = row()
            .w_full()
            .gap(10.0)
            .px(14.0)
            .py(9.0)
            .items_center()
            .border_sides([0.0, 0.0, 1.0, 0.0], p.line)
            .child(icon(&FILE, 15.0).color(color))
            .child(
                flex()
                    .gap(5.0)
                    .child(clipped(f.name_in(&r.info_hash), STRONG, p.ink))
                    .child(
                        row()
                            .w_full()
                            .items_center()
                            .gap(7.0)
                            .child(label(f.file.size.to_string(), NUM, p.dim))
                            .child(dot(p.status(f.status())))
                            .child(label(f.status().label(), CAPTION, p.status(f.status())))
                            .child(label(count(f.locations.len(), "path"), CAPTION, p.dim))
                            .child(el().grow(1.0))
                            .child(icon(&RELATED, 13.0).color(p.dim))
                            .child(label(count(f.views().1, "torrent"), CAPTION, p.dim)),
                    ),
            );
        if f.file.sha256 == s.focus.file {
            item = item
                .fill(p.base.mix(color, 0.09))
                .border_sides([0.0, 0.0, 0.0, 3.0], color);
        }
        items = items.child(open_file(item, f, p));
    }
    items
}

fn dock(s: &Preview, f: &FileViewData, p: Palette, kit: &Kit, h: f32) -> El {
    let mut header = row()
        .w_full()
        .items_center()
        .h(41.0)
        .px(13.0)
        .gap(9.0)
        .fill(p.chrome)
        .child(clipped(f.file.display_name(), NAME, p.ink))
        .child(el().grow(1.0))
        .child(label("SHA-256", SMALL, p.dim))
        .child(label(&f.digest()[..16], NUM, p.dim).help(f.digest()))
        .child(detail::copy(s, f, p, kit));
    header = header
        .child(
            button("Browse file", p)
                .key("browse-file")
                .on_press(|s: &mut Preview, tx: &mut Tx| s.switch(Design::Browse, tx)),
        )
        .child(detail::pause(f, p));
    col()
        .w_full()
        .border_sides([2.0, 0.0, 0.0, 0.0], p.good)
        .child(header)
        .child(
            row()
                .w_full()
                .h((h * 0.22).clamp(90.0, 210.0))
                .key(format!("dock-{}", f.digest()))
                .child(
                    flex()
                        .h_full()
                        .scroll(Default::default())
                        .child(detail::paths(s, f, p)),
                )
                .child(
                    flex()
                        .h_full()
                        .border_sides([0.0, 0.0, 0.0, 1.0], p.line)
                        .scroll(Default::default())
                        .child(detail::torrents(s, f, p)),
                ),
        )
}
