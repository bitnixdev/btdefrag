use rune::{El, Tx, col, el, icon, row};
use rune_kit_core::Kit;

use super::{
    Design, chooser, detail,
    file::{PathSize, SeedFile},
    jump,
    model::{Preview, Scope, amount, count},
    open_file,
    style::*,
    torrent_row,
};
use crate::domain::FileViewData;

pub(super) fn view(s: &Preview, p: Palette, kit: &Kit, w: f32) -> El {
    let rail = if w >= 1160.0 {
        (w * 0.205).clamp(245.0, 328.0)
    } else {
        0.0
    };
    let side = if w >= 900.0 {
        (w * 0.285).clamp(335.0, 476.0)
    } else {
        0.0
    };
    let width = w - side - rail;
    let mut page = row().w_full();
    if rail > 0.0 {
        let mut catalog: Vec<_> = s.catalog().collect();
        catalog.sort_by_key(|r| std::cmp::Reverse(r.peer_count));
        let library = col()
            .w(rail)
            .h_full()
            .fill(p.stripe)
            .border_sides([0.0, 1.0, 0.0, 0.0], p.line)
            .child(
                section("TORRENTS", catalog.len(), p)
                    .h(38.0)
                    .child(el().grow(1.0))
                    .child(label("PEERS", SMALL, p.dim)),
            )
            .child(
                flex()
                    .w_full()
                    .scroll(Default::default())
                    .children(catalog.into_iter().map(|r| torrent_row(s, r, p))),
            )
            .child(separator(p))
            .child(
                action(row().items_center().h(38.0).w_full().px(14.0).gap(8.0), p)
                    .key("all-files")
                    .label("Browse all files")
                    .child(icon(&FILE, 16.0).color(p.accent))
                    .child(label("All files", STRONG, p.accent))
                    .child(label(s.files.len().to_string(), NUM, p.dim))
                    .child(el().grow(1.0))
                    .child(icon(&NEXT, 15.0).color(p.accent))
                    .on_press(|s: &mut Preview| s.choosing = true),
            );
        page = page.child(library);
    }
    let base = s.base();
    let members = s.members(&s.focus.base);
    let mut heading = col().w_full().px(16.0).pt(15.0).pb(13.0).gap(9.0);
    let title = row()
        .w_full()
        .items_center()
        .gap(8.0)
        .child(if width < 400.0 {
            label(&base.name, TITLE, p.ink)
                .min_w(0.0)
                .shrink()
                .wrap_anywhere()
        } else {
            clipped(&base.name, HEADING, p.ink)
        })
        .child(label(base.meta_version.label(), STRONG, p.dim))
        .child(el().grow(1.0));
    heading = heading
        .child(if rail == 0.0 {
            title.child(chooser(p))
        } else {
            title
        })
        .child(
            row()
                .items_center()
                .w_full()
                .flex_wrap()
                .gap(10.0)
                .child(dot(p.swarm(base.status)))
                .child(label(base.status.label(), STRONG, p.swarm(base.status)))
                .child(label(amount(&members), BODY, p.ink))
                .child(label(format!("{} peers", base.peer_count), BODY, p.ink))
                .child(label(format!("{} uploaded", base.uploaded), BODY, p.ink))
                .child(label(base.info_hash.short(), NUM, p.dim).help(base.info_hash.full())),
        );
    let list = match s.focus.design {
        Design::Related => super::related::groups(s, p, width),
        _ => contents(s, p, width, members),
    };
    let center = flex().h_full().child(heading).child(list);
    page = page.child(center);
    if side > 0.0 {
        page = page.child(if let Some(f) = s.selected() {
            detail::pane(s, f, p, kit, side)
        } else {
            col()
                .w(side)
                .h_full()
                .fill(p.stripe)
                .items_center()
                .justify_center()
                .child(label("Select a file", NAME, p.dim))
        });
    }
    page
}

fn contents(s: &Preview, p: Palette, width: f32, members: Vec<&FileViewData>) -> El {
    let linked = s
        .links(&s.focus.base)
        .iter()
        .filter(|l| !l.files.is_empty())
        .count();
    let mut filters = row()
        .items_center()
        .px(8.0)
        .gap(2.0)
        .w_full()
        .py(6.0)
        .flex_wrap()
        .fill(p.stripe)
        .border_sides([1.0, 0.0, 1.0, 0.0], p.line);
    for (scope, title) in [
        (Scope::All, "Files"),
        (Scope::Shared, "Shared"),
        (Scope::Attention, "Attention"),
    ] {
        let n = members.iter().filter(|f| scope.matches(f)).count();
        let ink = if scope == s.scope { p.accent } else { p.dim };
        let mut item = action(row().items_center().gap(6.0).h(26.0).px(9.0).radius(4.0), p)
            .key(format!("filter-{title}"))
            .label(format!("{title} {n}"))
            .child(label(title, STRONG, ink))
            .child(label(n.to_string(), NUM, ink))
            .on_press(move |s: &mut Preview, tx: &mut Tx| s.filter(scope, tx));
        if scope == s.scope {
            item = item.fill(p.selected);
        }
        filters = filters.child(item);
    }
    let related = action(row().items_center().px(7.0).gap(6.0).h(26.0).radius(4.0), p)
        .key("open-related")
        .label("Show related torrents")
        .child(icon(&RELATED, 15.0).color(p.accent))
        .child(label(
            if width < 460.0 {
                linked.to_string()
            } else {
                count(linked, "related torrent")
            },
            STRONG,
            p.accent,
        ))
        .on_press(|s: &mut Preview, tx: &mut Tx| s.switch(Design::Related, tx));
    filters = filters.child(el().grow(1.0)).child(related);
    let visible: Vec<_> = members.into_iter().filter(|f| s.scope.matches(f)).collect();
    let mut contents = flex().w_full().key("contents").scroll(Default::default());
    if visible.is_empty() {
        contents = contents.child(label("No files match this filter", BODY, p.dim).padding(20.0));
    }
    for f in visible {
        contents = contents.child(file(s, f, p, width));
    }
    flex().w_full().child(filters).child(contents)
}

fn file(s: &Preview, f: &FileViewData, p: Palette, w: f32) -> El {
    let active = f.file.sha256 == s.focus.file;
    let ink = if active { p.accent } else { p.ink };
    let name = f.name_in(&s.focus.base);
    let mut title = row()
        .items_center()
        .w_full()
        .gap(9.0)
        .child(icon(&FILE, 16.0).color(if active { p.accent } else { p.dim }))
        .child(flex().child(if w < 405.0 {
            label(name, NAME, ink).w_full().wrap_anywhere()
        } else {
            clipped(name, NAME, ink)
        }))
        .child(label(f.file.size.to_string(), NUM, p.dim));
    if let Some(pieces) = f.coverage(&s.focus.base) {
        let tint = if pieces.is_complete() { p.good } else { p.warn };
        if w >= 510.0 {
            title = title.child(meter(pieces.fraction(), tint, p, 65.0));
        }
        title = title.child(
            label(pieces.percent_text(), NUM, tint)
                .help(format!("{pieces} pieces in this torrent")),
        );
    }
    let mut context = row()
        .w_full()
        .items_center()
        .pl(38.0)
        .pr(12.0)
        .pb(7.0)
        .gap(7.0)
        .flex_wrap();
    if f.file.paused {
        context = context.child(label("Paused", STRONG, p.idle));
    }
    let n = f.locations.len();
    let (paths, ink) = if let Some(issue) = f.path_issue() {
        let affected = f
            .locations
            .iter()
            .filter(|loc| PathSize::at(loc, f.size) == issue)
            .count();
        (
            format!(
                "{} · {affected} {}",
                count(n, "path"),
                issue.label().to_lowercase()
            ),
            if f.full() == 0 { p.bad } else { p.warn },
        )
    } else if f.full() == 0 {
        (format!("{} · no full copy", count(n, "path")), p.bad)
    } else {
        (count(n, "path"), p.dim)
    };
    let sha = f.file.sha256.clone().expect("sample has digest");
    context = context.child(
        action(row().h(20.0).items_center().radius(3.0), p)
            .child(label(paths, CAPTION, ink))
            .label(format!("Show paths for {name}"))
            .on_press(move |s: &mut Preview, tx: &mut Tx| s.inspect(sha.clone(), tx)),
    );
    if f.views().1 == 1 {
        context = context.child(label("Only here", CAPTION, p.dim));
    } else {
        context = context.child(label("Also in", CAPTION, p.dim));
        for r in f.swarms().filter(|r| r.info_hash != s.focus.base) {
            let chip = row()
                .items_center()
                .h(20.0)
                .px(6.0)
                .gap(4.0)
                .radius(4.0)
                .fill(p.base.mix(p.accent, 0.055))
                .child(label(&r.name, CAPTION, p.accent))
                .child(icon(&NEXT, 12.0).color(p.accent));
            context = context.child(jump(chip, r, f, p).help(f.name_in(&r.info_hash)));
        }
    }
    // A filename and its "Also in" links are separate activation targets.
    let mut entry = col()
        .w_full()
        .child(
            open_file(title.px(14.0).min_h(30.0).pt(7.0).pb(4.0), f, p)
                .label(format!("Inspect {name}")),
        )
        .child(context)
        .border_sides([0.0, 0.0, 1.0, 0.0], p.line);
    if active {
        entry = entry
            .fill(p.selected)
            .border_sides([0.0, 0.0, 0.0, 3.0], p.accent);
    }
    entry
}
