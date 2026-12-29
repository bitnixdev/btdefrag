//! Invert Browse's "Also in" links. A file can appear under several headings,
//! but counts for the selected torrent always refer to distinct content.
use rune::{El, Tx, col, el, icon, row};

use super::{
    file::SeedFile,
    model::{Preview, amount, count},
    style::*,
};
use crate::domain::{FileViewData, TorrentRefItem};

pub(super) fn groups(s: &Preview, p: Palette, w: f32) -> El {
    let links: Vec<_> = s
        .links(&s.focus.base)
        .into_iter()
        .filter(|l| !l.files.is_empty())
        .collect();
    let files = s.members(&s.focus.base);
    let (shared, unique): (Vec<_>, Vec<_>) = files.into_iter().partition(|f| f.views().1 > 1);
    let mut tools = row()
        .w_full()
        .items_center()
        .gap(7.0)
        .px(14.0)
        .h(39.0)
        .fill(p.stripe)
        .border_sides([1.0, 0.0, 1.0, 0.0], p.line)
        .child(icon(&RELATED, 15.0).color(p.accent))
        .child(label(
            count(links.len(), "related torrent"),
            STRONG,
            p.accent,
        ));
    if w > 470.0 {
        tools = tools
            .child(label(
                format!("· {} shared", amount(&shared)),
                CAPTION,
                p.dim,
            ))
            .help("Distinct content shared with at least one other torrent");
    }
    let n = links.len() + usize::from(!unique.is_empty());
    let all_folded = s.folded.len() == n;
    tools = tools.child(el().grow(1.0)).child(
        button(
            if all_folded {
                "Expand all"
            } else {
                "Collapse all"
            },
            p,
        )
        .key("fold-all")
        .on_press(move |s: &mut Preview| {
            if all_folded {
                s.folded.clear();
            } else {
                s.folded = s
                    .links(&s.focus.base)
                    .into_iter()
                    .filter(|l| !l.files.is_empty())
                    .map(|l| l.torrent.info_hash.clone())
                    .collect();
                if s.members(&s.focus.base).iter().any(|f| f.views().1 == 1) {
                    s.folded.insert(s.focus.base.clone());
                }
            }
        }),
    );
    let mut list = flex()
        .w_full()
        .key(format!("related-{}", s.focus.base.full()))
        .scroll(Default::default());
    for link in links {
        list = list.child(group(s, p, link.torrent, &link.files, w));
    }
    if !unique.is_empty() {
        list = list.child(group(s, p, s.base(), &unique, w));
    }
    flex().w_full().child(tools).child(list)
}

fn group(s: &Preview, p: Palette, r: &TorrentRefItem, files: &[&FileViewData], w: f32) -> El {
    let id = r.info_hash.clone();
    let exclusive = id == s.focus.base;
    let folded = s.folded.contains(&id);
    let title = if exclusive { "Only here" } else { &r.name };
    let toggle = action(
        row()
            .items_center()
            .justify_center()
            .size(30.0, 32.0)
            .radius(4.0),
        p,
    )
    .label(format!(
        "{} {title}",
        if folded { "Expand" } else { "Collapse" }
    ))
    .key(format!("fold-{}", id.short()))
    .child(icon(if folded { &RIGHT } else { &DOWN }, 16.0).color(p.dim))
    .on_press(move |s: &mut Preview| {
        if !s.folded.remove(&id) {
            s.folded.insert(id.clone());
        }
    });
    let mut header = row()
        .w_full()
        .items_center()
        .pr(10.0)
        .pl(4.0)
        .py(5.0)
        .gap(5.0)
        .fill(p.chrome)
        .border_sides([0.0, 0.0, 1.0, 0.0], p.line)
        .child(toggle);
    let mut identity = flex().gap(4.0);
    if exclusive {
        identity = identity.child(label(title, NAME, p.ink));
    } else {
        let id = r.info_hash.clone();
        let via = s
            .selected()
            .filter(|f| f.in_torrent(&id))
            .and_then(|f| f.file.sha256.clone());
        let mut name = row()
            .w_full()
            .items_center()
            .gap(7.0)
            .child(dot(p.swarm(r.status)))
            .child(clipped(title, NAME, p.accent))
            .child(icon(&NEXT, 14.0).color(p.accent));
        if w >= 565.0 {
            name = name.child(label(
                format!("{} · {} peers", r.meta_version.label(), r.peer_count),
                CAPTION,
                p.dim,
            ));
        }
        identity = action(identity, p)
            .label(format!("Browse {title}"))
            .key(format!("follow-{}", id.short()))
            .child(name)
            .help(format!("Open {title} · {} uploaded", r.uploaded))
            .on_press(move |s: &mut Preview, tx: &mut Tx| s.open(id.clone(), via.clone(), tx));
    }
    let stats = label(amount(files), CAPTION, p.dim);
    if w < 565.0 {
        header = header.child(identity.child(stats));
    } else {
        header = header.child(identity).child(stats.mr(7.0));
    }
    if !exclusive {
        let id = r.info_hash.clone();
        header = header.child(
            button("Compare", p)
                .label(format!("Compare with {title}"))
                .key(format!("against-{}", id.short()))
                .on_press(move |s: &mut Preview, tx: &mut Tx| s.compare(id.clone(), tx)),
        );
    }
    let mut body = col().w_full().child(header);
    if !folded {
        body = body.children(files.iter().map(|f| entry(s, p, r, f, w)));
    }
    body
}

fn entry(s: &Preview, p: Palette, r: &TorrentRefItem, f: &FileViewData, w: f32) -> El {
    let id = &r.info_hash;
    let selected = f.file.sha256 == s.focus.file;
    let active = selected && s.focus.other.as_ref().unwrap_or(&s.focus.base) == id;
    let tint = if selected { p.accent } else { p.ink };
    let name = f.name_in(id);
    let local = f.name_in(&s.focus.base);
    let mut title = row()
        .w_full()
        .items_center()
        .gap(7.0)
        .child(icon(&FILE, 14.0).color(if selected { tint } else { p.dim }))
        .child(if w < 405.0 {
            flex().child(label(name, STRONG, tint).w_full().wrap_anywhere())
        } else {
            clipped(name, STRONG, tint)
        });
    if w > 610.0 && name != local {
        title = title.child(clipped(format!("here as {local}"), CAPTION, p.dim));
    }
    if w >= 405.0 {
        title = title.child(el().grow(1.0));
    }
    if w >= 510.0 {
        title = title.child(label(count(f.locations.len(), "path"), CAPTION, p.dim).mr(8.0));
    }
    title = title.child(label(f.file.size.to_string(), NUM, p.dim));
    if f.file.paused {
        title = title.child(label("Paused", STRONG, p.idle));
    } else if let Some(ratio) = f.coverage(id) {
        let color = if ratio.is_complete() { p.good } else { p.warn };
        if w > 550.0 {
            title = title.child(meter(ratio.fraction(), color, p, 44.0));
        }
        title = title.child(
            label(piece_percent(ratio), NUM, color).help(format!("{ratio} pieces in {}", r.name)),
        );
    }
    let mut line = row()
        .w_full()
        .pl(if w > 510.0 { 40.0 } else { 20.0 })
        .pr(14.0)
        .min_h(33.0)
        .py(7.0)
        .items_center()
        .child(title)
        .border_sides([0.0, 0.0, 1.0, 0.0], p.line);
    if active {
        line = line
            .fill(p.selected)
            .border_sides([0.0, 0.0, 0.0, 3.0], p.accent);
    } else if selected {
        line = line.fill(p.stripe);
    }
    let sha = f.file.sha256.clone().expect("sample has digest");
    let group = (id != &s.focus.base).then(|| id.clone());
    action(line, p)
        .key(format!("item-{}-{}", id.full(), f.digest()))
        .label(format!("Inspect {name} in {}", r.name))
        .help(format!("{} · {}", f.file.display_name(), f.digest()))
        .on_press(move |s: &mut Preview, tx: &mut Tx| {
            s.focus.other = group.clone();
            s.inspect(sha.clone(), tx);
        })
}
