//! Three independently paged levels, from disk to the original torrent slots
//! to all locations and sources of one content digest.
mod contents;
mod filters;
mod header;
mod inspector;
mod results;

use super::View;
use crate::domain::{
    ByteSize, FileHash, InfoHashHex, PieceRatio, Route, TorrentMetaVersion, TorrentStatus,
};
use crate::state::{BrowseAction as Go, LoadState, Pane, UiState, Window};
use crate::style::*;
use btdefrag_web_types::{
    BrowsePage, BrowseQuery, BrowseView, BrowseWindow, FileFilter, MemberFilter,
};
use rune::{Cx, El, Tx, col, el, icon, row};
use rune_kit_core::{Kit, TextInput};

pub struct Browse;

impl View for Browse {
    fn element(&self, s: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let [top, right, bottom, left] = cx.safe_area();
        let width = cx.window_size().0 - left - right;
        let p = Palette::browse();
        let Some(q) = s.route().library_query() else {
            return el();
        };
        let body = match s.library() {
            LoadState::Ready(page) if s.pane() == Pane::Scans => scans(s, page, p),
            LoadState::Ready(page) => layout(s, q, page, kit, p, width),
            LoadState::Idle | LoadState::Loading => message("Opening library…", p),
            LoadState::NotFound(err) | LoadState::Unavailable(err) | LoadState::Error(err) => {
                message("Couldn’t load the library", p)
                    .child(label(err, BODY, p.bad).wrap_anywhere())
                    .child(
                        row()
                            .gap(10.)
                            .child(button("Retry", p).key("browse-retry").on_press(
                                |s: &mut UiState, tx: &mut Tx| {
                                    s.navigate(s.route().clone(), false, tx);
                                },
                            ))
                            .child(reset(p)),
                    )
            }
        };
        col()
            .key("browse")
            .w_full()
            .h_full()
            .min_h(0.)
            .fill(p.base)
            .pt(top)
            .pl(left)
            .pr(right)
            .pb(bottom)
            .child(header::bar(s, kit, p, width))
            .child(body.grow(1.).shrink().min_h(0.))
    }
}

fn layout(s: &UiState, q: &BrowseQuery, page: &BrowsePage, kit: &Kit, p: Palette, w: f32) -> El {
    let files = q.view == BrowseView::Files;
    let tree = if w >= if files { 860. } else { 1190. } {
        (w * 0.143).clamp(194., 260.)
    } else {
        0.
    };
    let rail = if !files && w >= 960. {
        (w * 0.18).clamp(235., 328.)
    } else {
        0.
    };
    let side = if w >= if files { 700. } else { 900. } {
        if files {
            (w * 0.36).clamp(325., 560.)
        } else {
            (w * 0.268).clamp(316., 466.)
        }
    } else {
        0.
    };
    let width = w - tree - side - rail;
    let mut body = col().w_full().min_h(0.);
    if let Some(strip) = header::scope(s, q, page, p, tree == 0., w) {
        body = body.child(strip);
    }
    if tree == 0. && s.pane() == Pane::Folders {
        return body.child(filters::tree(q, page, p, true).grow(1.).shrink());
    }
    if page.total_files == 0 && page.states.is_empty() && q == &BrowseQuery::default() {
        return body.child(header::welcome(p));
    }
    if side == 0. && s.pane() == Pane::Inspector {
        return body.child(
            inspector::pane(s, q, page, kit, p, w, true)
                .grow(1.)
                .shrink(),
        );
    }
    let mut panes = row().w_full().grow(1.).shrink().min_h(0.);
    if tree > 0. {
        panes = panes.child(filters::tree(q, page, p, false).w(tree));
    }
    if page.inspector.is_none() && q.file.is_empty() {
        if files && page.files.rows.is_empty() {
            return body.child(panes.child(results::files(s, q, page, kit, p, w - tree)));
        }
        if !files && page.torrents.rows.is_empty() && q.torrent.is_empty() {
            return body.child(panes.child(results::torrents(s, q, page, kit, p).w(w - tree)));
        }
    }
    if files {
        panes = panes.child(results::files(s, q, page, kit, p, width));
    } else {
        let show_list = rail == 0.
            && (!matches!(s.pane(), Pane::Contents | Pane::Inspector) || page.active.is_none());
        if rail > 0. || show_list {
            panes = panes.child(results::torrents(s, q, page, kit, p).w(if show_list {
                w
            } else {
                rail
            }));
        }
        if show_list {
            return body.child(panes);
        }
        panes = panes.child(contents::pane(q, page, p, width, rail == 0.));
    }
    if side > 0. {
        panes = panes.child(inspector::pane(s, q, page, kit, p, side, false));
    }
    body.child(panes)
}

fn scans(s: &UiState, page: &BrowsePage, p: Palette) -> El {
    let kit = Kit::neutral(true);
    let mut body = flex()
        .w_full()
        .key("scan-view")
        .scroll(Default::default())
        .fill(super::BG_PAGE)
        .px(16.)
        .py(16.)
        .gap(14.);
    if let Some(scan) = &page.scan {
        body = body.child(super::activity::scan_status_card(
            &kit,
            s,
            &scan.clone().into(),
        ));
    }
    body = body.child(super::activity::unfinished_scans(
        &kit,
        s,
        page.scan.as_ref().is_some_and(|s| s.active),
        &page.unfinished_scans,
    ));
    col()
        .w_full()
        .child(
            row()
                .w_full()
                .px(12.)
                .h(40.)
                .items_center()
                .gap(10.)
                .child(show("Back to Browse", Pane::Results, p).key("close-scans"))
                .child(label("Directory scans", NAME, p.ink)),
        )
        .child(body)
}

fn go(element: El, action: Go) -> El {
    element.on_press(move |s: &mut UiState, tx: &mut Tx| s.browse(action.clone(), tx))
}

fn show(title: &str, pane: Pane, p: Palette) -> El {
    button(title, p).on_press(move |s: &mut UiState| s.show_pane(pane))
}

fn filtered(q: &BrowseQuery) -> bool {
    !q.folder.is_empty()
        || !q.q.is_empty()
        || !q.state.is_empty()
        || !q.name.is_empty()
        || q.has != FileFilter::Any
}

fn reset(p: Palette) -> El {
    go(
        button("Reset", p)
            .key("reset-filters")
            .label("Reset filters"),
        Go::Reset,
    )
}

fn message(title: &str, p: Palette) -> El {
    flex()
        .w_full()
        .items_center()
        .justify_center()
        .gap(10.)
        .px(16.)
        .child(label(title, NAME, p.dim).wrap())
}

fn number(n: i64) -> String {
    let digits = n.to_string();
    let mut result = String::with_capacity(digits.len() + 3);
    for (i, c) in digits.chars().enumerate() {
        if i != 0 && (digits.len() - i).is_multiple_of(3) {
            result.push(',');
        }
        result.push(c);
    }
    result
}

fn count(n: i64, noun: &str) -> String {
    format!("{} {noun}{}", number(n), if n == 1 { "" } else { "s" })
}

fn filename(path: &str) -> &str {
    path.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(path)
}

fn pager<T>(window: &BrowseWindow<T>, which: Window, noun: &str, p: Palette) -> El {
    if window.previous.is_none() && window.next.is_none() {
        return el();
    }
    let mut bar = row()
        .w_full()
        .h(35.)
        .px(9.)
        .items_center()
        .gap(5.)
        .fill(p.stripe)
        .border_sides([1., 0., 0., 0.], p.line)
        .child(clipped(format!("{} {noun}", window.rows.len()), CAPTION, p.dim).grow(1.));
    for (title, symbol, token) in [
        ("Previous", "‹", &window.previous),
        ("Next", "›", &window.next),
    ] {
        let mut b = row()
            .size(29., 26.)
            .items_center()
            .justify_center()
            .radius(4.);
        b = if let Some(key) = token {
            go(
                action(b, p)
                    .label(format!("{title} {noun}"))
                    .key(format!("{title}-{noun}"))
                    .child(label(symbol, WORDMARK, p.accent)),
                Go::Page(which, key.clone()),
            )
        } else {
            b.child(label(symbol, WORDMARK, p.line))
        };
        bar = bar.child(b);
    }
    bar
}

fn coverage(have: u64, total: u64, p: Palette, width: f32) -> El {
    if total == 0 {
        return label("—", NUM, p.dim).help("No piece count for this entry");
    }
    let ratio = PieceRatio::new(have, total);
    let ink = if ratio.is_complete() {
        p.good
    } else if have == 0 {
        p.bad
    } else {
        p.warn
    };
    let mut gauge = row()
        .gap(6.)
        .items_center()
        .help(format!("{have} of {total} pieces verified"));
    if width > 0. {
        gauge = gauge.child(meter(ratio.fraction(), ink, p, width));
    }
    gauge.child(label(piece_percent(ratio), NUM, ink))
}
