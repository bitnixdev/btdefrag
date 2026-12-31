//! Three independently paged levels, from disk to the original torrent slots
//! to all locations and sources of one content digest.
mod contents;
mod filters;
mod header;
mod inspector;
mod results;
mod selection;
mod torrent;

pub(super) use header::input;

use super::View;
use crate::domain::{ByteSize, InfoHashHex, PieceRatio, TorrentMetaVersion, TorrentStatus};
use crate::state::{BrowseAction as Go, LoadState, Pane, UiState, Window};
use crate::style::*;
use btdefrag_web_types::{
    BrowsePage, BrowseQuery, BrowseView, BrowseWindow, FileFilter, MemberFilter,
};
use rune::{Cx, El, Tx, col, el, icon, row};
use rune_kit_core::{Drawer, Kit};

pub struct Browse;

impl View for Browse {
    fn element(&self, s: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let width = super::width(cx);
        let [top, _, bottom, _] = cx.safe_area();
        let height = cx.window_size().1 - top - bottom;
        let p = Palette::browse();
        let Some(q) = s.route().library_query() else {
            return el();
        };
        let body = match s.library() {
            LoadState::Ready(page) if s.pane() == Pane::Scans => scans(s, page, kit, p, width),
            LoadState::Ready(page) => layout(s, q, page, kit, p, (width, height)),
            LoadState::Idle | LoadState::Loading => super::loading(kit, "Opening library…"),
            LoadState::NotFound(err) | LoadState::Unavailable(err) | LoadState::Error(err) => {
                let mut actions = row().gap(10.).child(super::retry().key("browse-retry"));
                if q != &BrowseQuery::default() {
                    actions = actions.child(reset(p));
                }
                super::page_message(super::problem(
                    "Couldn’t load the library",
                    err,
                    p.bad,
                    actions,
                ))
            }
        };
        flex()
            .w_full()
            .key("browse")
            .child(body.grow(1.).shrink().min_h(0.))
    }
}

fn has_sidebar(q: &BrowseQuery, width: f32) -> bool {
    width
        >= if q.view == BrowseView::Files {
            700.
        } else {
            900.
        }
}

/// The compact inspector floats above the original scroll surface. Opening a
/// file or its torrent must not destroy the current window of virtual rows.
pub(super) fn inspector_drawer(s: &UiState, cx: &Cx<UiState>, kit: &Kit, layer: &mut Vec<El>) {
    let Some(q) = s.route().library_query() else {
        return;
    };
    let w = super::width(cx);
    if has_sidebar(q, w) || s.pane() != Pane::Inspector {
        return;
    }
    let Some(page) = s.library().ready() else {
        return;
    };
    let [_, right, _, _] = cx.safe_area();
    let width = (w - 24.).clamp(304., 460.);
    let mut drawer = Drawer::new("browse-inspector", s.inspector_drawer())
        .edge(rune::SwipeEdge::Right)
        .width(width + right)
        .max_fraction(1.)
        .padding(0.)
        .label("Browse inspector")
        .child(inspector::pane(s, q, page, kit, Palette::browse(), true))
        .bind(UiState::inspector_drawer_mut)
        .on_close_tx(UiState::dismiss_inspector);
    if s.selection().reviewing() {
        drawer = drawer.focus_return("review-selection");
    } else if let Some(entry) = s.selection().entry(page) {
        drawer = drawer.focus_return(format!("member-{}", entry.index));
    } else if q.info {
        drawer = drawer.focus_return("torrent-details");
    }
    drawer.build(kit, cx, layer);
}

fn layout(
    s: &UiState,
    q: &BrowseQuery,
    page: &BrowsePage,
    kit: &Kit,
    p: Palette,
    (w, h): (f32, f32),
) -> El {
    let files = q.view == BrowseView::Files;
    let loading_folders = s.browse_update().is_some_and(|update| update.folders);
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
    let side = if has_sidebar(q, w) {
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
        body = body.child(strip.key("browse-scope"));
    }
    if tree == 0. && s.pane() == Pane::Folders {
        return body.child(
            filters::tree(q, page, p, true, loading_folders)
                .grow(1.)
                .shrink(),
        );
    }
    if page.total_files == 0 && page.states.is_empty() && q == &BrowseQuery::default() {
        return body.child(header::welcome(p));
    }
    let mut panes = row()
        .key("browse-panes")
        .w_full()
        .grow(1.)
        .shrink()
        .min_h(0.);
    if tree > 0. {
        panes = panes.child(filters::tree(q, page, p, false, loading_folders).w(tree));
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
        panes = panes
            .child(contents::pane(s, q, page, kit, p, (width, h), rail == 0.).key("contents-pane"));
    }
    if side > 0. {
        panes = panes.child(inspector::pane(s, q, page, kit, p, false).w(side));
    }
    body.child(panes)
}

fn scans(s: &UiState, page: &BrowsePage, kit: &Kit, p: Palette, w: f32) -> El {
    let scan = page.scan.clone().map(Into::into);
    let back = show("Back to Browse", Pane::Results, p).key("close-scans");
    let main = col()
        .w_full()
        .child(
            super::band("Directory scans")
                .child(el().grow(1.))
                .child(back),
        )
        .child(super::scans::status(kit, s, scan.as_ref()));
    let saved = super::scans::unfinished(
        s,
        page.scan.as_ref().is_some_and(|s| s.active),
        &page.unfinished_scans,
    );
    super::columns(w, main.key("scan-view"), saved)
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

fn torrent_pieces(page: &BrowsePage) -> Option<btdefrag_web_types::BrowsePieces> {
    let mut pieces = page.pieces?;
    // Older servers only supplied live pieces with the inspector open.
    if let Some(details) = &page.details {
        pieces.staged = pieces.staged.max(details.staged_pieces);
    }
    Some(pieces)
}

fn coverage(have: u64, total: u64, p: Palette, width: f32) -> El {
    let meter = piece_meter(PieceRatio::new(have, total), width, p);
    if total == 0 {
        meter
    } else {
        meter.help(format!("{have} of {total} pieces verified"))
    }
}
