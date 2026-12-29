//! The navigation bar and search row shared by the library and the sample views.
use super::*;
use rune::icon;

pub(crate) const INLINE_SEARCH: f32 = 760.;
const BAR_HEIGHT: f32 = 49.;
const SEARCH_HEIGHT: f32 = 37.;

#[cfg(feature = "design-preview")]
pub(crate) fn header_height(w: f32) -> f32 {
    BAR_HEIGHT + 1. + if w < INLINE_SEARCH { SEARCH_HEIGHT } else { 0. }
}

pub(crate) fn nav_tab(title: &str, glyph: &'static Icon, selected: bool, w: f32, p: Palette) -> El {
    let ink = if selected { p.accent } else { p.dim };
    let mut tab = row().items_center().gap(6.).px(if w < 370. {
        6.
    } else if w < 600. {
        8.
    } else {
        12.
    });
    tab = if selected {
        tab.h_full().pt(2.).border_sides([0., 0., 2., 0.], ink)
    } else {
        tab.h(30.).radius(5.)
    };
    if w >= 320. {
        tab = tab.child(icon(glyph, 17.).color(ink));
    }
    action(tab, p)
        .a11y_selected(selected)
        .label(title)
        .child(label(title, NAME, ink))
}

pub(crate) fn nav_bar(tabs: [El; 3], w: f32, p: Palette) -> El {
    let mut bar = row()
        .w_full()
        .h(BAR_HEIGHT)
        .px(if w < 600. { 8. } else { 16. })
        .gap(if w < 510. { 4. } else { 8. })
        .items_center()
        .child(icon(&MARK, 24.).color(p.accent));
    if w >= 510. {
        bar = bar
            .child(label("btdefrag", WORDMARK, p.ink).mr(9.))
            .child(el().w(1.).h(22.).fill(p.line));
    }
    bar.child(row().items_center().h_full().children(tabs))
        .child(el().grow(1.))
}

pub(crate) fn nav_header(bar: El, p: Palette) -> El {
    col()
        .key("navigation")
        .w_full()
        .fill(p.chrome)
        .border_sides([0., 0., 1., 0.], p.line)
        .child(bar)
}

pub(crate) fn search_row() -> El {
    row()
        .w_full()
        .h(SEARCH_HEIGHT)
        .items_center()
        .px(10.)
        .pb(7.)
        .gap(10.)
}

pub(crate) fn search_slot(search: El, w: f32) -> El {
    col()
        .w((w * 0.275).clamp(245., 450.))
        .shrink()
        .child(search)
}
