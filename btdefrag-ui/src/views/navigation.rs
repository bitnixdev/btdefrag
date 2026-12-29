//! Persistent navigation. Search stays scoped to the active collection.
use super::*;
use crate::state::BrowseAction;
use rune_kit_core::TextInput;

fn tab(title: &str, glyph: Option<&'static rune::Icon>, selected: bool, p: Palette) -> El {
    let ink = if selected { p.accent } else { p.dim };
    let mut item = row().items_center().gap(6.).px(9.);
    item = if selected {
        item.h_full().border_sides([0., 0., 2., 0.], p.accent)
    } else {
        item.h(30.).radius(5.)
    };
    if let Some(glyph) = glyph {
        item = item.child(icon(glyph, 17.).color(ink));
    }
    action(item, p)
        .a11y_selected(selected)
        .label(title)
        .child(label(title, NAME, ink))
}

fn add(title: &str, key: &str, open: fn(&mut UiState), p: Palette) -> El {
    button(title, p)
        .key(key)
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.open_activity(tx);
            tx.scroll_to_instant("page-scroll", 0., 0.);
            open(s);
        })
}

pub(super) fn tools(p: Palette) -> El {
    row()
        .key("composer-triggers")
        .items_center()
        .gap(6.)
        .child(add(
            "+ Magnet",
            "open-magnet-composer",
            UiState::open_magnet_composer,
            p,
        ))
        .child(add(
            "Upload .torrent",
            "open-upload-composer",
            UiState::open_upload_composer,
            p,
        ))
        .child(add(
            "Scan",
            "open-scan-composer",
            UiState::open_scan_composer,
            p,
        ))
}

fn activity_filter(s: &UiState, kit: &Kit) -> El {
    let mut input = TextInput::new(s.search_edit())
        .label("Filter downloads and magnets")
        .placeholder("Filter downloads & magnets…")
        .width(None)
        .height(30.)
        .text_style(BODY)
        .leading_icon(kit.glyph.search)
        .leading_icon_size(15.)
        .on_edit(UiState::search_edit_mut);
    if !s.search_query().is_empty() {
        input = input
            .clear_button()
            .clear_button_label("Clear activity filter")
            .on_action(|s: &mut UiState, _| *s.search_edit_mut() = Default::default());
    }
    input.build(kit).key("search-filter")
}

pub(super) fn bar(s: &UiState, kit: &Kit, p: Palette, w: f32) -> El {
    let library = matches!(s.route(), Route::Browse(_));
    let activity = matches!(s.route(), Route::Activity);
    let mut bar = row()
        .w_full()
        .h(49.)
        .px(if w < 600. { 8. } else { 16. })
        .gap(if w < 600. { 1. } else { 8. })
        .items_center()
        .child(icon(&MARK, 24.).color(p.accent));
    if w >= 510. {
        bar = bar
            .child(label("btdefrag", WORDMARK, p.ink).mr(9.))
            .child(el().w(1.).h(22.).fill(p.line));
    }
    let browse = tab(
        "Browse",
        Some(&BROWSE),
        library || matches!(s.route(), Route::FileDetail(_) | Route::TorrentDetail(_)),
        p,
    )
    .key("nav-browse");
    let browse = if library {
        browse
            .help("Browse all locations")
            .on_press(|s: &mut UiState, tx: &mut Tx| s.browse(BrowseAction::Reset, tx))
    } else {
        browse
            .href(s.browse_route().canonical_path())
            .on_press(|s: &mut UiState, tx: &mut Tx| {
                s.navigate(s.browse_route(), true, tx);
            })
    };
    bar = bar
        .child(browse)
        .child(
            tab("Activity", None, activity, p)
                .key("nav-activity")
                .href(Route::Activity.canonical_path())
                .on_press(|s: &mut UiState, tx: &mut Tx| {
                    s.open_activity(tx);
                }),
        )
        .child(
            tab("Settings", None, matches!(s.route(), Route::Settings), p)
                .key("open-settings")
                .href(Route::Settings.canonical_path())
                .on_press(|s: &mut UiState, tx: &mut Tx| {
                    s.open_settings(tx);
                }),
        )
        .child(el().grow(1.));

    let search = match s.route() {
        Route::Browse(_) => Some(browse::input(s, kit, false, w)),
        Route::Activity => Some(activity_filter(s, kit)),
        _ => None,
    };
    let welcome = library
        && s.library()
            .ready()
            .is_some_and(|page| page.states.is_empty() && page.total_files == 0);
    let inline_tools = w >= if search.is_some() { 1040. } else { 760. };
    if inline_tools && !welcome {
        bar = bar.child(tools(p)).child(el().w(5.));
    }
    let top = col()
        .key("navigation")
        .w_full()
        .fill(p.chrome)
        .border_sides([0., 0., 1., 0.], p.line);
    if let Some(search) = search {
        if w >= 760. && (!activity || inline_tools) {
            bar = bar.child(
                col()
                    .w((w * 0.275).clamp(245., 450.))
                    .shrink()
                    .child(search),
            );
        } else {
            let mut line = row().px(10.).pb(7.).gap(10.).items_center().w_full();
            if activity && w >= 560. {
                line = line.child(tools(p));
            }
            return top.child(bar).child(line.child(flex().child(search)));
        }
    }
    top.child(bar)
}
