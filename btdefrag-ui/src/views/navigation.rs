//! Persistent navigation. Search stays scoped to the active collection.
use super::*;
use crate::state::BrowseAction;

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
    let mut input = search_field(s.search_edit(), kit)
        .label("Filter downloads and magnets")
        .placeholder("Filter downloads & magnets…")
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
    let browse = nav_tab(
        "Browse",
        &BROWSE,
        library || matches!(s.route(), Route::FileDetail(_) | Route::TorrentDetail(_)),
        w,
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
    let activity_tab = nav_tab("Activity", &ACTIVITY, activity, w, p)
        .key("nav-activity")
        .href(Route::Activity.canonical_path())
        .on_press(|s: &mut UiState, tx: &mut Tx| {
            s.open_activity(tx);
        });
    let settings_tab = nav_tab(
        "Settings",
        &SETTINGS,
        matches!(s.route(), Route::Settings),
        w,
        p,
    )
    .key("open-settings")
    .href(Route::Settings.canonical_path())
    .on_press(|s: &mut UiState, tx: &mut Tx| {
        s.open_settings(tx);
    });
    let mut bar = nav_bar([browse, activity_tab, settings_tab], w, p);
    let search = match s.route() {
        Route::Browse(_) => Some(browse::input(s, kit, false, w)),
        Route::Activity => Some(activity_filter(s, kit)),
        Route::TorrentDetail(_) if s.torrent().ready().is_some_and(|d| !d.can_cancel_magnet()) => {
            Some(torrent_detail::input(s, kit))
        }
        _ => None,
    };
    let welcome = library
        && s.library()
            .ready()
            .is_some_and(|page| page.states.is_empty() && page.total_files == 0);
    let inline_tools = w
        >= if search.is_some() {
            1040.
        } else {
            INLINE_SEARCH
        };
    if inline_tools && !welcome {
        bar = bar.child(tools(p)).child(el().w(5.));
    }
    if let Some(search) = search {
        if w >= INLINE_SEARCH && (!activity || inline_tools) {
            bar = bar.child(search_slot(search, w));
        } else {
            let mut line = search_row();
            if activity && w >= 560. {
                line = line.child(tools(p));
            }
            return nav_header(bar, p).child(line.child(flex().child(search)));
        }
    }
    nav_header(bar, p)
}
