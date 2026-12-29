//! Persistent navigation. Search stays scoped to the active collection.
use super::*;
use crate::state::{AddComposer, BrowseAction};

fn add(
    title: &str,
    key: &str,
    target: &'static str,
    open: fn(&mut UiState),
    selected: bool,
    p: Palette,
) -> El {
    let mut button = button(title, p).key(key).a11y_selected(selected);
    if selected {
        button = button.fill(p.selected).border(1., p.selected);
    }
    button.on_press(move |s: &mut UiState, tx: &mut Tx| {
        s.open_activity(tx);
        tx.scroll_to_instant("page-scroll", 0., 0.);
        open(s);
        tx.focus(target, tx.focus_visible());
    })
}

pub(super) fn tools(composer: &AddComposer, p: Palette) -> El {
    row()
        .key("composer-triggers")
        .items_center()
        .gap(6.)
        .child(add(
            "+ Magnet",
            "open-magnet-composer",
            "magnet-uri-input",
            UiState::open_magnet_composer,
            matches!(composer, AddComposer::Magnet { .. }),
            p,
        ))
        .child(add(
            "Upload .torrent",
            "open-upload-composer",
            "choose-torrent-file",
            UiState::open_upload_composer,
            matches!(composer, AddComposer::Upload { .. }),
            p,
        ))
        .child(add(
            "Scan",
            "open-scan-composer",
            "scan-path-input",
            UiState::open_scan_composer,
            matches!(composer, AddComposer::Scan { .. }),
            p,
        ))
}

// Local filters are applied immediately to a loaded snapshot. Clearing the field
// must refresh the same rows and scroll positions as editing the query.
fn local_filter(
    kit: &Kit,
    text: &rune::TextEdit,
    edit: fn(&mut UiState) -> &mut rune::TextEdit,
    changed: fn(&mut UiState, &mut Tx),
    clear: &'static str,
) -> rune_kit_core::TextInput {
    let mut input = search_field(text, kit).on_edit(edit).on_change(changed);
    if !text.text.is_empty() {
        input = input.clear_button().clear_button_label(clear).on_action(
            move |s: &mut UiState, tx: &mut Tx| {
                *edit(s) = Default::default();
                changed(s, tx);
            },
        );
    }
    input
}

fn search(s: &UiState, kit: &Kit, w: f32) -> Option<El> {
    Some(match s.route() {
        Route::Browse(_) => browse::input(s, kit, false, w),
        Route::Activity => local_filter(
            kit,
            s.search_edit(),
            UiState::search_edit_mut,
            |_, tx| tx.scroll_to_instant("page-scroll", 0., 0.),
            "Clear activity filter",
        )
        .label("Filter downloads and magnets")
        .placeholder("Filter downloads & magnets…")
        .build(kit)
        .key("search-filter"),
        Route::TorrentDetail(_) if s.torrent().ready().is_some_and(|d| !d.can_cancel_magnet()) => {
            local_filter(
                kit,
                &s.manifest().query,
                UiState::manifest_edit,
                UiState::filter_manifest,
                "Clear torrent filter",
            )
            .label("Filter torrent files")
            .placeholder("Filter files by path or SHA-256")
            .build(kit)
            .key("torrent-filter")
        }
        Route::Settings if s.tracker_settings().ready().is_some() => local_filter(
            kit,
            &s.trackers().query,
            UiState::tracker_filter_edit,
            UiState::filter_trackers,
            "Clear tracker filter",
        )
        .label("Filter trackers and lists")
        .placeholder("Filter trackers & lists…")
        .build(kit)
        .key("tracker-filter"),
        _ => return None,
    })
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
    let search = search(s, kit, w);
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
    let composer = if activity {
        s.composer()
    } else {
        &AddComposer::Closed
    };
    if inline_tools && !welcome {
        bar = bar.child(tools(composer, p)).child(el().w(5.));
    }
    if let Some(search) = search {
        if w >= INLINE_SEARCH && (!activity || inline_tools) {
            bar = bar.child(search_slot(search, w));
        } else {
            let mut line = search_row();
            if activity && w >= 560. {
                line = line.child(tools(composer, p));
            }
            return nav_header(bar, p).child(line.child(flex().child(search)));
        }
    }
    nav_header(bar, p)
}
