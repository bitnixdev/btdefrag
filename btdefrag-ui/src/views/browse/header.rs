use super::*;

fn nav(title: &str, p: Palette) -> El {
    action(row().items_center().gap(6.).px(9.).h(30.).radius(5.), p)
        .label(title)
        .child(label(title, NAME, p.dim))
}

fn add(title: &str, key: &str, open: fn(&mut UiState), p: Palette) -> El {
    button(title, p)
        .key(key)
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.open_activity(tx);
            open(s);
        })
}

fn tools(p: Palette) -> El {
    row()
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

pub(super) fn bar(s: &UiState, kit: &Kit, p: Palette, w: f32) -> El {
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
    bar = bar
        .child(
            action(
                row()
                    .h_full()
                    .items_center()
                    .px(10.)
                    .gap(6.)
                    .border_sides([0., 0., 2., 0.], p.accent),
                p,
            )
            .key("nav-browse")
            .label("Browse")
            .help("Browse all locations")
            .on_press(|s: &mut UiState, tx: &mut Tx| s.browse(Go::Reset, tx))
            .child(icon(&BROWSE, 17.).color(p.accent))
            .child(label("Browse", NAME, p.accent)),
        )
        .child(
            nav("Activity", p)
                .key("nav-activity")
                .on_press(|s: &mut UiState, tx: &mut Tx| {
                    s.open_activity(tx);
                }),
        )
        .child(
            nav("Settings", p)
                .key("open-settings")
                .on_press(|s: &mut UiState, tx: &mut Tx| {
                    s.open_settings(tx);
                }),
        )
        .child(el().grow(1.));
    if w >= 1040.
        && !s
            .library()
            .ready()
            .is_some_and(|page| page.states.is_empty() && page.total_files == 0)
    {
        bar = bar.child(tools(p)).child(el().w(5.));
    }
    let search = input(s, kit, false, w);
    let mut top = col()
        .w_full()
        .fill(p.chrome)
        .border_sides([0., 0., 1., 0.], p.line);
    if w >= 760. {
        top = top.child(
            bar.child(
                col()
                    .w((w * 0.275).clamp(245., 450.))
                    .shrink()
                    .child(search),
            ),
        );
    } else {
        top = top
            .child(bar)
            .child(row().px(10.).pb(7.).w_full().child(flex().child(search)));
    }
    top
}

pub(super) fn input(s: &UiState, kit: &Kit, name: bool, w: f32) -> El {
    let edit = if name {
        s.name_edit()
    } else {
        s.library_edit()
    };
    let hint = if name {
        "Filter torrent names"
    } else if s
        .route()
        .library_query()
        .is_some_and(|q| q.view == BrowseView::Files)
    {
        "Find a disk path or SHA-256"
    } else if w < 375. || (760.0..1000.0).contains(&w) {
        "Find a torrent, file or SHA-256"
    } else {
        "Find a torrent, file, path or SHA-256"
    };
    let mut input = TextInput::new(edit)
        .width(None)
        .height(30.)
        .text_style(BODY)
        .leading_icon(kit.glyph.search)
        .leading_icon_size(15.)
        .label(if name {
            "Filter torrent names"
        } else {
            "Search library"
        })
        .placeholder(hint)
        .on_edit(move |s: &mut UiState| {
            if name {
                s.name_edit_mut()
            } else {
                s.library_edit_mut()
            }
        })
        .on_change(UiState::edited_search)
        .on_submit(UiState::search_library);
    if !edit.text.is_empty() {
        input = input
            .clear_button()
            .clear_button_label(if name {
                "Clear name filter"
            } else {
                "Clear search"
            })
            .on_action(move |s: &mut UiState, tx: &mut Tx| {
                if name {
                    *s.name_edit_mut() = Default::default();
                } else {
                    *s.library_edit_mut() = Default::default();
                }
                s.search_library(tx);
            });
    }
    input.build(kit).key(if name {
        "filter-torrent"
    } else {
        "library-query"
    })
}

pub(super) fn scope(
    s: &UiState,
    q: &BrowseQuery,
    page: &BrowsePage,
    p: Palette,
    small: bool,
    w: f32,
) -> Option<El> {
    let scan = page.scan.as_ref().filter(|r| r.active || r.error.is_some());
    let has_scans = scan.is_some() || !page.unfinished_scans.runs.is_empty() || s.later_scans();
    let filtered = filtered(q);
    let draft = &s.library_edit().text;
    let folder = draft.starts_with('/') && draft.ends_with('/');
    let short = !draft.is_empty() && draft.chars().count() < 3 && q.q != *draft;
    if !small && !has_scans && !filtered && !short && !folder {
        return None;
    }
    let mut bar = row()
        .w_full()
        .px(10.)
        .h(37.)
        .items_center()
        .gap(8.)
        .fill(p.stripe)
        .border_sides([0., 0., 1., 0.], p.line);
    if small {
        bar = bar.child(if s.pane() == Pane::Folders {
            show("Show results", Pane::Results, p).key("show-results")
        } else {
            show("Filters", Pane::Folders, p).key("open-filters")
        });
    }
    let mut parts = vec![];
    if !q.folder.is_empty() {
        parts.push(q.folder.clone());
    }
    if !q.state.is_empty() {
        parts.push(q.state.clone());
    }
    if let Some(title) = filters::condition(q.has) {
        parts.push(title.to_owned());
    }
    if !q.name.is_empty() {
        parts.push(format!("Name · {}", q.name));
    }
    if !q.q.is_empty() {
        parts.push(format!("“{}”", q.q));
    }
    if parts.is_empty() {
        parts.push("All locations".into());
    }
    let caption = if folder {
        "Press Enter to open folder".into()
    } else if short {
        "Press Enter to search".into()
    } else if s.browse_loading() {
        "Updating…".into()
    } else {
        parts.join("   ›   ")
    };
    let mut path = row().items_center().gap(7.).min_w(0.).grow(1.).shrink();
    if w > 500. {
        path = path.child(icon(&FOLDER, 15.).color(p.accent));
    }
    bar = bar.child(path.child(clipped(caption, STRONG, p.dim).truncate_middle()));
    if has_scans {
        let title = if w < 550. {
            "Scans".into()
        } else if let Some(r) = scan {
            if r.active {
                format!("Scanning · {} files", number(r.files_found as i64))
            } else {
                "Scan error".into()
            }
        } else {
            "Unfinished scans".into()
        };
        bar = bar.child(show(&title, Pane::Scans, p).key("show-scans"));
    }
    if filtered || short {
        bar = bar.child(reset(p));
    }
    Some(bar)
}

pub(super) fn welcome(p: Palette) -> El {
    flex()
        .w_full()
        .gap(15.)
        .items_center()
        .justify_center()
        .px(16.)
        .child(icon(&DRIVE, 40.).color(p.accent))
        .child(label("Your library is empty", HEADING, p.ink))
        .child(
            label(
                "Scan a folder to find files or add a torrent to start matching.",
                BODY,
                p.dim,
            )
            .wrap(),
        )
        .child(tools(p))
}
