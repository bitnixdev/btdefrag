use rune::{El, GrowthSpec, Tx, col, el, icon, row};
use rune_kit_core::{Kit, TextInput};

use super::{
    Design,
    catalog::{CONDITIONS, FileChoice, PAGE, STATES, directory, number},
    model::{Focus, Preview, count},
    navigator::Panel,
    style::*,
    torrent_row,
};

fn reset(p: Palette) -> El {
    button("Reset", p)
        .key("reset-filters")
        .label("Reset filters")
        .on_press(|s: &mut Preview, tx: &mut Tx| {
            s.nav.filters = Default::default();
            s.refine(tx);
        })
}

fn group(title: &str, p: Palette) -> El {
    row()
        .w_full()
        .px(12.)
        .items_center()
        .h(30.)
        .child(label(title, SMALL, p.dim))
}

fn option(title: &str, n: usize, selected: bool, p: Palette) -> El {
    let ink = if selected { p.accent } else { p.ink };
    let mut b = action(row().w_full().h(25.).px(12.).items_center().gap(7.), p)
        .label(title)
        .child(clipped(title, STRONG, ink))
        .child(el().grow(1.))
        .child(label(number(n), NUM, if selected { ink } else { p.dim }));
    if selected {
        b = b.fill(p.selected);
    }
    b
}

fn folder(s: &Preview, path: &str, p: Palette) -> El {
    let name = path.rsplit('/').next().unwrap();
    let parent = directory(path);
    let depth = parent.matches('/').count();
    let open = s.nav.expanded.contains(path);
    let active = path == s.nav.filters.folder;
    let child = s.nav.has_children(path);
    let ink = if active { p.accent } else { p.ink };
    let n = s
        .nav
        .results
        .directories
        .get(path)
        .copied()
        .unwrap_or_default();
    let mut line = row()
        .w_full()
        .h(24.)
        .items_center()
        .pl(4. + (depth.min(5) * 12) as f32)
        .pr(10.);
    if child {
        let id = path.to_owned();
        line = line.child(
            action(row().w(20.).h_full().items_center().justify_center(), p)
                .key(format!("expand-{path}"))
                .label(format!(
                    "{} {path}",
                    if open { "Collapse" } else { "Expand" }
                ))
                .child(icon(if open { &DOWN } else { &RIGHT }, 15.).color(p.dim))
                .on_press(move |s: &mut Preview| s.nav.toggle(&id)),
        );
    } else {
        line = line.child(el().w(20.));
    }
    let id = path.to_owned();
    let select = action(row().grow(1.).min_w(0.).h_full().items_center().gap(6.), p)
        .key(format!("dir-{path}"))
        .label(format!("Browse {path}"))
        .help(format!("{path} · {}", count(n, "torrent")))
        .child(
            icon(if parent.is_empty() { &DRIVE } else { &FOLDER }, 15.).color(if active {
                p.accent
            } else {
                p.dim
            }),
        )
        .child(clipped(
            name,
            if parent.is_empty() || active {
                STRONG
            } else {
                BODY
            },
            ink,
        ))
        .child(el().grow(1.))
        .child(label(number(n), NUM, if active { p.accent } else { p.dim }))
        .on_press(move |s: &mut Preview, tx: &mut Tx| s.folder(id.clone(), tx));
    if active {
        line = line.fill(p.selected);
    }
    line.child(select)
}

pub(super) fn tree(s: &Preview, p: Palette) -> El {
    let nav = &s.nav;
    let filters = &nav.filters;
    let mut top = group("DISK ROOTS", p).h(36.).child(el().grow(1.));
    if filters.active() {
        top = top.child(reset(p));
    } else {
        top = top.child(label("TORRENTS", SMALL, p.dim));
    }
    let n = nav.results.directories.get("").copied().unwrap_or_default();
    let entries = col().w_full().pb(10.).child(
        option("All locations", n, filters.folder.is_empty(), p)
            .key("all-locations")
            .on_press(|s: &mut Preview, tx: &mut Tx| s.folder(String::new(), tx)),
    );
    let entries = entries.child(
        col()
            .w_full()
            .key("folder-list")
            .growth(GrowthSpec::default())
            .virtual_rows(
                nav.visible.len(),
                24.,
                |s: &Preview, i| format!("folder-{}", s.nav.visible[i]).into(),
                move |s: &Preview, i| folder(s, &s.nav.visible[i], p),
            ),
    );
    let tree = flex()
        .w_full()
        .min_h(90.)
        .key("tree-scroll")
        .scroll(Default::default())
        .child(entries);
    let mut entries = col()
        .w_full()
        .pb(8.)
        .child(separator(p))
        .child(group("TORRENT STATE", p));
    for (i, state) in STATES.into_iter().enumerate() {
        let active = filters.state == Some(state);
        let title = ["Seeding", "Stopped", "Verifying", "Registered"][i];
        entries = entries.child(
            option(title, nav.results.states[i], active, p)
                .key(format!("state-{}", state.label()))
                .child(dot(p.swarm(state)))
                .on_press(move |s: &mut Preview, tx: &mut Tx| {
                    s.nav.filters.state = (!active).then_some(state);
                    s.refine(tx);
                }),
        );
    }
    entries = entries
        .child(el().h(9.))
        .child(separator(p))
        .child(group("FILE CONDITION", p));
    for (i, c) in CONDITIONS.into_iter().enumerate() {
        let active = filters.condition == Some(c);
        entries = entries.child(
            option(c.title(), nav.results.conditions[i], active, p)
                .key(format!("has-{}", c.slug()))
                .on_press(move |s: &mut Preview, tx: &mut Tx| {
                    s.nav.filters.condition = (!active).then_some(c);
                    s.refine(tx);
                }),
        );
    }
    col()
        .h_full()
        .min_h(0.)
        .fill(p.chrome)
        .border_sides([0., 1., 0., 0.], p.line)
        .child(top)
        .child(tree)
        .child(
            col()
                .shrink()
                .min_h(0.)
                .w_full()
                .key("facet-scroll")
                .scroll(Default::default())
                .child(entries),
        )
}

pub(super) fn scope(s: &Preview, p: Palette) -> El {
    let nav = &s.nav;
    let f = &nav.filters;
    let outside = nav.results.torrent_count > 0
        && nav.results.position(&nav.archive, &s.focus.base).is_none()
        && !s.choosing
        && s.query.text.is_empty();
    let mut terms = Vec::new();
    if !f.folder.is_empty() {
        terms.push(f.folder.as_str());
    }
    if let Some(state) = f.state {
        terms.push(state.label());
    }
    if let Some(c) = f.condition {
        terms.push(c.title());
    }
    if !f.name.text.is_empty() {
        terms.push(&f.name.text);
    }
    if terms.is_empty() {
        terms.push("All locations");
    }
    let title = terms.join("  ·  ");
    let mut path = row()
        .min_w(0.)
        .grow(1.)
        .items_center()
        .gap(7.)
        .h_full()
        .child(icon(&FOLDER, 16.).color(p.accent))
        .child(clipped(&title, STRONG, p.accent));
    if !s.choosing && s.query.text.trim().is_empty() {
        path = action(path, p)
            .key("scope-folders")
            .label("Browse folders and filters")
            .help(title)
            .on_press(|s: &mut Preview| {
                s.choosing = true;
                s.nav.panel = Panel::Filters;
            });
    }
    let mut line = row()
        .w_full()
        .h(35.)
        .px(12.)
        .items_center()
        .gap(7.)
        .fill(p.stripe)
        .child(path);
    if !f.active() {
        return line
            .child(label(
                format!("{} torrents", number(nav.results.torrent_count)),
                CAPTION,
                p.dim,
            ))
            .child(show("Filters", Panel::Filters, p));
    }
    if outside {
        line = line.child(label("Outside filters", CAPTION, p.warn));
    }
    line.child(
        action(row().px(6.).h(26.).items_center(), p)
            .key("clear-scope")
            .label("Clear filters")
            .child(label("Clear", STRONG, p.accent))
            .on_press(|s: &mut Preview, tx: &mut Tx| {
                s.nav.filters = Default::default();
                s.refine(tx);
            }),
    )
}

fn pager(which: Panel, page: usize, total: usize, p: Palette) -> El {
    let last = total.saturating_sub(1) / PAGE;
    let name = if which == Panel::Files {
        "files"
    } else {
        "torrents"
    };
    let mut line = row().w_full().h(35.).items_center().gap(2.).px(8.);
    let title = if total == 0 {
        "No results".into()
    } else {
        format!(
            "{}–{}",
            number(page * PAGE + 1),
            number(((page + 1) * PAGE).min(total))
        )
    };
    line = line.child(label(title, NUM, p.dim)).child(el().grow(1.));
    for (text, arrow, target) in [
        ("First", "«", 0),
        ("Previous", "‹", page.saturating_sub(1)),
        ("Next", "›", (page + 1).min(last)),
        ("Last", "»", last),
    ] {
        let mut a = row()
            .items_center()
            .justify_center()
            .size(26., 26.)
            .radius(4.);
        if page != target {
            let help = format!("{text} {name} page");
            a = action(a, p)
                .key(format!("{text}-{name}"))
                .label(&help)
                .help(help)
                .on_press(move |s: &mut Preview, tx: &mut Tx| s.page(which, target, tx));
        }
        line = line.child(a.child(label(
            arrow,
            TITLE,
            if page != target {
                p.accent
            } else {
                p.dim.mix(p.base, 0.56)
            },
        )));
    }
    line
}

fn show(title: &str, panel: Panel, p: Palette) -> El {
    button(title, p).on_press(move |s: &mut Preview| {
        s.nav.panel = panel;
        s.choosing = true;
    })
}

fn heading(title: &str, n: usize, p: Palette) -> El {
    group(title, p)
        .h(37.)
        .gap(7.)
        .child(label(number(n), NUM, p.dim))
        .child(el().grow(1.))
}

pub(super) fn rail(s: &Preview, p: Palette, kit: &Kit, filters: bool, browse: bool) -> El {
    let nav = &s.nav;
    let result = &nav.results;
    let mut top = heading("TORRENTS", result.torrent_count, p);
    if filters {
        top = top.child(show("Filters", Panel::Filters, p).key("open-filters"));
    } else {
        top = top.child(label("PEERS", SMALL, p.dim));
    }
    let mut input = TextInput::new(&nav.filters.name)
        .height(28.)
        .width(None)
        .text_style(BODY)
        .label("Filter torrent names")
        .placeholder("Filter torrent names")
        .leading_icon(kit.glyph.search)
        .leading_icon_size(14.)
        .on_edit(|s: &mut Preview| &mut s.nav.filters.name)
        .on_change(Preview::refine);
    if !nav.filters.name.text.is_empty() {
        input = input
            .clear_button()
            .clear_button_label("Clear name filter")
            .on_action(|s: &mut Preview, tx: &mut Tx| {
                s.nav.filters.name = Default::default();
                s.refine(tx);
            });
    }
    let mut list = flex()
        .w_full()
        .key("torrent-viewport")
        .scroll(Default::default());
    if nav.torrents.is_empty() {
        list = list.child(label("No matching torrents", BODY, p.dim).padding(14.));
    } else {
        list = list.child(
            col()
                .w_full()
                .key("torrent-list")
                .growth(GrowthSpec::default())
                .virtual_rows(
                    nav.torrents.len(),
                    48.,
                    |s: &Preview, i| {
                        format!("torrent-{}", s.nav.torrents[i].item.info_hash.full()).into()
                    },
                    move |s: &Preview, i| torrent_row(s, &s.nav.torrents[i], p),
                ),
        );
    }
    let mut panel = col()
        .h_full()
        .min_h(0.)
        .fill(p.stripe)
        .border_sides([0., 1., 0., 0.], p.line)
        .child(top)
        .child(
            col()
                .w_full()
                .px(10.)
                .pb(8.)
                .child(input.build(kit).key("filter-torrent")),
        )
        .child(list)
        .child(separator(p))
        .child(pager(Panel::Torrents, nav.page, result.torrent_count, p));
    if browse {
        panel = panel.child(separator(p)).child(
            action(row().items_center().h(38.).w_full().px(12.).gap(8.), p)
                .key("all-files")
                .label("Browse matching files")
                .child(icon(&FILE, 16.).color(p.accent))
                .child(label(
                    if nav.filters.active() {
                        "Matching files"
                    } else {
                        "All files"
                    },
                    STRONG,
                    p.accent,
                ))
                .child(label(number(result.file_count), NUM, p.dim))
                .child(el().grow(1.))
                .child(icon(&NEXT, 15.).color(p.accent))
                .on_press(|s: &mut Preview| {
                    s.choosing = true;
                    s.nav.panel = Panel::Files;
                }),
        );
    }
    panel
}

pub(super) fn empty(s: &Preview, p: Palette, compact: bool) -> El {
    let mut page = flex()
        .h_full()
        .items_center()
        .justify_center()
        .gap(12.)
        .child(label("No matching torrents", TITLE, p.dim));
    if s.nav.results.file_count > 0 {
        page = page.child(show("View files without torrents", Panel::Files, p));
    }
    if compact {
        page = page.child(show("Filters", Panel::Filters, p));
    }
    if s.nav.filters.active() {
        page = page.child(reset(p).key("reset-empty"));
    }
    page
}

fn file(s: &Preview, f: &FileChoice, p: Palette) -> El {
    let base = f.via.clone().unwrap_or_else(|| s.focus.base.clone());
    let hash = f.digest.clone();
    let dir = f.folder.clone();
    let choose_path = !s.query.text.is_empty() && (f.alias || s.query.text.trim().starts_with('/'));
    let title = row()
        .w_full()
        .gap(8.)
        .items_center()
        .child(flex().child(clipped(&f.name, NAME, p.ink)))
        .child(label(&f.size, NUM, p.dim));
    let location = row()
        .w_full()
        .gap(8.)
        .items_center()
        .child(flex().child(clipped(&dir, NUM, p.dim)))
        .child(label(count(f.views, "torrent"), CAPTION, p.dim));
    action(row().items_center().w_full().h(47.).px(12.).gap(9.), p)
        .child(icon(&FILE, 16.).color(p.accent))
        .child(flex().gap(4.).child(title).child(location))
        .label(format!("Inspect {}", f.name))
        .help(format!("{dir}/{}", f.name))
        .on_press(move |s: &mut Preview, tx: &mut Tx| {
            let before = s.url();
            if choose_path {
                s.nav.filters.folder = dir.clone();
                s.nav.expand_scope();
            }
            s.transition(
                before,
                Focus {
                    design: Design::Browse,
                    base: base.clone(),
                    other: None,
                    file: Some(hash.clone()),
                },
                tx,
            );
            s.inspecting = true;
        })
}

fn files(s: &Preview, p: Palette) -> El {
    let nav = &s.nav;
    let n = nav.results.file_count;
    let mut list = flex()
        .w_full()
        .key("file-viewport")
        .scroll(Default::default());
    if nav.files.is_empty() {
        list = list.child(label("No matching files", BODY, p.dim).padding(14.));
    } else {
        list = list.child(
            col()
                .w_full()
                .key("found-files")
                .growth(GrowthSpec::default())
                .virtual_rows(
                    nav.files.len(),
                    47.,
                    |s: &Preview, i| format!("find-{}", s.nav.files[i].digest.full()).into(),
                    move |s: &Preview, i| file(s, &s.nav.files[i], p),
                ),
        );
    }
    flex()
        .h_full()
        .child(heading("FILES", n, p))
        .child(separator(p))
        .child(list)
        .child(separator(p))
        .child(pager(Panel::Files, nav.file_page, n, p))
}

pub(super) fn results(s: &Preview, p: Palette, kit: &Kit, w: f32) -> El {
    let compact = w < 850.;
    let mut top = row().w_full().h(43.).px(10.).gap(4.).items_center();
    if compact {
        for (title, tab) in [
            ("Filters", Panel::Filters),
            ("Torrents", Panel::Torrents),
            ("Files", Panel::Files),
        ] {
            let active = s.nav.panel == tab;
            let mut button = show(title, tab, p).key(format!("panel-{title}"));
            if active {
                button = button.fill(p.selected);
            }
            top = top.child(button);
        }
    } else {
        top = top.child(label(
            if s.query.text.trim().is_empty() {
                "Library"
            } else {
                "Search results"
            },
            TITLE,
            p.ink,
        ));
    }
    let mut body = flex()
        .w_full()
        .child(
            top.child(el().grow(1.)).child(
                button("Close", p)
                    .key("close-search")
                    .on_press(Preview::close_search),
            ),
        )
        .child(separator(p));
    if s.nav.filters.active() {
        body = body.child(scope(s, p));
    }
    if compact {
        let panel = match s.nav.panel {
            Panel::Filters => tree(s, p),
            Panel::Torrents => rail(s, p, kit, false, false),
            Panel::Files => files(s, p),
        };
        body.child(flex().w_full().child(panel.w_full()))
    } else {
        body.child(
            row()
                .grow(1.)
                .min_h(0.)
                .w_full()
                .child(tree(s, p).w((w * 0.2).clamp(205., 280.)))
                .child(rail(s, p, kit, false, false).w((w * 0.27).clamp(260., 354.)))
                .child(files(s, p)),
        )
    }
}
