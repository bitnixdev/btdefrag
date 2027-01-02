use super::*;
use btdefrag_web_types::{BrowseFile, BrowseTorrent};
use rune::GrowthSpec;

fn switch(view: BrowseView, n: i64, q: &BrowseQuery, p: Palette) -> El {
    let files = view == BrowseView::Files;
    let title = match (files, filtered(q)) {
        (true, true) => "File results",
        (false, true) => "Torrent results",
        (true, false) => "All files",
        (false, false) => "Torrents",
    };
    go(
        action(
            row()
                .w_full()
                .h(40.)
                .px(12.)
                .items_center()
                .gap(7.)
                .fill(p.stripe)
                .border_sides([1., 0., 0., 0.], p.line),
            p,
        )
        .key(if files { "all-files" } else { "all-torrents" })
        .label(title)
        .child(icon(if files { &FILE } else { &BROWSE }, 16.).color(p.accent))
        .child(label(title, STRONG, p.accent))
        .child(if filtered(q) {
            el()
        } else {
            label(number(n), NUM, p.dim)
        })
        .child(el().grow(1.))
        .child(icon(&NEXT, 16.).color(p.accent)),
        Go::View(view),
    )
}

fn empty(q: &BrowseQuery, page: &BrowsePage, p: Palette) -> El {
    let files = q.view == BrowseView::Files;
    if !q.results.is_empty() {
        return pane_message("No results left on this page", p).child(go(
            button("First page", p).key("first-results"),
            Go::Page(Window::Results, String::new()),
        ));
    }
    let no_torrents = !files && page.states.is_empty();
    let title = if no_torrents {
        "No torrents added yet"
    } else if files {
        "No matching files"
    } else {
        "No matching torrents"
    };
    let mut empty = pane_message(title, p);
    if !files && page.total_files > 0 {
        if no_torrents {
            empty = empty.child(label(
                format!("{} on disk", count(page.total_files, "file")),
                BODY,
                p.dim,
            ));
        }
        empty = empty.child(go(
            button(
                if q.q.is_empty() {
                    "Browse files"
                } else {
                    "Search disk paths"
                },
                p,
            )
            .key("search-files"),
            Go::View(BrowseView::Files),
        ));
    }
    if q == &BrowseQuery::default() {
        empty
    } else {
        empty.child(reset(p).key(if files {
            "reset-files"
        } else {
            "reset-torrents"
        }))
    }
}

fn heading<T>(
    title: &str,
    total: i64,
    q: &BrowseQuery,
    window: &BrowseWindow<T>,
    p: Palette,
) -> El {
    let value = if !filtered(q) {
        number(total)
    } else if window.next.is_none() && window.previous.is_none() {
        format!("{} of {}", window.rows.len(), number(total))
    } else {
        format!("{} shown", window.rows.len())
    };
    row()
        .w_full()
        .h(36.)
        .px(11.)
        .items_center()
        .gap(7.)
        .child(label(title, SMALL, p.dim))
        .child(clipped(value, NUM, p.dim))
        .help(format!("{} in this library", number(total)))
        .child(el().grow(1.))
}

fn torrent(t: &BrowseTorrent, page: &BrowsePage, p: Palette) -> El {
    let active = page.active.as_ref().filter(|a| a.info_hash == t.info_hash);
    let selected = active.is_some();
    let linked = page
        .inspector
        .as_ref()
        .is_some_and(|i| i.sources.rows.iter().any(|r| r.info_hash == t.info_hash));
    let ink = if selected || linked { p.accent } else { p.ink };
    let mut title = row()
        .items_center()
        .w_full()
        .gap(5.)
        .child(clipped(&t.name, NAME, ink).truncate_middle());
    if linked && !selected {
        title = title.child(icon(&RELATED, 13.).color(p.accent));
    }
    let mut item = action(
        row().h(48.).w_full().items_center().pl(10.).pr(12.).gap(8.),
        p,
    )
    .key(format!("torrent-{}", t.info_hash))
    .label(format!("Open {}", t.name))
    .help(format!("{} · {} · {}", t.name, t.state, t.info_hash))
    .child(dot(p.swarm(TorrentStatus::parse(&t.state))))
    .child(flex().gap(3.).child(title).child(clipped(
        format!("{} · {}", count(t.files, "file"), ByteSize::new(t.size)),
        CAPTION,
        p.dim,
    )))
    .child(icon(&PEOPLE, 15.).color(p.dim))
    .child(label(number(active.unwrap_or(t).peer_count), NUM, p.dim));
    if selected {
        item = item
            .fill(p.selected)
            .border_sides([0., 0., 0., 3.], p.accent);
    }
    go(item, Go::Torrent(t.info_hash.clone()))
}

pub(super) fn torrents(
    s: &UiState,
    q: &BrowseQuery,
    page: &BrowsePage,
    kit: &Kit,
    p: Palette,
) -> El {
    let total = page.states.iter().map(|(_, n)| n).sum();
    let list = if page.torrents.rows.is_empty() {
        empty(q, page, p).key("empty-results")
    } else {
        flex()
            .w_full()
            .key("browse-results")
            .scroll(Default::default())
            .child(
                col()
                    .w_full()
                    .key("torrent-list")
                    .growth(GrowthSpec::default())
                    .virtual_rows(
                        page.torrents.rows.len(),
                        48.,
                        |s: &UiState, i| {
                            format!(
                                "result-{}",
                                s.library().ready().unwrap().torrents.rows[i].info_hash
                            )
                            .into()
                        },
                        move |s: &UiState, i| {
                            let pg = s.library().ready().unwrap();
                            torrent(&pg.torrents.rows[i], pg, p)
                        },
                    ),
            )
    };
    col()
        .key("torrents-pane")
        .h_full()
        .min_h(0.)
        .fill(p.stripe)
        .border_sides([0., 1., 0., 0.], p.line)
        .child(heading("TORRENTS", total, q, &page.torrents, p).child(label("PEERS", SMALL, p.dim)))
        .child(
            col()
                .w_full()
                .px(9.)
                .pb(7.)
                .child(header::input(s, kit, true, 0.)),
        )
        .child(list)
        .child(pager(&page.torrents, Window::Results, "torrents", p))
        .child(switch(BrowseView::Files, page.total_files, q, p))
}

fn file(f: &BrowseFile, selected: bool, p: Palette, w: f32) -> El {
    let ink = if selected { p.accent } else { p.ink };
    let path = f.path.as_deref().unwrap_or(&f.sha256);
    let mut title = row()
        .w_full()
        .gap(8.)
        .items_center()
        .child(icon(&FILE, 16.).color(ink))
        .child(
            clipped(filename(path), NAME, ink)
                .truncate_middle()
                .grow(1.),
        );
    if f.paused {
        title = title.child(label("Paused", STRONG, p.idle));
    }
    title = title.child(label(ByteSize::new(f.size).to_string(), NUM, p.dim));
    let mut meta = row()
        .w_full()
        .items_center()
        .gap(9.)
        .pl(24.)
        .child(label(count(f.locations, "path"), CAPTION, p.dim))
        .child(if f.size == 0 {
            label("Empty file", CAPTION, p.dim)
        } else if f.sources == 0 {
            label("Unmatched", STRONG, p.warn)
        } else {
            label(
                count(f.sources, "torrent"),
                STRONG,
                if f.sources > 1 { p.accent } else { p.dim },
            )
        });
    if w > 500. {
        meta = meta.child(clipped(path, NUM, p.dim).truncate_middle());
    }
    let mut item = action(
        col()
            .w_full()
            .px(13.)
            .h(59.)
            .justify_center()
            .gap(5.)
            .border_sides([0., 0., 1., 0.], p.line),
        p,
    )
    .key(format!("file-{}", f.sha256))
    .label(format!("Inspect {path}"))
    .help(path)
    .child(title)
    .child(meta);
    if selected {
        item = item
            .fill(p.selected)
            .border_sides([0., 0., 1., 3.], p.accent);
    }
    go(item, Go::File(f.sha256.clone()))
}

pub(super) fn files(
    s: &UiState,
    q: &BrowseQuery,
    page: &BrowsePage,
    kit: &Kit,
    p: Palette,
    w: f32,
) -> El {
    let list = if page.files.rows.is_empty() {
        empty(q, page, p).key("empty-results")
    } else {
        flex()
            .w_full()
            .key("browse-results")
            .scroll(Default::default())
            .child(
                col()
                    .w_full()
                    .growth(GrowthSpec::default())
                    .key("file-list")
                    .virtual_rows(
                        page.files.rows.len(),
                        59.,
                        |s: &UiState, i| {
                            format!("result-{}", s.library().ready().unwrap().files.rows[i].id)
                                .into()
                        },
                        move |s: &UiState, i| {
                            let pg = s.library().ready().unwrap();
                            let f = &pg.files.rows[i];
                            file(
                                f,
                                pg.inspector.as_ref().is_some_and(|a| a.file.id == f.id),
                                p,
                                w,
                            )
                        },
                    ),
            )
    };
    let mut top = heading("FILES", page.total_files, q, &page.files, p).h(47.);
    if q.has != FileFilter::Unmatched {
        if w > 430. {
            top = top.child(label("IN TORRENT", SMALL, p.dim));
        }
        top = top.child(
            col()
                .w((w * 0.42).clamp(158., 280.))
                .shrink()
                .child(header::input(s, kit, true, w)),
        );
    }
    flex()
        .key("files-pane")
        .h_full()
        .child(top)
        .child(separator(p))
        .child(list)
        .child(pager(&page.files, Window::Results, "files", p))
        .child(switch(
            BrowseView::Torrents,
            page.states.iter().map(|(_, n)| n).sum(),
            q,
            p,
        ))
}
