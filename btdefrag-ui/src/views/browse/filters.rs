use super::*;

pub(super) fn condition(filter: FileFilter) -> Option<&'static str> {
    Some(match filter {
        FileFilter::Any => return None,
        FileFilter::Shared => "Shared files",
        FileFilter::Copies => "Multiple paths",
        FileFilter::Paused => "Paused files",
        FileFilter::Unmatched => "Unmatched",
    })
}

fn heading(title: &str, p: Palette) -> El {
    row()
        .w_full()
        .px(12.)
        .h(31.)
        .items_center()
        .child(label(title, SMALL, p.dim))
}

pub(super) fn option(title: &str, n: i64, selected: bool, p: Palette) -> El {
    let mut item = action(row().w_full().items_center().gap(7.).px(12.).h(25.), p).label(title);
    if selected {
        item = item.fill(p.selected);
    }
    item.child(clipped(title, STRONG, if selected { p.accent } else { p.ink }).grow(1.))
        .child(label(
            number(n),
            NUM,
            if selected { p.accent } else { p.dim },
        ))
}

fn folder(
    path: &str,
    depth: usize,
    selected: bool,
    open: bool,
    total: Option<i64>,
    p: Palette,
) -> El {
    let ink = if selected { p.accent } else { p.dim };
    let mut item = action(
        row()
            .w_full()
            .h(25.)
            .items_center()
            .gap(5.)
            .pl(7. + 10. * depth.min(5) as f32)
            .pr(10.),
        p,
    )
    .key(format!("dir-{path}"))
    .label(format!("Browse {path}"))
    .help(path)
    .child(icon(if open { &DOWN } else { &RIGHT }, 14.).color(ink))
    .child(icon(if depth == 0 { &DRIVE } else { &FOLDER }, 15.).color(ink))
    .child(
        clipped(
            filename(path),
            STRONG,
            if selected { p.accent } else { p.ink },
        )
        .grow(1.),
    );
    if selected {
        item = item.fill(p.selected);
    }
    if let Some(total) = total {
        item = item.child(label(number(total), NUM, ink));
    }
    go(item, Go::Folder(path.to_owned()))
}

pub(super) fn tree(
    q: &BrowseQuery,
    page: &BrowsePage,
    p: Palette,
    full: bool,
    updating: bool,
) -> El {
    let files = q.view == BrowseView::Files;
    let roots = heading("DISK ROOTS", p)
        .h(36.)
        .child(el().grow(1.))
        .child(label(
            if files { "FILES" } else { "TORRENTS" },
            SMALL,
            p.dim,
        ))
        .help("Counts include all subfolders. Large folder totals are omitted.");
    let total = if files {
        page.total_files
    } else {
        page.states.iter().map(|(_, n)| n).sum()
    };
    let mut folders = flex()
        .w_full()
        .min_h(84.)
        .key("browse-folders")
        .scroll(Default::default())
        .child(go(
            option("All locations", total, q.folder.is_empty(), p).key("all-locations"),
            Go::Folder(String::new()),
        ));
    let root = page.root.as_deref().unwrap_or("/");
    let current = if q.folder.is_empty() { root } else { &q.folder };
    let mut depth = 0;
    for (i, _) in current.match_indices('/').skip(1) {
        let path = &current[..=i];
        if path.len() < root.len() && current.starts_with(root) {
            continue;
        }
        folders = folders.child(folder(path, depth, path == q.folder, true, None, p));
        depth += 1;
    }
    if updating {
        folders = folders.child(
            label("Loading folders…", CAPTION, p.dim)
                .ml(12.)
                .mt(12.)
                .role("status"),
        );
    } else {
        for child in &page.folders.rows {
            let total = if files { child.files } else { child.torrents };
            folders = folders.child(folder(&child.path, depth, false, false, total, p));
        }
        if page.root.is_none() && page.folders.rows.is_empty() && q.folder.is_empty() {
            folders = folders.child(label("No tracked folders", CAPTION, p.dim).ml(12.).mt(12.));
        }
    }
    let mut facets = col()
        .w_full()
        .pb(8.)
        .child(separator(p))
        .child(heading("TORRENT STATE", p).help("Torrent totals across the library"));
    for (id, title) in [
        ("seeding", "Seeding"),
        ("stopped", "Stopped"),
        ("verifying", "Verifying"),
        ("registered", "Registered"),
        ("discovered", "Discovered"),
    ] {
        let n = page
            .states
            .iter()
            .find(|(state, _)| state == id)
            .map_or(0, |(_, n)| *n);
        let selected = q.state == id;
        if id == "discovered" && n == 0 && !selected {
            continue;
        }
        facets = facets.child(go(
            option(title, n, selected, p)
                .key(format!("state-{id}"))
                .child(dot(p.swarm(TorrentStatus::parse(id)))),
            Go::State(if selected { String::new() } else { id.into() }),
        ));
    }
    facets = facets
        .child(el().h(9.))
        .child(separator(p))
        .child(heading("FILE CONDITION", p).help("Distinct file totals across the library"));
    for (filter, n, key, help) in [
        (
            FileFilter::Shared,
            page.shared,
            "shared",
            "Files linked to two or more distinct torrents",
        ),
        (
            FileFilter::Copies,
            page.copies,
            "copies",
            "Files with multiple tracked disk paths",
        ),
        (
            FileFilter::Paused,
            page.paused,
            "paused",
            "Paused across every torrent that references the file",
        ),
        (
            FileFilter::Unmatched,
            page.unmatched,
            "unmatched",
            "Files without a source torrent. Opens file results.",
        ),
    ] {
        let selected = filter == q.has;
        facets = facets.child(go(
            option(condition(filter).unwrap(), n, selected, p)
                .key(format!("has-{key}"))
                .help(help),
            Go::Condition(if selected { FileFilter::Any } else { filter }),
        ));
    }
    let mut tree = col()
        .key("folders-pane")
        .h_full()
        .min_h(0.)
        .fill(p.chrome)
        .border_sides([0., 1., 0., 0.], p.line)
        .child(roots)
        .child(folders);
    if !updating {
        tree = tree.child(pager(&page.folders, Window::Folders, "folders", p).key("folders-pager"));
    }
    tree = tree.child(
        col()
            .w_full()
            .min_h(0.)
            .shrink()
            .key("browse-facets")
            .scroll(Default::default())
            .child(facets),
    );
    if full {
        tree = tree.w_full();
    }
    tree
}
