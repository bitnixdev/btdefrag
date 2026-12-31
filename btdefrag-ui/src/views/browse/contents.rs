use super::*;
use btdefrag_web_types::{BrowseMember, BrowsePieces, BrowseTorrent};

fn details(p: Palette, open: bool) -> El {
    go(
        button("Details", p)
            .key("torrent-details")
            .label("Torrent details")
            .a11y_selected(open)
            .fill(if open { p.selected } else { p.base })
            .help(if open {
                "Hide torrent details"
            } else {
                "Show seeding controls, piece counts and trackers in the inspector"
            }),
        Go::Info(!open),
    )
}

fn piece_count(pieces: BrowsePieces, p: Palette) -> El {
    let ink = if pieces.verified() == pieces.total {
        p.good
    } else {
        p.warn
    };
    label(
        format!(
            "{}/{} pieces",
            number(pieces.verified()),
            number(pieces.total as i64)
        ),
        STRONG,
        ink,
    )
    .help("Verified pieces in the library and active downloads. Shared boundaries count once.")
}

fn heading(
    t: &BrowseTorrent,
    pieces: Option<BrowsePieces>,
    p: Palette,
    w: f32,
    compact: bool,
    open: bool,
    short: bool,
) -> El {
    let status = TorrentStatus::parse(&t.state);
    let ink = p.swarm(status);
    let mut title = row().w_full().items_center().gap(8.);
    if compact {
        title = title.child(show("Results", Pane::Results, p).key("show-results"));
    }
    title = title
        .child(clipped(&t.name, if w < 450. { TITLE } else { HEADING }, p.ink).truncate_middle());
    if w > 425. && !t.meta_version.is_empty() {
        title = title.child(label(
            TorrentMetaVersion::parse(&t.meta_version).label(),
            STRONG,
            p.dim,
        ));
    }
    title = title.child(el().grow(1.));
    if short {
        if w >= 580.
            && let Some(pieces) = pieces
        {
            title = title.child(piece_count(pieces, p));
        }
        return title.child(details(p, open)).px(10.).py(4.);
    }
    title = title.child(details(p, open));
    let mut summary = row()
        .w_full()
        .items_center()
        .gap(if w < 440. { 7. } else { 10. })
        .flex_wrap()
        .child(dot(ink))
        .child(label(&t.state, STRONG, ink))
        .child(label(count(t.files, "file"), BODY, p.ink))
        .child(label(ByteSize::new(t.size).to_string(), BODY, p.ink))
        .child(label(count(t.peer_count, "peer"), BODY, p.ink))
        .child(label(
            format!("{} uploaded", ByteSize::new(t.uploaded)),
            BODY,
            p.ink,
        ));
    if let Some(pieces) = pieces {
        summary = summary.child(piece_count(pieces, p));
    }
    if w > 540. {
        summary = summary
            .child(label(InfoHashHex::new(&t.info_hash).short(), NUM, p.dim).help(&t.info_hash));
    }
    col()
        .w_full()
        .px(if w < 435. { 10. } else { 16. })
        .py(13.)
        .gap(9.)
        .child(title)
        .child(summary)
}

pub(super) fn filters_by_piece(subset: MemberFilter) -> bool {
    matches!(subset, MemberFilter::HasPieces | MemberFilter::Gaps)
}

fn file_filter(s: &UiState, kit: &Kit) -> El {
    let edit = s.within_edit();
    let mut input = search_field(edit, kit)
        .label("Filter torrent files")
        .placeholder("Filter files")
        .on_edit(UiState::within_edit_mut)
        .on_change(UiState::edited_within)
        .on_submit(UiState::search_within);
    if !edit.text.is_empty() {
        input = input
            .clear_button()
            .clear_button_label("Clear torrent filter")
            .on_action(|s: &mut UiState, tx: &mut Tx| {
                *s.within_edit_mut() = Default::default();
                s.search_within(tx);
            });
    }
    col().min_w(134.).grow(1.).child(
        input
            .build(kit)
            .key("torrent-filter")
            .help("Filter this torrent by filename, disk path or SHA-256")
            .help_above(),
    )
}

fn tabs(
    q: &BrowseQuery,
    t: &BrowseTorrent,
    pieces: Option<BrowsePieces>,
    p: Palette,
    w: f32,
) -> El {
    let mut tabs = filter_bar(p);
    let mut coverage = row().items_center().gap(3.);
    let scoped = !q.folder.is_empty() || !q.q.is_empty() || q.has != FileFilter::Any;
    for (subset, title, help) in [
        (
            MemberFilter::Matched,
            "Matches",
            "Only entries matching the current folder and search",
        ),
        (
            MemberFilter::All,
            "Files",
            "Every original entry in this torrent",
        ),
        (
            MemberFilter::Shared,
            "Shared",
            "Entries used by another torrent",
        ),
        (
            MemberFilter::Unbound,
            "Unbound",
            "Original entries with no linked file",
        ),
        (
            MemberFilter::Available,
            "Available",
            "Entries that can be selected for download",
        ),
        (
            MemberFilter::Downloading,
            "Downloading",
            "Entries with a pending or active transfer",
        ),
        (
            MemberFilter::Linked,
            "Linked",
            "Entries linked to a managed file",
        ),
        (
            MemberFilter::HasPieces,
            "Has pieces",
            "Files with at least one piece in the library for this torrent",
        ),
        (
            MemberFilter::Gaps,
            "Gaps",
            "Entries missing a piece in the library for this torrent",
        ),
    ] {
        // The inspector opens one of these file groups. Keep only the active
        // group in the tab strip so the common filters remain easy to reach.
        if matches!(
            subset,
            MemberFilter::Available | MemberFilter::Downloading | MemberFilter::Linked
        ) && q.subset != subset
        {
            continue;
        }
        if subset == MemberFilter::Matched && !scoped {
            continue;
        }
        let selected = q.subset == subset
            || (!scoped && q.subset == MemberFilter::Matched && subset == MemberFilter::All);
        let ink = if selected {
            p.accent
        } else if subset == MemberFilter::HasPieces && pieces.is_some_and(|counts| counts.have > 0)
        {
            p.good
        } else if subset == MemberFilter::Gaps
            && pieces.is_some_and(|counts| counts.have < counts.total)
        {
            p.warn
        } else {
            p.dim
        };
        let mut tab = filter_hint(filter_tab(title, selected, ink, w, p), help, w)
            .key(format!("subset-{title}"));
        if subset == MemberFilter::All && w > 460. {
            tab = tab.child(label(number(t.files), NUM, ink));
        }
        let tab = go(tab, Go::Subset(subset));
        if filters_by_piece(subset) {
            coverage = coverage.child(tab);
        } else {
            tabs = tabs.child(tab);
        }
    }
    // Keep complementary filters together if the row wraps on a phone.
    tabs.child(coverage)
}

pub(super) fn pane(
    s: &UiState,
    q: &BrowseQuery,
    page: &BrowsePage,
    kit: &Kit,
    p: Palette,
    (w, h): (f32, f32),
    compact: bool,
) -> El {
    let Some(t) = page.active.as_ref() else {
        return if q.torrent.is_empty() {
            pane_message("No torrent selected", p)
        } else {
            pane_message("Torrent no longer available", p).child(reset(p).key("reset-contents"))
        };
    };
    let status = TorrentStatus::parse(&t.state);
    if status.is_pending_magnet() {
        let (title, message) = match status {
            TorrentStatus::Failed => (
                "Metadata unavailable",
                "No files to show. Check the error in Details.",
            ),
            TorrentStatus::AwaitingRegistration => (
                "Metadata verified",
                "Files will appear when registration finishes.",
            ),
            _ => (
                "Fetching metadata",
                "Files will appear when the magnet resolves.",
            ),
        };
        let mut body = flex().h_full();
        if compact {
            body = body.child(
                row()
                    .w_full()
                    .px(12.)
                    .py(8.)
                    .items_center()
                    .child(show("Results", Pane::Results, p).key("show-results"))
                    .child(el().grow(1.))
                    .child(details(p, false)),
            );
        }
        return body.child(pane_message(title, p).child(label(message, BODY, p.dim).wrap()));
    }
    let pieces = torrent_pieces(page).filter(|c| c.total > 0);
    let open = q.info && !s.selection().reviewing() && s.selection().entry(page).is_none();
    // On short windows let the title and filters scroll away. Pin the
    // download controls so a selection can be acted on from any row.
    let short = h < 480.;
    let mut header = col()
        .w_full()
        .child(heading(t, pieces, p, w, compact, open, short));
    if !page
        .torrents
        .rows
        .iter()
        .any(|row| row.info_hash == t.info_hash)
    {
        header = header.child(
            label(
                "Viewing a source outside this results page",
                CAPTION,
                p.accent,
            )
            .w_full()
            .px(14.)
            .pb(8.)
            .wrap(),
        );
    }
    let mut filters = tabs(q, t, pieces, p, w);
    if t.files > 0 || !q.within.is_empty() {
        filters = filters.child(file_filter(s, kit));
    }
    header = header.child(filters);
    let mut body = flex().h_full();
    let mut list = flex()
        .w_full()
        .key("browse-members")
        .scroll(Default::default());
    if short {
        list = list.child(header);
    } else {
        body = body.child(header);
    }
    if s.browse_update().is_some_and(|u| u.members) {
        return body.child(
            list.child(
                pane_message("Loading files…", p)
                    .role("status")
                    .key("members-loading"),
            ),
        );
    }
    let choices = selection::Choices::new(s, t, kit);
    if let Some(bar) = choices.toolbar(&page.members.rows, p, w) {
        if short {
            list = list.child(bar.sticky_top(0.));
        } else {
            body = body.child(bar);
        }
    }
    if page.members.rows.is_empty() {
        let text = match q.subset {
            _ if !q.members.is_empty() => "No matching files left on this page",
            _ if !q.within.is_empty() => "No files match this search",
            MemberFilter::Available => "No files available for download",
            MemberFilter::Downloading => "No downloads in progress",
            MemberFilter::Linked => "No files linked",
            MemberFilter::Shared => "No files shared with another torrent",
            MemberFilter::Unbound => "All entries are linked",
            MemberFilter::HasPieces | MemberFilter::Gaps if pieces.is_none() => {
                "No pieces recorded for this torrent"
            }
            MemberFilter::HasPieces => "No files have verified pieces",
            MemberFilter::Gaps => "No entries have missing pieces",
            _ if t.files == 0 => "No file entries in this torrent",
            _ => "No entries match these filters",
        };
        let mut notice = pane_message(text, p);
        if !q.members.is_empty() {
            notice = notice.child(go(
                button("First page", p).key("first-entries"),
                Go::Page(Window::Members, String::new()),
            ));
        } else if !q.within.is_empty() {
            notice = notice.child(go(
                button("Clear file search", p),
                Go::Within(String::new()),
            ));
        } else if t.files > 0 {
            notice = notice.child(go(
                button("Show all files", p),
                Go::Subset(MemberFilter::All),
            ));
        }
        list = list.child(notice.key("members-empty").py(16.));
    } else {
        let inspected = s.selection().entry(page);
        for m in &page.members.rows {
            let active = if s.selection().reviewing() || (q.info && inspected.is_none()) {
                false
            } else if let Some(entry) = inspected {
                m.index == entry.index
            } else {
                page.inspector
                    .as_ref()
                    .is_some_and(|i| m.file.as_ref().is_some_and(|f| i.file.id == f.id))
            };
            list = list.child(member(m, active, &choices, p, w, q.subset));
        }
    }
    body.child(list)
        .child(pager(&page.members, Window::Members, "entries", p).key("members-pager"))
}

fn member(
    m: &BrowseMember,
    selected: bool,
    choices: &selection::Choices<'_>,
    p: Palette,
    w: f32,
    subset: MemberFilter,
) -> El {
    let ink = if selected { p.accent } else { p.ink };
    let mut item = col()
        .w_full()
        .h(57.)
        .key(format!("slot-{}", m.index))
        .border_sides([0., 0., 1., 0.], p.line);
    if selected {
        item = item
            .fill(p.selected)
            .border_sides([0., 0., 1., 3.], p.accent);
    }
    // A file can already have a location while another copy is downloading.
    let Some(f) = m
        .file
        .as_ref()
        .filter(|_| subset != MemberFilter::Downloading || m.download.is_none())
    else {
        return choices.entry(m, item, subset, p, w, ink);
    };
    let title = row()
        .w_full()
        .h(31.)
        .items_center()
        .px(13.)
        .gap(9.)
        .child(icon(&FILE, 16.).color(if selected { p.accent } else { p.dim }))
        .child(clipped(&m.path, NAME, ink).truncate_middle().grow(1.))
        .child(label(ByteSize::new(m.size).to_string(), NUM, p.dim))
        .child(coverage(
            m.have_pieces,
            m.total_pieces,
            p,
            if w >= 510. { 65. } else { 0. },
        ));
    let pieces = PieceRatio::new(m.have_pieces, m.total_pieces);
    let details = |line: El| {
        if filters_by_piece(subset) {
            line.child(el().grow(1.).key("pieces-spacer"))
                .child(label(format!("{pieces} pieces"), NUM, p.dim).key("piece-count"))
        } else {
            line
        }
    };
    let mut line = row().w_full().h(21.).items_center().pl(38.).pr(13.).gap(7.);
    let w = if filters_by_piece(subset) {
        w - 100.
    } else {
        w
    };
    let inspect = Go::File(f.sha256.clone());
    item = item.child(go(
        action(title, p)
            .key(format!("member-{}", m.index))
            .label(format!("Inspect {}", m.path)),
        inspect.clone(),
    ));
    if f.paused {
        line = line.child(label("Paused", STRONG, p.idle).key("paused"));
    }
    line = line.child(go(
        action(row().h(20.).items_center(), p)
            .key("show-paths")
            .label(format!("Show paths for {}", m.path))
            .child(label(count(f.locations, "path"), CAPTION, p.dim)),
        inspect,
    ));
    if let Some(path) = &m.disk_path
        && filename(path) != filename(&m.path)
        && (m.also_in.is_empty() || w > 545.)
    {
        line = line.child(
            row()
                .items_center()
                .gap(4.)
                .min_w(0.)
                .shrink()
                .max_w(w * 0.28)
                .key("disk-name")
                .child(icon(&DRIVE, 14.).color(p.dim))
                .child(
                    clipped(filename(path), NUM, p.dim)
                        .truncate_middle()
                        .help(path),
                ),
        );
    }
    if m.also_in.is_empty() {
        line = line.child(clipped("Only here", CAPTION, p.dim));
    } else {
        if w > 380. {
            line = line.child(label("Also in", CAPTION, p.dim));
        }
        let limit = if w < 430. || f.paused && w < 480. {
            1
        } else {
            2
        };
        for other in m.also_in.iter().take(limit) {
            let link = action(
                row()
                    .h(20.)
                    .min_w(0.)
                    .shrink()
                    .items_center()
                    .px(6.)
                    .gap(4.)
                    .radius(3.)
                    .fill(p.stripe),
                p,
            )
            .key(format!("also-{}-{}", m.index, other.info_hash))
            .label(format!("Open {} from {}", other.name, m.path))
            .child(clipped(&other.name, CAPTION, p.accent).truncate_middle())
            .child(icon(&NEXT, 12.).color(p.accent));
            line = line.child(go(
                link,
                Go::Source {
                    torrent: other.info_hash.clone(),
                    file: f.sha256.clone(),
                },
            ));
        }
        let rest = f.sources - 1 - limit as i64;
        if rest > 0 {
            line = line.child(go(
                action(label(format!("+{rest}"), CAPTION, p.accent), p).label("Show all sources"),
                Go::File(f.sha256.clone()),
            ));
        }
    }
    item.child(details(line))
}
