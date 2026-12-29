use super::*;
use btdefrag_web_types::{BrowseMember, BrowsePieces, BrowseTorrent};

fn details(t: &BrowseTorrent, p: Palette) -> El {
    let hash = InfoHashHex::new(&t.info_hash);
    button("Details", p)
        .key("torrent-details")
        .label("Torrent details")
        .help("Seeding controls, tracker status and file actions")
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.open_torrent(hash.clone(), tx);
        })
}

fn piece_count(pieces: BrowsePieces, p: Palette) -> El {
    let ink = if pieces.have == pieces.total {
        p.good
    } else {
        p.warn
    };
    label(
        format!(
            "{}/{} pieces",
            number(pieces.have as i64),
            number(pieces.total as i64)
        ),
        STRONG,
        ink,
    )
    .help("Verified pieces stored for this torrent. Shared boundaries count once.")
}

// Keep the torrent-wide count in the heading when it would crowd the filters.
const INLINE_PIECE_COUNT: f32 = 620.;

fn heading(
    t: &BrowseTorrent,
    pieces: Option<BrowsePieces>,
    p: Palette,
    w: f32,
    compact: bool,
) -> El {
    let status = TorrentStatus::parse(&t.state);
    let ink = p.swarm(status);
    let mut title = row().w_full().items_center().gap(8.);
    if compact {
        title = title.child(show("Results", Pane::Results, p).key("show-results"));
    }
    title = title
        .child(clipped(&t.name, if w < 450. { TITLE } else { HEADING }, p.ink).truncate_middle());
    if w > 425. {
        title = title.child(label(
            TorrentMetaVersion::parse(&t.meta_version).label(),
            STRONG,
            p.dim,
        ));
    }
    title = title.child(el().grow(1.)).child(details(t, p));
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
    if w < INLINE_PIECE_COUNT
        && let Some(pieces) = pieces
    {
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

fn filters_by_piece(subset: MemberFilter) -> bool {
    matches!(subset, MemberFilter::HasPieces | MemberFilter::Gaps)
}

fn tabs(
    q: &BrowseQuery,
    t: &BrowseTorrent,
    pieces: Option<BrowsePieces>,
    p: Palette,
    w: f32,
) -> El {
    let mut tabs = row()
        .w_full()
        .px(6.)
        .min_h(38.)
        .py(5.)
        .flex_wrap()
        .gap(3.)
        .items_center()
        .fill(p.stripe)
        .border_sides([1., 0., 1., 0.], p.line);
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
            MemberFilter::HasPieces,
            "Has pieces",
            "Files with at least one verified piece in this torrent",
        ),
        (
            MemberFilter::Gaps,
            "Gaps",
            "Entries touched by a missing piece in this torrent",
        ),
    ] {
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
        let mut tab = action(
            row()
                .items_center()
                .px(if w < 350. {
                    4.
                } else if w < 420. {
                    6.
                } else {
                    9.
                })
                .h(26.)
                .gap(6.)
                .radius(4.),
            p,
        )
        .label(title)
        .a11y_selected(selected)
        .help(help)
        .key(format!("subset-{title}"))
        .child(label(title, STRONG, ink));
        if selected {
            tab = tab.fill(p.selected);
        }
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
    tabs = tabs.child(coverage);
    if w >= INLINE_PIECE_COUNT
        && let Some(pieces) = pieces
    {
        tabs = tabs
            .child(el().grow(1.))
            .child(piece_count(pieces, p).mr(8.));
    }
    tabs
}

pub(super) fn pane(
    q: &BrowseQuery,
    page: &BrowsePage,
    p: Palette,
    w: f32,
    compact: bool,
    updating: bool,
) -> El {
    let Some(t) = page.active.as_ref() else {
        return if q.torrent.is_empty() {
            message("No torrent selected", p)
        } else {
            message("Torrent no longer available", p).child(reset(p).key("reset-contents"))
        };
    };
    let pieces = page.pieces.filter(|c| c.total > 0);
    let mut body = flex().h_full().child(heading(t, pieces, p, w, compact));
    if !page
        .torrents
        .rows
        .iter()
        .any(|row| row.info_hash == t.info_hash)
    {
        body = body.child(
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
    body = body.child(tabs(q, t, pieces, p, w).key("member-filters"));
    if updating {
        return body.child(
            message("Loading files…", p)
                .role("status")
                .key("members-loading"),
        );
    }
    if page.members.rows.is_empty() {
        let text = match q.subset {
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
        let mut notice = message(text, p);
        if t.files > 0 {
            notice = notice.child(go(
                button("Show all files", p),
                Go::Subset(MemberFilter::All),
            ));
        }
        body = body.child(notice.key("members-empty"));
    } else {
        let mut list = flex()
            .w_full()
            .key("browse-members")
            .scroll(Default::default());
        for m in &page.members.rows {
            let active = page
                .inspector
                .as_ref()
                .is_some_and(|i| m.file.as_ref().is_some_and(|f| i.file.id == f.id));
            list = list.child(member(m, active, t, p, w, q.subset));
        }
        body = body.child(list);
    }
    body.child(pager(&page.members, Window::Members, "entries", p).key("members-pager"))
}

fn member(
    m: &BrowseMember,
    selected: bool,
    t: &BrowseTorrent,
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
    // Keep exact counts beside the entry, even for unbound files without an inspector.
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
    let Some(f) = &m.file else {
        let hash = InfoHashHex::new(&t.info_hash);
        return action(item, p)
            .label(format!("Unbound entry {}", m.path))
            .help(if filters_by_piece(subset) {
                format!("{pieces} pieces verified. Open torrent details")
            } else {
                "Open torrent details".to_owned()
            })
            .child(title)
            .child(details(
                line.child(label("Unbound", STRONG, p.warn)).child(clipped(
                    "No file linked",
                    CAPTION,
                    p.dim,
                )),
            ))
            .on_press(move |s: &mut UiState, tx: &mut Tx| {
                s.open_torrent(hash.clone(), tx);
            });
    };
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
