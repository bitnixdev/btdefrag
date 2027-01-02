//! The torrent is context for the visible files. Its controls share the same
//! inspector as an original entry, a linked file and the download selection.
mod swarm;

use super::*;
use crate::domain::{ActionKind, Route};
use crate::views::{
    actions, empty, fact, files, item, line, list_heading, notice, settings, status, timestamp,
};
use btdefrag_web_types::{
    BrowseAvailability, BrowseDetails, BrowsePieces, BrowseTorrent, TorrentHistory,
};

pub(super) fn pane(s: &UiState, page: &BrowsePage, kit: &Kit, p: Palette, compact: bool) -> El {
    let panel = flex()
        .w_full()
        .key("torrent-info")
        .scroll(Default::default());
    if s.browse_update()
        .is_some_and(|update| update.members || page.details.is_none())
    {
        return panel.child(pane_message("Loading details…", p).role("status"));
    }
    let Some(t) = &page.active else {
        return panel.child(
            pane_message("Torrent no longer available", p)
                .key("torrent-not-found")
                .role("alert")
                .child(reset(p)),
        );
    };
    let hash = InfoHashHex::new(&t.info_hash);
    let state = TorrentStatus::parse(&t.state);
    let mut heading = row()
        .w_full()
        .items_center()
        .gap(8.)
        .child(label("TORRENT", SMALL, p.dim).role("heading"))
        .child(status(
            if state == TorrentStatus::Unknown {
                t.state.as_str()
            } else {
                state.label()
            },
            p.swarm(state),
        ));
    if !compact {
        let close = if state.is_pending_magnet() {
            Go::Reset
        } else {
            Go::Info(false)
        };
        heading = heading.child(el().grow(1.)).child(go(
            button("Close", p)
                .label("Close torrent details")
                .key("close-torrent"),
            close,
        ));
    }
    let mut header = item()
        .fill(p.chrome)
        .gap(9.)
        .key("torrent-header")
        .child(heading)
        .child(
            label(&t.name, TITLE, p.ink)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        );
    if compact || state.is_pending_magnet() {
        let mut summary = line();
        let version = TorrentMetaVersion::parse(&t.meta_version);
        if version.is_known() {
            summary = summary.child(label(version.label(), STRONG, p.dim));
        }
        if !state.is_pending_magnet() {
            summary = summary
                .child(label(count(t.files, "file"), BODY, p.ink))
                .child(label(ByteSize::new(t.size).to_string(), BODY, p.ink));
            if page
                .details
                .as_ref()
                .and_then(|d| d.history.as_ref())
                .is_none()
            {
                summary = summary.child(label(
                    format!("{} uploaded", ByteSize::new(t.uploaded)),
                    BODY,
                    p.ink,
                ));
            }
        }
        summary = summary.child(label(count(t.peer_count, "peer"), BODY, p.ink));
        header = header.child(summary);
    }
    let mut controls = line();
    if state.is_pending_magnet() {
        controls = controls.child(actions::cancel_magnet(
            s,
            &hash,
            state == TorrentStatus::Failed,
        ));
    } else {
        if state == TorrentStatus::Seeding {
            controls = controls.child(
                actions::mutation(
                    s,
                    ActionKind::StopTorrent(hash.clone()),
                    "Stop seeding",
                    "Stopping…",
                    p.warn,
                    true,
                )
                .key(format!("stop-torrent-{hash}")),
            );
        } else if matches!(state, TorrentStatus::Registered | TorrentStatus::Stopped)
            && page.pieces.is_some_and(|counts| counts.have > 0)
        {
            controls = controls.child(
                actions::mutation(
                    s,
                    ActionKind::StartTorrent(hash.clone()),
                    "Start seeding",
                    "Starting…",
                    p.good,
                    true,
                )
                .key(format!("start-torrent-{hash}")),
            );
        }
        controls = controls.child(go(
            button_with_ink("Has pieces", p.good, p)
                .key("torrent-has-pieces")
                .help("Show files with at least one piece in the library")
                .child(icon(&NEXT, 14.).color(p.good)),
            Go::Subset(MemberFilter::HasPieces),
        ));
    }
    let mut panel = panel.child(header.child(controls));
    if let Some(details) = &page.details {
        if state.is_pending_magnet() {
            panel = panel.child(magnet(state, details, p));
        }
        if let Some(pieces) = torrent_pieces(page)
            && (pieces.total > 0 || !state.is_pending_magnet())
        {
            panel = panel.child(coverage(t, details, pieces, p));
        }
        if let Some(live) = &details.swarm {
            panel = panel.child(swarm::summary(live, p));
        }
        if let Some(saved) = &details.history {
            panel = panel.child(history(saved, p));
        }
    }
    if let Some(files) = page.availability
        && !state.is_pending_magnet()
    {
        panel = panel.child(availability(files, p));
    }
    panel = panel.child(
        item()
            .child(
                line()
                    .child(label("Info hash", STRONG, p.ink))
                    .child(actions::copy(kit, "info hash", hash.full(), p).key("copy-info-hash")),
            )
            .child(
                label(hash.full(), NUM, p.dim)
                    .w_full()
                    .wrap_anywhere()
                    .selectable(true),
            ),
    );
    let Some(details) = &page.details else {
        return panel.child(empty("Tracker details unavailable"));
    };
    let pending = state.is_pending_magnet();
    if let Some(live) = &details.swarm
        && !live.peers.is_empty()
    {
        panel = panel.child(swarm::peers(live, p));
    }
    if let Some(total) = details.configured_public_trackers {
        let note = match (total, pending, details.trackers.is_empty()) {
            (0, _, _) => "Add tracker lists in Settings to use public trackers.",
            (_, true, false) => {
                "Magnet trackers run first. Public trackers help if metadata lookup stalls."
            }
            (_, true, true) => "Public trackers help find peers for metadata lookup.",
            (_, false, _) => {
                "Public swarms also use these trackers. Private torrents use only their own trackers."
            }
        };
        panel = panel.child(
            item()
                .child(
                    files::link(
                        &format!("Configured public trackers ({})", number(total)),
                        Route::Settings,
                    )
                    .key("configured-public-trackers"),
                )
                .child(label(note, BODY, p.dim).w_full().wrap()),
        );
    }
    let source = if pending {
        "Trackers from magnet"
    } else {
        "Trackers from torrent or magnet"
    };
    panel = panel.child(list_heading(source, details.trackers.len()));
    if details.trackers.is_empty() {
        return panel.child(empty("None supplied"));
    }
    panel.children(
        details
            .trackers
            .iter()
            .enumerate()
            .map(|(i, url)| settings::endpoint(kit, url, i)),
    )
}

fn history(saved: &TorrentHistory, p: Palette) -> El {
    let total = |title, bytes| {
        fact(title, ByteSize::new(bytes))
            .help(format!("{} bytes across all sessions", number(bytes)))
    };
    let mut body = item()
        .key("torrent-history")
        .child(label("Transfer history", STRONG, p.ink).role("heading"))
        .child(
            line()
                .child(total("Downloaded", saved.downloaded))
                .child(total("Uploaded", saved.uploaded)),
        );
    for (title, time) in [
        ("Last seeder seen", &saved.last_seeder_seen_at),
        ("Last download", &saved.last_download_at),
        ("Last upload", &saved.last_upload_at),
    ] {
        let date = time
            .as_deref()
            .map_or_else(|| "Unknown".to_owned(), timestamp);
        body = body.child(
            line()
                .child(label(title, CAPTION, p.dim))
                .child(el().grow(1.))
                .child(label(date, NUM, p.ink).selectable(true)),
        );
    }
    body
}

fn availability(files: BrowseAvailability, p: Palette) -> El {
    let mut list = col().w_full().child(crate::views::band("All file entries"));
    for (subset, title, total) in [
        (MemberFilter::Available, "Available", files.available),
        (MemberFilter::Downloading, "Downloading", files.downloading),
        (MemberFilter::Linked, "Linked", files.linked),
    ] {
        let row = filters::option(title, total, false, p)
            .h(34.)
            .key(format!("torrent-{title}"))
            .label(format!(
                "Show {} {} files",
                number(total),
                title.to_ascii_lowercase()
            ))
            .child(icon(&NEXT, 14.).color(p.accent));
        list = list.child(go(row, Go::Subset(subset)));
    }
    list.child(separator(p))
}

fn magnet(state: TorrentStatus, details: &BrowseDetails, p: Palette) -> El {
    let detail = details.status_detail.as_deref().unwrap_or_default();
    if state == TorrentStatus::Failed {
        notice("Magnet resolution failed", detail, p.bad)
            .key("magnet-failed-callout")
            .role("alert")
    } else {
        let title = if state == TorrentStatus::AwaitingRegistration {
            "Metadata verified"
        } else {
            "Fetching magnet metadata"
        };
        notice(title, detail, p.accent)
            .key("magnet-resolving-callout")
            .role("status")
    }
}

fn coverage(t: &BrowseTorrent, details: &BrowseDetails, pieces: BrowsePieces, p: Palette) -> El {
    let ratio = PieceRatio::new(pieces.verified(), pieces.total);
    let title = if TorrentStatus::parse(&t.state).is_pending_magnet() {
        "Metadata pieces"
    } else {
        "Verified pieces"
    };
    let mut body = item().child(
        line()
            .child(fact(
                title,
                format!("{}/{}", number(pieces.verified()), number(pieces.total)),
            ))
            .child(piece_meter(ratio, 82., p)),
    );
    if pieces.staged > 0 {
        body = body.child(
            line().child(fact("In library", number(pieces.have))).child(
                fact("Staged pieces", number(pieces.staged))
                    .help("Verified pieces held by active downloads, included in the total above"),
            ),
        );
    }
    if details.piece_length > 0 {
        body = body.child(fact("Piece size", ByteSize::new(details.piece_length)));
    }
    body
}
