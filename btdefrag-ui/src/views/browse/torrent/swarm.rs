//! Inventory and payload from the remote peers in the current sessions.
use super::*;
use btdefrag_web_types::{ConnectedPeer, SwarmSnapshot};

fn copies(s: &SwarmSnapshot) -> String {
    let Some(copies) = s.availability else {
        return if s.total_pieces == 0 {
            "N/A"
        } else {
            "Unknown"
        }
        .into();
    };
    // Rounding up an incomplete copy would imply a missing piece exists.
    if copies.fract() > 0. && copies.fract() < 0.001 {
        return format!(">{:.1}", copies.floor());
    }
    let mut text = format!("{:.3}", (copies * 1000.).floor() / 1000.);
    while text.ends_with('0') && !text.ends_with(".0") {
        text.pop();
    }
    if s.unknown_inventories() > 0 {
        text.insert(0, '≥');
    }
    text
}

pub(super) fn summary(s: &SwarmSnapshot, p: Palette) -> El {
    let hint = "Whole copies across connected peers plus the fraction of pieces with another copy. \
                Excludes local pieces.";
    let mut body = item()
        .key("swarm-summary")
        .child(
            line()
                .child(fact("Connected peers", number(s.peers.len())))
                .child(fact("Seeders", number(s.seeders))),
        )
        .child(fact("Availability", copies(s)).help(hint));
    let unknown = s.unknown_inventories();
    if unknown > 0 {
        body = body.child(
            label(
                format!(
                    "Waiting for piece lists from {}",
                    count(unknown as u64, "peer")
                ),
                BODY,
                p.dim,
            )
            .w_full()
            .wrap(),
        );
    }
    if let Some(report) = s.tracker {
        body = body.child(
            label(
                format!(
                    "Tracker · {} · {}",
                    count(report.seeders, "seeder"),
                    count(report.leechers, "leecher")
                ),
                BODY,
                p.dim,
            )
            .w_full()
            .wrap()
            .help("Latest unexpired tracker report. Trackers may report the same peers."),
        );
    }
    body
}

fn transfer(title: &str, total: u64, rate: u64, p: Palette) -> El {
    let bytes = |n| ByteSize::new(i64::try_from(n).unwrap_or(i64::MAX));
    line()
        .child(label(title, CAPTION, p.dim))
        .child(label(bytes(total).to_string(), NUM, p.ink))
        .child(el().grow(1.))
        .child(label(
            format!("{}/s", bytes(rate)),
            NUM,
            if rate > 0 { p.good } else { p.dim },
        ))
}

fn connection(peer: &ConnectedPeer, total: u32, p: Palette) -> El {
    let transport = if peer.utp { "µTP" } else { "TCP" };
    let direction = if peer.inbound { "Inbound" } else { "Outbound" };
    let pieces = match peer.pieces {
        Some(n) if total > 0 && n == total => "Seeder".into(),
        Some(n) => format!("{} / {} pieces", number(n), number(total)),
        None => "Pieces unknown".into(),
    };
    let mut status = line()
        .child(label(format!("{direction} {transport}"), CAPTION, p.dim))
        .child(label(pieces, CAPTION, p.dim));
    if peer.interested {
        status = status
            .child(label("Interested", CAPTION, p.good).help("This peer wants pieces from us"));
    }
    item()
        .child(
            label(
                peer.address.as_deref().unwrap_or("Address unknown"),
                NUM,
                p.ink,
            )
            .w_full()
            .wrap_anywhere()
            .selectable(true),
        )
        .child(
            label(
                peer.client.as_deref().unwrap_or("Unknown client"),
                BODY,
                p.ink,
            )
            .w_full()
            .wrap_anywhere()
            .selectable(true),
        )
        .child(status)
        .child(transfer("Uploaded", peer.uploaded, peer.upload_rate, p))
        .child(transfer(
            "Downloaded",
            peer.downloaded,
            peer.download_rate,
            p,
        ))
}

pub(super) fn peers(s: &SwarmSnapshot, p: Palette) -> El {
    col()
        .w_full()
        .child(list_heading("Connected peers", s.peers.len()))
        .child(
            item().child(
                label("Session totals · 5-second average rates", CAPTION, p.dim)
                    .w_full()
                    .wrap(),
            ),
        )
        .children(
            s.peers
                .iter()
                .map(|peer| connection(peer, s.total_pieces, p)),
        )
}
