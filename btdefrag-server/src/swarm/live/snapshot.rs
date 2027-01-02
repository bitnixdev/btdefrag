use super::*;
use crate::bep::bep_0020::PeerId;
use btdefrag_web_types::{ConnectedPeer, SwarmSnapshot};
use std::collections::btree_map::Entry;

struct Sample {
    row: ConnectedPeer,
    inventory: Option<Inventory>,
}

impl Sample {
    fn new(peer: &Connection, now: Instant) -> Self {
        let (totals, rate) = peer.traffic.sample(now);
        Self {
            inventory: peer.inventory.clone(),
            row: ConnectedPeer {
                address: peer.address.map(|addr| addr.to_string()),
                client: peer.client.clone(),
                pieces: None,
                inbound: peer.direction == Direction::Inbound,
                utp: peer.utp,
                interested: peer.interested,
                uploaded: totals.up,
                downloaded: totals.down,
                upload_rate: rate.up,
                download_rate: rate.down,
            },
        }
    }

    fn include(&mut self, other: Self) {
        // Payload crossed both connections. A newer inventory supersedes
        // the previous one, including withdrawals.
        if other.inventory.as_ref().map(|i| i.at) > self.inventory.as_ref().map(|i| i.at) {
            self.inventory = other.inventory;
        }
        let row = &mut self.row;
        let next = other.row;
        if row.address.is_none() && next.address.is_some() {
            row.address = next.address;
            row.inbound = next.inbound;
            row.utp = next.utp;
        }
        if row.client.is_none() {
            row.client = next.client;
        }
        row.interested |= next.interested;
        row.uploaded = row.uploaded.saturating_add(next.uploaded);
        row.downloaded = row.downloaded.saturating_add(next.downloaded);
        row.upload_rate = row.upload_rate.saturating_add(next.upload_rate);
        row.download_rate = row.download_rate.saturating_add(next.download_rate);
    }
}

impl LivePeers {
    pub(in crate::swarm) fn snapshot(
        views: impl IntoIterator<Item = Self>,
    ) -> Option<SwarmSnapshot> {
        let now = Instant::now();
        let mut domain = None;
        let mut tracker: Option<Report> = None;
        let mut rows = BTreeMap::<[u8; 20], Sample>::new();
        for live in views {
            let view = live.0.lock().unwrap();
            let Some(total) = view.total else { continue };
            if *domain.get_or_insert(total) != total {
                continue;
            }
            if let Some(report) = view.tracker
                && report.expires > now
                && tracker.is_none_or(|prev| report.at > prev.at)
            {
                tracker = Some(report);
            }
            for (&id, peer) in &view.peers {
                let sample = Sample::new(peer, now);
                match rows.entry(id) {
                    Entry::Occupied(mut entry) => entry.get_mut().include(sample),
                    Entry::Vacant(entry) => {
                        entry.insert(sample);
                    }
                }
            }
        }
        // No actor or routing locks held during piece counting.
        let total = domain?;
        let mut peers = Vec::with_capacity(rows.len());
        let mut partial = Vec::new();
        let mut seeders = 0;
        for (id, Sample { mut row, inventory }) in rows {
            row.client = row.client.or_else(|| PeerId::from(id).client_hint());
            if let Some(inv) = inventory {
                let count = inv.bits.count_ones();
                row.pieces = Some(count);
                if total > 0 && count == total {
                    seeders += 1;
                } else if count > 0 {
                    partial.push(inv.bits);
                }
            }
            peers.push(row);
        }
        peers.sort_by(|a, b| a.address.cmp(&b.address).then(a.client.cmp(&b.client)));
        let observed = peers.is_empty() || peers.iter().any(|p| p.pieces.is_some());
        Some(SwarmSnapshot {
            total_pieces: total,
            seeders,
            availability: (observed && total > 0).then(|| copies(total, seeders, &partial)),
            tracker: tracker.map(|report| report.population),
            peers,
        })
    }
}

/// Whole distributed copies, then the fraction of pieces above that floor.
/// Count eight pieces at a time to avoid allocating a counter per piece.
fn copies(total: u32, seeders: u32, partial: &[Arc<Bitfield>]) -> f64 {
    if partial.is_empty() {
        return f64::from(seeders);
    }
    let mut minimum = u32::MAX;
    let mut rare = 0;
    for byte in 0..total.div_ceil(8) {
        let mut counts = [0u32; 8];
        for pieces in partial {
            let mut bits = pieces.as_bytes()[byte as usize];
            while bits != 0 {
                counts[7 - bits.trailing_zeros() as usize] += 1;
                bits &= bits - 1;
            }
        }
        for &count in counts.iter().take((total - byte * 8) as usize) {
            if count < minimum {
                minimum = count;
                rare = 0;
            }
            rare += u32::from(count == minimum);
        }
    }
    f64::from(seeders + minimum) + f64::from(total - rare) / f64::from(total)
}
