// Seed-only choking algorithm: unchoke top N peers by upload rate + 1 optimistic.

use rand::prelude::IndexedRandom;
use std::time::Instant;

#[derive(Debug, Clone)]
pub struct PeerStats {
    pub peer_id: [u8; 20],
    pub interested: bool,
    pub uploaded_since_last_round: u64,
    pub connected_at: Instant,
}

pub struct UploadSlots {
    regular_slots: usize,
    optimistic_peer: Option<[u8; 20]>,
    last_optimistic_rotation: Instant,
}

impl UploadSlots {
    pub fn new(regular_slots: usize) -> Self {
        Self {
            regular_slots,
            optimistic_peer: None,
            last_optimistic_rotation: Instant::now(),
        }
    }

    /// Select which peers to unchoke. Returns peer_ids of peers that should be unchoked.
    /// Called every 10 seconds.
    pub fn select_unchoked(&mut self, peers: &mut [PeerStats]) -> Vec<[u8; 20]> {
        let mut unchoked = Vec::new();

        // Only consider interested peers for regular slots
        let mut interested: Vec<&PeerStats> = peers.iter().filter(|p| p.interested).collect();

        // Sort by upload rate descending (seed-only: reward fastest downloaders from us)
        interested.sort_by(|a, b| {
            b.uploaded_since_last_round
                .cmp(&a.uploaded_since_last_round)
        });

        // Top N regular slots
        for peer in interested.iter().take(self.regular_slots) {
            unchoked.push(peer.peer_id);
        }

        // Optimistic unchoke: rotate every 30 seconds
        let should_rotate = self.last_optimistic_rotation.elapsed().as_secs() >= 30
            || self.optimistic_peer.is_none();

        if should_rotate {
            // Pick a random interested peer not already unchoked
            let candidates: Vec<&PeerStats> = interested
                .iter()
                .filter(|p| !unchoked.contains(&p.peer_id))
                .copied()
                .collect();

            if let Some(peer) = candidates.choose(&mut rand::rng()) {
                self.optimistic_peer = Some(peer.peer_id);
                self.last_optimistic_rotation = Instant::now();
            }
        }

        if let Some(optimistic) = self.optimistic_peer {
            // Only include if peer is still interested
            if peers
                .iter()
                .any(|p| p.peer_id == optimistic && p.interested)
                && !unchoked.contains(&optimistic)
            {
                unchoked.push(optimistic);
            }
        }

        // Reset upload counters for next round
        for peer in peers.iter_mut() {
            peer.uploaded_since_last_round = 0;
        }

        unchoked
    }
}
