//! BEP 3 choking for seeds and reciprocal downloads. The optimistic peer counts toward the upload cap.

use rand::{Rng, prelude::IndexedRandom};
use std::time::{Duration, Instant};

const ROTATION: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
pub struct PeerStats {
    peer_id: [u8; 20],
    interested: bool,
    contributed: u64,
    connected_at: Instant,
}

impl PeerStats {
    pub fn connected(peer_id: [u8; 20], connected_at: Instant) -> Self {
        Self {
            peer_id,
            interested: false,
            contributed: 0,
            connected_at,
        }
    }

    pub fn became_interested(self) -> Self {
        Self {
            interested: true,
            ..self
        }
    }

    pub(crate) fn interested(&self) -> bool {
        self.interested
    }

    pub fn lost_interest(self) -> Self {
        Self {
            interested: false,
            ..self
        }
    }

    pub fn contributed(self, bytes: u32) -> Self {
        Self {
            contributed: self.contributed + u64::from(bytes),
            ..self
        }
    }

    pub fn next_round(self) -> Self {
        Self {
            contributed: 0,
            ..self
        }
    }

    fn trial_weight(&self, now: Instant) -> u64 {
        if now.duration_since(self.connected_at) < ROTATION {
            3
        } else {
            1
        }
    }
}

/// Selection for one ten-second round. The optimistic slot can span rounds.
pub struct UploadSlots {
    limit: usize,
    optimistic: Option<([u8; 20], Instant)>,
    selected: Vec<[u8; 20]>,
}

impl UploadSlots {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            optimistic: None,
            selected: Vec::new(),
        }
    }

    pub fn serves(&self, peer_id: &[u8; 20]) -> bool {
        self.selected.contains(peer_id)
    }

    /// Fill a vacancy without disturbing the ten-second ranking or
    /// rotating the optimistic peer. Repeated INTERESTED is idempotent.
    pub(crate) fn offer_vacancy(&mut self, peer: PeerStats) -> bool {
        if !peer.interested || self.selected.len() >= self.limit || self.serves(&peer.peer_id) {
            return false;
        }
        self.selected.push(peer.peer_id);
        true
    }

    pub(crate) fn release(&mut self, peer_id: [u8; 20]) {
        self.selected.retain(|id| *id != peer_id);
        if self.optimistic.is_some_and(|(id, _)| id == peer_id) {
            self.optimistic = None;
        }
    }

    pub fn next_round(
        &self,
        peers: impl Iterator<Item = PeerStats>,
        now: Instant,
        rng: &mut impl Rng,
    ) -> Self {
        let mut ranked: Vec<_> = peers.filter(|p| p.interested).collect();
        ranked.sort_by_key(|peer| std::cmp::Reverse(peer.contributed));
        let mut next = Self::new(self.limit);
        if self.limit == 0 {
            return next;
        }
        if ranked.len() <= self.limit {
            next.selected.extend(ranked.iter().map(|peer| peer.peer_id));
            return next;
        }

        let (fastest, candidates) = ranked.split_at(self.limit - 1);
        next.selected
            .extend(fastest.iter().map(|peer| peer.peer_id));
        let retained = self.optimistic.filter(|(id, started)| {
            now.duration_since(*started) < ROTATION && candidates.iter().any(|p| p.peer_id == *id)
        });
        let trial = retained.unwrap_or_else(|| {
            // There are at least two candidates. Rotate away from the last
            // optimistic peer and give new connections three times the weight.
            let chosen = candidates
                .choose_weighted(rng, |peer| {
                    if self.optimistic.is_some_and(|(id, _)| peer.peer_id == id) {
                        0
                    } else {
                        peer.trial_weight(now)
                    }
                })
                .expect("at least one other interested peer");
            (chosen.peer_id, now)
        });
        next.optimistic = Some(trial);
        next.selected.push(trial.0);
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{SeedableRng, rngs::StdRng};

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0003_warm() {
        use serde_json::json;
        let mut slots = UploadSlots::new(4);
        let mut run = vec![json!({"state":{"selected":[]}})];
        enum Event {
            Interested(u8),
            Disconnect(u8),
        }
        use Event::*;
        for event in [
            Interested(2),
            Interested(2),
            Interested(4),
            Interested(3),
            Interested(0),
            Interested(1),
            Disconnect(2),
            Interested(1),
        ] {
            let (action, id, granted) = match event {
                Interested(id) => {
                    let peer = PeerStats::connected([id; 20], Instant::now());
                    assert!(!slots.offer_vacancy(peer));
                    (
                        "interested",
                        id,
                        slots.offer_vacancy(peer.became_interested()),
                    )
                }
                Disconnect(id) => {
                    slots.release([id; 20]);
                    ("disconnect", id, false)
                }
            };
            let selected: Vec<_> = (0..5).filter(|i| slots.serves(&[*i; 20])).collect();
            run.push(json!({"action":action,"args":[id],"state":{"selected":selected,"granted":granted}}));
        }
        crate::bep::conformance::trace_model("bep_0003_warm", 3, run);
    }

    #[test]
    fn the_optimistic_peer_never_exceeds_the_interested_peer_cap() {
        let mut rng = StdRng::seed_from_u64(0x3000);
        let now = Instant::now();
        for count in 0..20u8 {
            for limit in [0, 1, 4, 8] {
                let interested = (0..count).map(|id| {
                    PeerStats::connected([id; 20], now)
                        .became_interested()
                        .contributed(u32::from(count - id) * 16_384)
                });
                let idle = PeerStats::connected([255; 20], now)
                    .became_interested()
                    .contributed(1_000_000)
                    .lost_interest();
                let slots =
                    UploadSlots::new(limit).next_round(interested.chain([idle]), now, &mut rng);
                assert!(!slots.serves(&[255; 20]));
                assert_eq!(
                    (0..count).filter(|&id| slots.serves(&[id; 20])).count(),
                    limit.min(count as usize)
                );
                for id in 0..count.min(limit.saturating_sub(1) as u8) {
                    assert!(slots.serves(&[id; 20]));
                }
            }
        }
    }

    #[test]
    fn trials_rotate_at_thirty_seconds_and_replace_departed_peers_immediately() {
        let mut rng = StdRng::seed_from_u64(0x3001);
        let now = Instant::now();
        let peers = [0, 1, 2].map(|id| {
            PeerStats::connected([id; 20], now)
                .became_interested()
                .contributed(100 - u32::from(id))
        });
        let initial = UploadSlots::new(2).next_round(peers.into_iter(), now, &mut rng);
        let early = initial.next_round(peers.into_iter(), now + Duration::from_secs(20), &mut rng);
        let rotated = early.next_round(peers.into_iter(), now + ROTATION, &mut rng);
        assert_eq!(initial.serves(&[1; 20]), early.serves(&[1; 20]));
        assert_ne!(initial.serves(&[1; 20]), rotated.serves(&[1; 20]));
        let available = peers
            .into_iter()
            .filter(|p| p.peer_id == [0; 20] || !initial.serves(&p.peer_id));
        let replacement = initial.next_round(available, now + Duration::from_secs(10), &mut rng);
        assert!(replacement.serves(&[0; 20]));
        assert_eq!(replacement.serves(&[1; 20]), rotated.serves(&[1; 20]));
    }
}
