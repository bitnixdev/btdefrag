//! Volatile observations follow an active swarm route. Raw peer IDs are
//! used only as local deduplication keys, never persisted or sent to the UI.
mod snapshot;
#[cfg(test)]
mod tests;
mod traffic;
use crate::{
    bep::{bep_0003::bitfield::Bitfield, bep_0011::Direction},
    protocol::peer::PeerEvent,
    tracker::{AnnounceResponse, DEFAULT_INTERVAL},
};
use btdefrag_web_types::TrackerPopulation;
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;
use traffic::Traffic;

#[derive(Clone, Default)]
pub(super) struct LivePeers(Arc<Mutex<View>>);

#[derive(Default)]
struct View {
    total: Option<u32>,
    tracker: Option<Report>,
    peers: BTreeMap<[u8; 20], Connection>,
}

#[derive(Clone, Copy)]
struct Report {
    at: Instant,
    expires: Instant,
    population: TrackerPopulation,
}

struct Connection {
    address: Option<SocketAddr>,
    client: Option<String>,
    direction: Direction,
    utp: bool,
    interested: bool,
    inventory: Option<Inventory>,
    traffic: Traffic,
}

#[derive(Clone)]
struct Inventory {
    at: Instant,
    bits: Arc<Bitfield>,
    pieces: u32,
}

impl Inventory {
    fn new(bits: Bitfield) -> Self {
        Self {
            at: Instant::now(),
            pieces: bits.count_ones(),
            bits: Arc::new(bits),
        }
    }

    fn edit(&mut self) -> &mut Bitfield {
        self.at = Instant::now();
        Arc::make_mut(&mut self.bits)
    }
}

impl LivePeers {
    pub(super) fn start(&self, total: u32) {
        *self.0.lock().unwrap() = View {
            total: Some(total),
            ..View::default()
        };
    }

    pub(super) fn clear(&self) {
        let mut view = self.0.lock().unwrap();
        view.peers.clear();
        view.tracker = None;
    }

    pub(super) fn announced(&self, response: &AnnounceResponse) {
        if let Some(counts) = response.population {
            let now = Instant::now();
            let interval = response
                .interval
                .map_or(DEFAULT_INTERVAL, std::num::NonZeroU32::get);
            self.0.lock().unwrap().tracker = Some(Report {
                at: now,
                expires: now + Duration::from_secs(u64::from(interval)),
                population: TrackerPopulation {
                    seeders: counts.seeders,
                    leechers: counts.leechers,
                },
            });
        }
    }

    pub(super) fn connected(
        &self,
        id: [u8; 20],
        address: Option<SocketAddr>,
        direction: Direction,
        utp: bool,
    ) {
        self.0.lock().unwrap().peers.insert(
            id,
            Connection {
                address,
                client: None,
                direction,
                utp,
                interested: false,
                inventory: None,
                traffic: Traffic::new(),
            },
        );
    }

    fn update(&self, id: &[u8; 20], change: impl FnOnce(&mut Connection, u32)) {
        let mut view = self.0.lock().unwrap();
        let Some(total) = view.total else { return };
        if let Some(peer) = view.peers.get_mut(id) {
            change(peer, total);
        }
    }

    /// Only a connected peer's own complete report (or its final new
    /// HAVE) is evidence of a seed. A tracker or a union is insufficient.
    pub(super) fn observe(&self, event: &PeerEvent) -> bool {
        use PeerEvent::*;
        let mut reported_seed = false;
        match event {
            Disconnected { peer_id } => {
                self.0.lock().unwrap().peers.remove(peer_id);
            }
            BlockUploaded { peer_id, bytes, .. } => {
                self.update(peer_id, |p, _| p.traffic.record(u64::from(*bytes), 0))
            }
            BlockDownloaded { peer_id, data, .. } => {
                self.update(peer_id, |p, _| p.traffic.record(0, data.len() as u64))
            }
            Interested { peer_id } | NotInterested { peer_id } => {
                self.update(peer_id, |p, _| {
                    p.interested = matches!(event, Interested { .. })
                });
            }
            ExtensionHandshake {
                peer_id,
                negotiated,
            } => self.update(peer_id, |p, _| {
                p.client = negotiated.client_version().and_then(client_label);
            }),
            PeerHaveAll { peer_id } => self.update(peer_id, |p, total| {
                reported_seed = total > 0;
                p.inventory = Some(Inventory::new(Bitfield::complete(total)));
            }),
            PeerHaveNone { peer_id } => self.update(peer_id, |p, total| {
                p.inventory = Some(Inventory::new(Bitfield::empty(total)))
            }),
            PeerBitfield { peer_id, bitfield } => self.update(peer_id, |p, total| {
                if bitfield.len() == total.div_ceil(8) as usize {
                    let inventory = Inventory::new(Bitfield::from_wire(total, bitfield.clone()));
                    reported_seed = total > 0 && inventory.pieces == total;
                    p.inventory = Some(inventory);
                }
            }),
            PeerHave {
                peer_id,
                piece_index,
            } => self.update(peer_id, |p, total| {
                if *piece_index < total {
                    let inventory = p
                        .inventory
                        .get_or_insert_with(|| Inventory::new(Bitfield::empty(total)));
                    if inventory.edit().mark(*piece_index) {
                        inventory.pieces += 1;
                        reported_seed = inventory.pieces == total;
                    }
                }
            }),
            PeerDontHave {
                peer_id,
                withdrawal,
            } => self.update(peer_id, |p, total| {
                if u32::from(*withdrawal) < total
                    && let Some(inv) = &mut p.inventory
                    && withdrawal.withdraw(inv.edit())
                {
                    inv.pieces -= 1;
                }
            }),
            _ => {}
        }
        reported_seed
    }
}

fn client_label(raw: &str) -> Option<String> {
    let text: String = raw
        .trim()
        .chars()
        .take(80)
        .filter(|c| {
            !c.is_control()
                && !matches!(c, '\u{061c}' | '\u{200e}'..='\u{200f}' |
            '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
        .collect();
    (!text.trim().is_empty()).then_some(text)
}
