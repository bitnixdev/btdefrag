//! Request only advertised bytes. Bind every reply to the requesting
//! connection and give another peer a chance after rejection or timeout.
use super::{MetadataIdentity, MetadataSize};
use std::collections::BTreeMap;

type Peer = [u8; 20];

#[derive(Debug, Clone)]
pub enum MetadataEvent {
    PeerHasMetadata {
        peer_id: Peer,
        metadata_size: u64,
    },
    PieceReceived {
        peer_id: Peer,
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    PieceRejected {
        peer_id: Peer,
        piece: u32,
    },
    RequestTimedOut {
        peer_id: Peer,
        piece: u32,
    },
    /// BEP 10 ID zero retires this peer’s outstanding requests.
    PeerDisabled {
        peer_id: Peer,
    },
    PeerDisconnected {
        peer_id: Peer,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataAction {
    SendRequest { peer_id: Peer, piece: u32 },
    MetadataComplete { metadata: Vec<u8> },
    VerificationFailed,
}

#[derive(Debug)]
pub struct MetadataDownload {
    identity: MetadataIdentity,
    offers: BTreeMap<Peer, MetadataSize>,
    exchange: Exchange,
}

#[derive(Debug)]
enum Exchange {
    Waiting,
    Active(Assembly),
    Complete,
}

#[derive(Debug)]
struct Assembly {
    size: MetadataSize,
    pending: BTreeMap<u32, Peer>,
    blocks: BTreeMap<u32, (Peer, Vec<u8>)>,
}

impl MetadataDownload {
    pub fn new(identity: MetadataIdentity) -> Self {
        Self {
            identity,
            offers: BTreeMap::new(),
            exchange: Exchange::Waiting,
        }
    }

    /// Only replies to this peer's outstanding requests can make progress.
    pub(crate) fn awaiting(&self, peer: Peer, piece: u32) -> bool {
        matches!(&self.exchange, Exchange::Active(assembly) if assembly.requested(peer, piece))
    }

    /// Every transition consumes its old state. I/O belongs to the caller.
    pub fn transition(mut self, event: MetadataEvent) -> (Self, Vec<MetadataAction>) {
        let mut actions = Vec::new();
        if matches!(self.exchange, Exchange::Complete) {
            return (self, actions);
        }
        match event {
            MetadataEvent::PeerHasMetadata {
                peer_id,
                metadata_size,
            } => {
                if let Ok(size) = MetadataSize::try_from(metadata_size) {
                    self.offers.insert(peer_id, size);
                } else {
                    self.offers.remove(&peer_id);
                }
            }
            MetadataEvent::PeerDisabled { peer_id }
            | MetadataEvent::PeerDisconnected { peer_id } => {
                self.offers.remove(&peer_id);
            }
            MetadataEvent::RequestTimedOut { peer_id, piece }
            | MetadataEvent::PieceRejected { peer_id, piece } => {
                if self.awaiting(peer_id, piece) {
                    self.offers.remove(&peer_id);
                }
            }
            MetadataEvent::PieceReceived {
                peer_id,
                piece,
                total_size,
                data,
            } => {
                let Exchange::Active(assembly) = &mut self.exchange else {
                    return (self, actions);
                };
                if !assembly.requested(peer_id, piece) {
                    return (self, actions);
                }
                if !assembly.accepts(piece, total_size, &data) {
                    self.offers.remove(&peer_id);
                } else {
                    assembly.pending.remove(&piece);
                    assembly.blocks.insert(piece, (peer_id, data));
                }
            }
        }
        if let Exchange::Active(assembly) = &self.exchange
            && let Some(metadata) = assembly.assembled()
        {
            if self.identity.verify(&metadata) {
                self.exchange = Exchange::Complete;
                return (self, vec![MetadataAction::MetadataComplete { metadata }]);
            }
            // No individual piece is authenticated. Discard the whole
            // attempt before switching to an independent source.
            for (contributor, _) in assembly.blocks.values() {
                self.offers.remove(contributor);
            }
            self.exchange = Exchange::Waiting;
            actions.push(MetadataAction::VerificationFailed);
        }
        self = self.schedule(&mut actions);
        (self, actions)
    }

    fn schedule(mut self, actions: &mut Vec<MetadataAction>) -> Self {
        // A bad first size cannot pin the session. Retain differently-sized
        // offers as alternatives, never combine blocks across advertised sizes.
        let Some(&fallback) = self.offers.values().next() else {
            self.exchange = Exchange::Waiting;
            return self;
        };
        let assembly = match self.exchange {
            Exchange::Active(current) if self.offers.values().any(|&s| s == current.size) => {
                current
            }
            _ => Assembly {
                size: fallback,
                pending: BTreeMap::new(),
                blocks: BTreeMap::new(),
            },
        };
        self.exchange = Exchange::Active(assembly.schedule(&self.offers, actions));
        self
    }
}

impl Assembly {
    fn requested(&self, peer: Peer, piece: u32) -> bool {
        self.pending.get(&piece) == Some(&peer)
    }

    fn accepts(&self, piece: u32, total_size: u64, data: &[u8]) -> bool {
        self.size.0 as u64 == total_size
            && self
                .size
                .range(piece)
                .is_some_and(|range| range.len() == data.len())
    }

    fn assembled(&self) -> Option<Vec<u8>> {
        if self.blocks.len() != self.size.pieces() as usize {
            return None;
        }
        let mut metadata = Vec::with_capacity(self.size.0);
        for (_, bytes) in self.blocks.values() {
            metadata.extend_from_slice(bytes);
        }
        Some(metadata)
    }

    fn schedule(
        mut self,
        offers: &BTreeMap<Peer, MetadataSize>,
        actions: &mut Vec<MetadataAction>,
    ) -> Self {
        self.pending
            .retain(|_, peer| offers.get(peer) == Some(&self.size));
        // Limit both per-peer pressure and the number of pending requests.
        for piece in 0..self.size.pieces() {
            if self.pending.len() == 16 {
                break;
            }
            if self.pending.contains_key(&piece) || self.blocks.contains_key(&piece) {
                continue;
            }
            let next = offers
                .iter()
                .filter(|&(_, &size)| size == self.size)
                .map(|(&peer, _)| (self.pending.values().filter(|&&p| p == peer).count(), peer))
                .min();
            let Some((0..=3, peer_id)) = next else {
                break;
            };
            self.pending.insert(piece, peer_id);
            actions.push(MetadataAction::SendRequest { peer_id, piece });
        }
        self
    }
}
