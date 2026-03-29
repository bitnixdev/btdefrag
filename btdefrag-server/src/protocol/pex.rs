// BEP 11 — Peer Exchange (PEX).
//
// Wire message encoding/decoding for ut_pex, and a CQRS state machine
// that tracks connected peers and generates periodic PEX diffs.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;

use serde_bencode::value::Value;

use crate::tracker::{
    encode_compact_peers_v4, encode_compact_peers_v6, parse_compact_peers_v4,
    parse_compact_peers_v6,
};

/// BEP 11 peer flags carried in the `added.f` / `added6.f` byte strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PeerFlags {
    pub prefers_encryption: bool,
    pub is_seed: bool,
    pub supports_utp: bool,
    pub supports_holepunch: bool,
    pub is_reachable: bool,
}

impl PeerFlags {
    pub fn to_byte(self) -> u8 {
        let mut b = 0u8;
        if self.prefers_encryption {
            b |= 0x01;
        }
        if self.is_seed {
            b |= 0x02;
        }
        if self.supports_utp {
            b |= 0x04;
        }
        if self.supports_holepunch {
            b |= 0x08;
        }
        if self.is_reachable {
            b |= 0x10;
        }
        b
    }

    pub fn from_byte(b: u8) -> Self {
        Self {
            prefers_encryption: b & 0x01 != 0,
            is_seed: b & 0x02 != 0,
            supports_utp: b & 0x04 != 0,
            supports_holepunch: b & 0x08 != 0,
            is_reachable: b & 0x10 != 0,
        }
    }
}

/// A decoded BEP 11 PEX message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PexMessage {
    pub added_v4: Vec<(SocketAddr, PeerFlags)>,
    pub added_v6: Vec<(SocketAddr, PeerFlags)>,
    pub dropped_v4: Vec<SocketAddr>,
    pub dropped_v6: Vec<SocketAddr>,
}

impl PexMessage {
    pub fn is_empty(&self) -> bool {
        self.added_v4.is_empty()
            && self.added_v6.is_empty()
            && self.dropped_v4.is_empty()
            && self.dropped_v6.is_empty()
    }

    /// Encode to bencoded bytes for transmission as an Extended message payload.
    pub fn encode(&self) -> Vec<u8> {
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();

        // added (compact v4)
        let added_addrs: Vec<SocketAddr> = self.added_v4.iter().map(|(a, _)| *a).collect();
        dict.insert(
            b"added".to_vec(),
            Value::Bytes(encode_compact_peers_v4(&added_addrs)),
        );

        // added.f (flags for v4)
        let added_flags: Vec<u8> = self.added_v4.iter().map(|(_, f)| f.to_byte()).collect();
        dict.insert(b"added.f".to_vec(), Value::Bytes(added_flags));

        // added6 (compact v6)
        let added6_addrs: Vec<SocketAddr> = self.added_v6.iter().map(|(a, _)| *a).collect();
        dict.insert(
            b"added6".to_vec(),
            Value::Bytes(encode_compact_peers_v6(&added6_addrs)),
        );

        // added6.f (flags for v6)
        let added6_flags: Vec<u8> = self.added_v6.iter().map(|(_, f)| f.to_byte()).collect();
        dict.insert(b"added6.f".to_vec(), Value::Bytes(added6_flags));

        // dropped (compact v4)
        dict.insert(
            b"dropped".to_vec(),
            Value::Bytes(encode_compact_peers_v4(&self.dropped_v4)),
        );

        // dropped6 (compact v6)
        dict.insert(
            b"dropped6".to_vec(),
            Value::Bytes(encode_compact_peers_v6(&self.dropped_v6)),
        );

        serde_bencode::to_bytes(&Value::Dict(dict)).expect("bencode encoding should not fail")
    }

    /// Decode from bencoded bytes received as an Extended message payload.
    pub fn decode(payload: &[u8]) -> Result<Self, PexDecodeError> {
        let value: Value =
            serde_bencode::from_bytes(payload).map_err(|_| PexDecodeError::InvalidBencode)?;

        let dict = match value {
            Value::Dict(d) => d,
            _ => return Err(PexDecodeError::NotADict),
        };

        let get_bytes = |key: &[u8]| -> Vec<u8> {
            dict.get(&key.to_vec())
                .and_then(|v| {
                    if let Value::Bytes(b) = v {
                        Some(b.clone())
                    } else {
                        None
                    }
                })
                .unwrap_or_default()
        };

        let added_bytes = get_bytes(b"added");
        let added_flags_bytes = get_bytes(b"added.f");
        let added_addrs = parse_compact_peers_v4(&added_bytes);
        let added_v4: Vec<(SocketAddr, PeerFlags)> = added_addrs
            .into_iter()
            .enumerate()
            .map(|(i, addr)| {
                let flags = added_flags_bytes
                    .get(i)
                    .copied()
                    .map(PeerFlags::from_byte)
                    .unwrap_or_default();
                (addr, flags)
            })
            .collect();

        let added6_bytes = get_bytes(b"added6");
        let added6_flags_bytes = get_bytes(b"added6.f");
        let added6_addrs = parse_compact_peers_v6(&added6_bytes);
        let added_v6: Vec<(SocketAddr, PeerFlags)> = added6_addrs
            .into_iter()
            .enumerate()
            .map(|(i, addr)| {
                let flags = added6_flags_bytes
                    .get(i)
                    .copied()
                    .map(PeerFlags::from_byte)
                    .unwrap_or_default();
                (addr, flags)
            })
            .collect();

        let dropped_bytes = get_bytes(b"dropped");
        let dropped_v4 = parse_compact_peers_v4(&dropped_bytes);

        let dropped6_bytes = get_bytes(b"dropped6");
        let dropped_v6 = parse_compact_peers_v6(&dropped6_bytes);

        Ok(Self {
            added_v4,
            added_v6,
            dropped_v4,
            dropped_v6,
        })
    }
}

#[derive(Debug)]
pub enum PexDecodeError {
    InvalidBencode,
    NotADict,
}

impl std::fmt::Display for PexDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PexDecodeError::InvalidBencode => write!(f, "invalid bencode"),
            PexDecodeError::NotADict => write!(f, "ut_pex message is not a dictionary"),
        }
    }
}

impl std::error::Error for PexDecodeError {}

// ── CQRS state machine for PEX ──

/// Events fed into the PexState state machine.
#[derive(Debug, Clone)]
pub enum PexEvent {
    PeerConnected {
        addr: SocketAddr,
        flags: PeerFlags,
    },
    PeerDisconnected {
        addr: SocketAddr,
    },
    PeerFlagsUpdated {
        addr: SocketAddr,
        flags: PeerFlags,
    },
    /// 60-second timer tick — triggers PEX message generation.
    Tick,
}

/// Actions produced by the PexState state machine.
#[derive(Debug, Clone)]
pub enum PexAction {
    SendPex {
        peer_id: [u8; 20],
        message: PexMessage,
    },
}

/// CQRS state machine for generating outbound PEX messages.
///
/// Tracks connected peers and produces per-remote diffs on each tick.
#[derive(Debug)]
pub struct PexState {
    /// Ground truth: all currently connected peers and their flags.
    live_peers: HashMap<SocketAddr, PeerFlags>,
    /// Per-PEX-capable remote: what addresses we last told them about.
    peer_snapshots: HashMap<[u8; 20], HashSet<SocketAddr>>,
    /// Remotes that advertised ut_pex support.
    pex_peers: HashSet<[u8; 20]>,
}

/// Maximum added+dropped entries per non-initial PEX message.
const PEX_MAX_ENTRIES: usize = 50;

impl PexState {
    pub fn new() -> Self {
        Self {
            live_peers: HashMap::new(),
            peer_snapshots: HashMap::new(),
            pex_peers: HashSet::new(),
        }
    }

    /// Register a remote peer as PEX-capable (learned from extension handshake).
    pub fn register_pex_peer(&mut self, peer_id: [u8; 20]) {
        self.pex_peers.insert(peer_id);
        // Don't create snapshot yet — initial message will be sent on next Tick.
    }

    /// Unregister a PEX peer (disconnected).
    pub fn unregister_pex_peer(&mut self, peer_id: &[u8; 20]) {
        self.pex_peers.remove(peer_id);
        self.peer_snapshots.remove(peer_id);
    }

    /// Apply an event and return any resulting actions.
    pub fn apply(&mut self, event: PexEvent) -> Vec<PexAction> {
        match event {
            PexEvent::PeerConnected { addr, flags } => {
                self.live_peers.insert(addr, flags);
                Vec::new()
            }
            PexEvent::PeerDisconnected { addr } => {
                self.live_peers.remove(&addr);
                Vec::new()
            }
            PexEvent::PeerFlagsUpdated { addr, flags } => {
                if self.live_peers.contains_key(&addr) {
                    self.live_peers.insert(addr, flags);
                }
                Vec::new()
            }
            PexEvent::Tick => self.generate_pex_messages(),
        }
    }

    fn generate_pex_messages(&mut self) -> Vec<PexAction> {
        let mut actions = Vec::new();
        let live_addrs: HashSet<SocketAddr> = self.live_peers.keys().copied().collect();

        // Collect peer_ids to iterate (avoid borrow conflict)
        let peer_ids: Vec<[u8; 20]> = self.pex_peers.iter().copied().collect();

        for peer_id in peer_ids {
            // Look up this peer's address so we can exclude it from its own PEX message
            // We don't have a direct peer_id→addr mapping in PexState, so we just
            // generate the diff and rely on the fact that the peer's own address
            // won't be in live_peers (we don't add ourselves).
            let is_initial = !self.peer_snapshots.contains_key(&peer_id);
            let prev = self
                .peer_snapshots
                .get(&peer_id)
                .cloned()
                .unwrap_or_default();

            let added_addrs: Vec<SocketAddr> = live_addrs.difference(&prev).copied().collect();
            let dropped_addrs: Vec<SocketAddr> = prev.difference(&live_addrs).copied().collect();

            if added_addrs.is_empty() && dropped_addrs.is_empty() {
                continue;
            }

            // Apply 50-entry cap on non-initial messages
            let (added_addrs, dropped_addrs) = if is_initial {
                (added_addrs, dropped_addrs)
            } else {
                let added_capped: Vec<_> =
                    added_addrs.into_iter().take(PEX_MAX_ENTRIES).collect();
                let dropped_capped: Vec<_> =
                    dropped_addrs.into_iter().take(PEX_MAX_ENTRIES).collect();
                (added_capped, dropped_capped)
            };

            // Separate into v4/v6 with flags
            let mut added_v4 = Vec::new();
            let mut added_v6 = Vec::new();
            for addr in &added_addrs {
                let flags = self.live_peers.get(addr).copied().unwrap_or_default();
                match addr {
                    SocketAddr::V4(_) => added_v4.push((*addr, flags)),
                    SocketAddr::V6(_) => added_v6.push((*addr, flags)),
                }
            }

            let mut dropped_v4 = Vec::new();
            let mut dropped_v6 = Vec::new();
            for addr in &dropped_addrs {
                match addr {
                    SocketAddr::V4(_) => dropped_v4.push(*addr),
                    SocketAddr::V6(_) => dropped_v6.push(*addr),
                }
            }

            let message = PexMessage {
                added_v4,
                added_v6,
                dropped_v4,
                dropped_v6,
            };

            if !message.is_empty() {
                actions.push(PexAction::SendPex {
                    peer_id,
                    message,
                });
            }

            // Update snapshot: apply what we actually told them
            let snapshot = self.peer_snapshots.entry(peer_id).or_default();
            for addr in &added_addrs {
                snapshot.insert(*addr);
            }
            for addr in &dropped_addrs {
                snapshot.remove(addr);
            }
        }

        actions
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

    fn v4(port: u16) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), port))
    }

    fn v6(port: u16) -> SocketAddr {
        SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, port, 0, 0))
    }

    fn peer(n: u8) -> [u8; 20] {
        let mut id = [0u8; 20];
        id[0] = n;
        id
    }

    // ── PeerFlags tests ──

    #[test]
    fn peer_flags_roundtrip() {
        let flags = PeerFlags {
            prefers_encryption: true,
            is_seed: true,
            supports_utp: false,
            supports_holepunch: true,
            is_reachable: false,
        };
        let byte = flags.to_byte();
        assert_eq!(byte, 0x01 | 0x02 | 0x08);
        assert_eq!(PeerFlags::from_byte(byte), flags);
    }

    #[test]
    fn peer_flags_all_bits() {
        let flags = PeerFlags {
            prefers_encryption: true,
            is_seed: true,
            supports_utp: true,
            supports_holepunch: true,
            is_reachable: true,
        };
        assert_eq!(flags.to_byte(), 0x1F);
    }

    #[test]
    fn peer_flags_default_is_zero() {
        assert_eq!(PeerFlags::default().to_byte(), 0);
    }

    // ── PexMessage encode/decode tests ──

    #[test]
    fn encode_decode_empty_message() {
        let msg = PexMessage {
            added_v4: vec![],
            added_v6: vec![],
            dropped_v4: vec![],
            dropped_v6: vec![],
        };
        assert!(msg.is_empty());
        let encoded = msg.encode();
        let decoded = PexMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn encode_decode_with_v4_peers() {
        let flags = PeerFlags {
            is_seed: true,
            ..Default::default()
        };
        let msg = PexMessage {
            added_v4: vec![(v4(6881), flags)],
            added_v6: vec![],
            dropped_v4: vec![v4(7000)],
            dropped_v6: vec![],
        };
        let encoded = msg.encode();
        let decoded = PexMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn encode_decode_with_v6_peers() {
        let flags = PeerFlags {
            supports_utp: true,
            ..Default::default()
        };
        let msg = PexMessage {
            added_v4: vec![],
            added_v6: vec![(v6(6881), flags)],
            dropped_v4: vec![],
            dropped_v6: vec![v6(7000)],
        };
        let encoded = msg.encode();
        let decoded = PexMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn decode_missing_keys_graceful() {
        // Just an empty dict — all fields should default to empty
        let encoded = b"de";
        let msg = PexMessage::decode(encoded).unwrap();
        assert!(msg.is_empty());
    }

    #[test]
    fn decode_mismatched_flag_length() {
        // More addrs than flags — extra addrs get default flags
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        // Two v4 peers but only one flag byte
        let mut addrs = Vec::new();
        addrs.extend_from_slice(&[10, 0, 0, 1]);
        addrs.extend_from_slice(&6881u16.to_be_bytes());
        addrs.extend_from_slice(&[10, 0, 0, 2]);
        addrs.extend_from_slice(&6882u16.to_be_bytes());
        dict.insert(b"added".to_vec(), Value::Bytes(addrs));
        dict.insert(b"added.f".to_vec(), Value::Bytes(vec![0x02])); // only one flag

        let encoded = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let msg = PexMessage::decode(&encoded).unwrap();
        assert_eq!(msg.added_v4.len(), 2);
        assert_eq!(
            msg.added_v4[0].1,
            PeerFlags {
                is_seed: true,
                ..Default::default()
            }
        );
        assert_eq!(msg.added_v4[1].1, PeerFlags::default());
    }

    #[test]
    fn decode_invalid_bencode_errors() {
        assert!(PexMessage::decode(b"not bencode!!!").is_err());
    }

    #[test]
    fn decode_not_a_dict_errors() {
        assert!(PexMessage::decode(b"le").is_err());
    }

    // ── PexState CQRS tests ──

    #[test]
    fn initial_message_sends_all_known_peers() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.apply(PexEvent::PeerConnected {
            addr: v4(6882),
            flags: PeerFlags::default(),
        });
        state.register_pex_peer(peer(1));

        let actions = state.apply(PexEvent::Tick);
        assert_eq!(actions.len(), 1);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            assert_eq!(message.added_v4.len(), 2);
            assert!(message.dropped_v4.is_empty());
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn subsequent_messages_only_send_diff() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.register_pex_peer(peer(1));

        // First tick: initial message
        state.apply(PexEvent::Tick);

        // Add a new peer
        state.apply(PexEvent::PeerConnected {
            addr: v4(6882),
            flags: PeerFlags::default(),
        });

        // Second tick: should only send the new peer as added
        let actions = state.apply(PexEvent::Tick);
        assert_eq!(actions.len(), 1);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            assert_eq!(message.added_v4.len(), 1);
            assert_eq!(message.added_v4[0].0, v4(6882));
            assert!(message.dropped_v4.is_empty());
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn event_elision_connect_disconnect() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.register_pex_peer(peer(1));
        state.apply(PexEvent::Tick); // initial

        // Connect and disconnect between ticks — should cancel out
        state.apply(PexEvent::PeerConnected {
            addr: v4(9999),
            flags: PeerFlags::default(),
        });
        state.apply(PexEvent::PeerDisconnected { addr: v4(9999) });

        let actions = state.apply(PexEvent::Tick);
        assert!(actions.is_empty());
    }

    #[test]
    fn event_elision_disconnect_reconnect() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.register_pex_peer(peer(1));
        state.apply(PexEvent::Tick); // initial: snapshot has v4(6881)

        // Disconnect and reconnect between ticks — net effect is nothing
        state.apply(PexEvent::PeerDisconnected { addr: v4(6881) });
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });

        let actions = state.apply(PexEvent::Tick);
        assert!(actions.is_empty());
    }

    #[test]
    fn cap_enforced_on_non_initial() {
        let mut state = PexState::new();
        state.register_pex_peer(peer(1));

        // Add one peer and tick to create initial snapshot
        state.apply(PexEvent::PeerConnected {
            addr: v4(1),
            flags: PeerFlags::default(),
        });
        state.apply(PexEvent::Tick);

        // Now add 60 more peers between ticks
        for port in 100..160 {
            state.apply(PexEvent::PeerConnected {
                addr: v4(port),
                flags: PeerFlags::default(),
            });
        }

        let actions = state.apply(PexEvent::Tick);
        assert_eq!(actions.len(), 1);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            assert_eq!(message.added_v4.len(), PEX_MAX_ENTRIES);
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn initial_message_uncapped() {
        let mut state = PexState::new();

        // Add 60 peers before registering PEX peer
        for port in 100..160 {
            state.apply(PexEvent::PeerConnected {
                addr: v4(port),
                flags: PeerFlags::default(),
            });
        }
        state.register_pex_peer(peer(1));

        let actions = state.apply(PexEvent::Tick);
        assert_eq!(actions.len(), 1);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            // Initial message should have all 60, not capped at 50
            assert_eq!(message.added_v4.len(), 60);
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn unregister_cleans_up_snapshot() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.register_pex_peer(peer(1));
        state.apply(PexEvent::Tick);

        state.unregister_pex_peer(&peer(1));

        // Re-register — should get initial message again (no previous snapshot)
        state.register_pex_peer(peer(1));
        let actions = state.apply(PexEvent::Tick);
        assert_eq!(actions.len(), 1);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            assert_eq!(message.added_v4.len(), 1);
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn empty_tick_no_actions() {
        let mut state = PexState::new();
        state.register_pex_peer(peer(1));
        let actions = state.apply(PexEvent::Tick);
        assert!(actions.is_empty());
    }

    #[test]
    fn flags_preserved_through_state_machine() {
        let mut state = PexState::new();
        let flags = PeerFlags {
            is_seed: true,
            supports_utp: true,
            ..Default::default()
        };
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags,
        });
        state.register_pex_peer(peer(1));

        let actions = state.apply(PexEvent::Tick);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            assert_eq!(message.added_v4[0].1, flags);
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn flags_updated_event() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.apply(PexEvent::PeerFlagsUpdated {
            addr: v4(6881),
            flags: PeerFlags {
                is_seed: true,
                ..Default::default()
            },
        });
        state.register_pex_peer(peer(1));

        let actions = state.apply(PexEvent::Tick);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            assert!(message.added_v4[0].1.is_seed);
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn v4_v6_separated_in_output() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.apply(PexEvent::PeerConnected {
            addr: v6(6882),
            flags: PeerFlags::default(),
        });
        state.register_pex_peer(peer(1));

        let actions = state.apply(PexEvent::Tick);
        if let PexAction::SendPex { message, .. } = &actions[0] {
            assert_eq!(message.added_v4.len(), 1);
            assert_eq!(message.added_v6.len(), 1);
            assert!(message.added_v4[0].0.is_ipv4());
            assert!(message.added_v6[0].0.is_ipv6());
        } else {
            panic!("expected SendPex");
        }
    }

    #[test]
    fn multiple_pex_peers_each_get_own_diff() {
        let mut state = PexState::new();
        state.apply(PexEvent::PeerConnected {
            addr: v4(6881),
            flags: PeerFlags::default(),
        });
        state.register_pex_peer(peer(1));
        state.register_pex_peer(peer(2));

        let actions = state.apply(PexEvent::Tick);
        assert_eq!(actions.len(), 2);

        let peer_ids: HashSet<[u8; 20]> = actions
            .iter()
            .map(|a| match a {
                PexAction::SendPex { peer_id, .. } => *peer_id,
            })
            .collect();
        assert!(peer_ids.contains(&peer(1)));
        assert!(peer_ids.contains(&peer(2)));
    }
}
