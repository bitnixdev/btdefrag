//! BEP 4. Preserve all received bits, negotiate only the assigned capabilities.
//! Reserved[7] & 0x08 is NAT traversal. uTP uses its own UDP header.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Capabilities([u8; 8]);

impl From<[u8; 8]> for Capabilities {
    fn from(wire: [u8; 8]) -> Self {
        Self(wire)
    }
}

impl From<Capabilities> for [u8; 8] {
    fn from(reserved: Capabilities) -> Self {
        reserved.0
    }
}

impl Capabilities {
    pub const BASE: Self = Self([0, 0, 0, 0, 0, 0x10, 0, 0x04]);

    pub fn with_dht(self) -> Self {
        self.with_last(0x01)
    }

    pub fn with_upgrade(self) -> Self {
        self.with_last(0x10)
    }

    fn with_last(mut self, bit: u8) -> Self {
        self.0[7] |= bit;
        self
    }

    pub fn negotiate(self, remote: Self) -> Self {
        let supported = Self::BASE.with_dht().with_upgrade();
        Self(std::array::from_fn(|i| {
            self.0[i] & remote.0[i] & supported.0[i]
        }))
    }

    pub fn extensions(self) -> bool {
        self.0[5] & 0x10 != 0
    }

    pub fn dht(self) -> bool {
        self.0[7] & 1 != 0
    }

    pub fn fast(self) -> bool {
        self.0[7] & 4 != 0
    }

    pub fn upgrade(self) -> bool {
        self.0[7] & 0x10 != 0
    }
}

/// The selected wire hash fixes the protocol version independently of
/// the optional capabilities in the reserved bytes.
#[derive(Clone, Copy, Debug)]
pub struct PeerProtocol {
    common: Capabilities,
    v2: bool,
    dht_source: Option<std::net::IpAddr>,
}

impl PeerProtocol {
    pub fn negotiated(common: Capabilities, v2: bool) -> Self {
        Self {
            common,
            v2,
            dht_source: None,
        }
    }

    /// The connection may outlive the interface-scoped handshake.
    pub(crate) fn on_interface(self, dht_source: Option<std::net::IpAddr>) -> Self {
        Self { dht_source, ..self }
    }

    pub(crate) fn dht_via(self, remote: std::net::IpAddr) -> Option<std::net::IpAddr> {
        self.dht_source
            .filter(|local| self.dht() && local.is_ipv6() == remote.to_canonical().is_ipv6())
    }
    pub fn uses_v2(self) -> bool {
        self.v2
    }
    pub fn tracks_replies(self) -> bool {
        self.v2 || self.common.fast()
    }
    pub fn fast(self) -> bool {
        self.common.fast()
    }
    pub fn extensions(self) -> bool {
        self.common.extensions()
    }
    pub fn dht(self) -> bool {
        self.common.dht()
    }
}

impl From<Capabilities> for PeerProtocol {
    fn from(common: Capabilities) -> Self {
        Self::negotiated(common, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0003::messages::{
        PeerMessage,
        wire_test::{decode, encode},
    };
    use serde_json::json;

    #[test]
    fn unsupported_bits_survive_reading_but_never_enter_negotiation() {
        // Exhaust both bytes even when every unrelated reserved bit is set.
        for byte5 in 0..=u8::MAX {
            for byte7 in 0..=u8::MAX {
                let mut bytes = [0xff; 8];
                bytes[5] = byte5;
                bytes[7] = byte7;
                let peer = Capabilities::from(bytes);
                assert_eq!(<[u8; 8]>::from(peer), bytes);
                let common = peer.negotiate(Capabilities::from([0xff; 8]));
                assert_eq!(
                    <[u8; 8]>::from(common),
                    [0, 0, 0, 0, 0, byte5 & 0x10, 0, byte7 & 0x15]
                );
                assert_eq!(common.extensions(), byte5 & 0x10 != 0);
                assert_eq!(common.dht(), byte7 & 1 != 0);
                assert_eq!(common.fast(), byte7 & 4 != 0);
                assert_eq!(common.upgrade(), byte7 & 16 != 0);
            }
        }
    }

    fn messages() -> [(&'static str, PeerMessage); 19] {
        use PeerMessage::*;
        let request = crate::bep::bep_0052::hashes::HashRequest::new([0x6d; 32], 0, 2, 2, 0);
        [
            ("Choke", Choke),
            ("Unchoke", Unchoke),
            ("Interested", Interested),
            ("NotInterested", NotInterested),
            ("Have", Have { piece_index: 27 }),
            (
                "Bitfield",
                Bitfield {
                    bitfield: vec![0x81, 0x40],
                },
            ),
            (
                "Request",
                Request {
                    index: 27,
                    begin: 16384,
                    length: 16384,
                },
            ),
            (
                "Piece",
                Piece {
                    index: 27,
                    begin: 16384,
                    data: vec![0x9c; 16384],
                },
            ),
            (
                "Cancel",
                Cancel {
                    index: 27,
                    begin: 16384,
                    length: 16384,
                },
            ),
            ("Port", Port { port: 6881 }),
            ("Suggest", SuggestPiece { piece_index: 27 }),
            ("HaveAll", HaveAll),
            ("HaveNone", HaveNone),
            (
                "Reject",
                RejectRequest {
                    index: 27,
                    begin: 16384,
                    length: 16384,
                },
            ),
            ("AllowedFast", AllowedFast { piece_index: 27 }),
            (
                "Extended",
                Extended {
                    ext_id: 0,
                    payload: b"d1:mdee".to_vec(),
                },
            ),
            ("HashRequest", HashRequest(request)),
            (
                "Hashes",
                Hashes {
                    request,
                    hashes: vec![0x38; 64],
                },
            ),
            ("HashReject", HashReject(request)),
        ]
    }

    #[test]
    fn assigned_opcodes_on_the_wire() {
        let ids = (0..=9).chain(13..=17).chain(20..=23);
        for ((name, message), id) in messages().into_iter().zip(ids) {
            let mut frame = encode(message.clone());
            assert_eq!(frame[4], id, "{name}");
            assert_eq!(decode(&mut frame), Some(message), "{name}");
            assert!(frame.is_empty(), "{name}");
        }
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0004() {
        let initial = <[u8; 8]>::from(Capabilities::default());
        let mut observations =
            vec![json!({"state":{"byte5":initial[5], "byte7":initial[7], "id":null}})];
        for (dht, hybrid, local) in [
            (false, false, Capabilities::BASE),
            (true, false, Capabilities::BASE.with_dht()),
            (false, true, Capabilities::BASE.with_upgrade()),
            (true, true, Capabilities::BASE.with_dht().with_upgrade()),
        ] {
            for ltep in [false, true] {
                for flags in 0..32u8 {
                    // The other byte 5 allocation (0x03) must never enable LTEP.
                    let remote = Capabilities::from([
                        0xff,
                        0xff,
                        8,
                        0,
                        0,
                        if ltep { 0x13 } else { 3 },
                        0,
                        flags,
                    ]);
                    let agreed = <[u8; 8]>::from(local.negotiate(remote));
                    observations.push(json!({
                        "action": "negotiate",
                        "args": [dht, hybrid, ltep, flags],
                        "state": {"byte5": agreed[5], "byte7": agreed[7]}
                    }));
                }
            }
        }
        for (name, message) in messages() {
            let frame = encode(message);
            observations.push(json!({"action":"encode","args":[name],"state":{"id":frame[4]}}));
        }
        crate::bep::conformance::trace(4, observations);
    }
}
