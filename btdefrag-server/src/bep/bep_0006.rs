//! BEP 6 FAST messages and allowed piece sets.

use crate::bep::bep_0003::messages::PeerMessage;
use bytes::{Buf, BufMut, BytesMut};
use sha1::{Digest, Sha1};
use std::io;
use std::net::Ipv4Addr;

/// Deterministic set of piece indices a peer may request while choked.
pub struct AllowedFastSet {
    pieces: Vec<u32>,
}

impl AllowedFastSet {
    /// Generate the allowed fast set per BEP 6 algorithm.
    ///
    /// - `k`: desired number of pieces in the set
    /// - `num_pieces`: total pieces in the torrent
    /// - `infohash`: 20-byte torrent info hash
    /// - `peer_ip`: peer's IPv4 address
    pub fn generate(k: usize, num_pieces: u32, infohash: &[u8; 20], peer_ip: Ipv4Addr) -> Self {
        if num_pieces == 0 {
            return Self { pieces: Vec::new() };
        }

        let effective_k = k.min(num_pieces as usize);
        let mut pieces = Vec::with_capacity(effective_k);

        // Step 1: x = (ip & 0xFFFFFF00) as 4 big-endian bytes ++ infohash (24 bytes)
        let ip_u32 = u32::from(peer_ip);
        let masked = ip_u32 & 0xFFFFFF00;
        let mut x = Vec::with_capacity(24);
        x.extend_from_slice(&masked.to_be_bytes());
        x.extend_from_slice(infohash);

        // Loop until we have enough unique indices
        while pieces.len() < effective_k {
            // Step 3: x = SHA1(x)
            let mut hasher = Sha1::new();
            hasher.update(&x);
            let hash = hasher.finalize();
            x = hash.to_vec();

            // Steps 4-9: extract up to 5 indices per hash
            for i in 0..5 {
                if pieces.len() >= effective_k {
                    break;
                }
                let j = i * 4;
                let y = u32::from_be_bytes([x[j], x[j + 1], x[j + 2], x[j + 3]]);
                let index = y % num_pieces;
                if !pieces.contains(&index) {
                    pieces.push(index);
                }
            }
        }

        Self { pieces }
    }

    #[cfg(test)]
    pub fn from_pieces(pieces: Vec<u32>) -> Self {
        Self { pieces }
    }

    pub fn pieces(&self) -> &[u32] {
        &self.pieces
    }

    pub fn contains(&self, piece: u32) -> bool {
        self.pieces.contains(&piece)
    }

    pub fn len(&self) -> usize {
        self.pieces.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }
}

pub(in crate::bep) const MSG_SUGGEST_PIECE: u8 = 0x0D;
pub(in crate::bep) const MSG_HAVE_ALL: u8 = 0x0E;
pub(in crate::bep) const MSG_HAVE_NONE: u8 = 0x0F;
pub(in crate::bep) const MSG_REJECT_REQUEST: u8 = 0x10;
pub(in crate::bep) const MSG_ALLOWED_FAST: u8 = 0x11;

impl PeerMessage {
    /// Select the initial message once FAST has been negotiated.
    pub fn initial_availability(bitfield: &[u8]) -> Self {
        if bitfield.iter().all(|&b| b == 0) {
            Self::HaveNone
        } else if bitfield.iter().all(|&b| b == 0xff) {
            Self::HaveAll
        } else {
            Self::Bitfield {
                bitfield: bitfield.to_vec(),
            }
        }
    }

    pub(in crate::bep) fn decode_fast(
        msg_id: u8,
        src: &mut BytesMut,
        payload_len: usize,
    ) -> io::Result<PeerMessage> {
        Ok(match msg_id {
            MSG_SUGGEST_PIECE => {
                if payload_len < 4 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "suggest piece too short",
                    ));
                }
                let piece_index = src.get_u32();
                PeerMessage::SuggestPiece { piece_index }
            }
            MSG_HAVE_ALL => PeerMessage::HaveAll,
            MSG_HAVE_NONE => PeerMessage::HaveNone,
            MSG_REJECT_REQUEST => {
                if payload_len < 12 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reject request too short",
                    ));
                }
                let index = src.get_u32();
                let begin = src.get_u32();
                let length = src.get_u32();
                PeerMessage::RejectRequest {
                    index,
                    begin,
                    length,
                }
            }
            MSG_ALLOWED_FAST => {
                if payload_len < 4 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "allowed fast too short",
                    ));
                }
                let piece_index = src.get_u32();
                PeerMessage::AllowedFast { piece_index }
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unknown FAST message",
                ));
            }
        })
    }

    pub(in crate::bep) fn encode_fast(self, dst: &mut BytesMut) -> io::Result<()> {
        match self {
            PeerMessage::SuggestPiece { piece_index } => {
                dst.put_u32(5);
                dst.put_u8(MSG_SUGGEST_PIECE);
                dst.put_u32(piece_index);
            }
            PeerMessage::HaveAll => {
                dst.put_u32(1);
                dst.put_u8(MSG_HAVE_ALL);
            }
            PeerMessage::HaveNone => {
                dst.put_u32(1);
                dst.put_u8(MSG_HAVE_NONE);
            }
            PeerMessage::RejectRequest {
                index,
                begin,
                length,
            } => {
                dst.put_u32(13);
                dst.put_u8(MSG_REJECT_REQUEST);
                dst.put_u32(index);
                dst.put_u32(begin);
                dst.put_u32(length);
            }
            PeerMessage::AllowedFast { piece_index } => {
                dst.put_u32(5);
                dst.put_u8(MSG_ALLOWED_FAST);
                dst.put_u32(piece_index);
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected FAST message",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0003::messages::{
        PeerCodec,
        wire_test::{decode, encode},
    };
    use tokio_util::codec::Decoder;

    #[test]
    fn partial_final_byte_preserves_the_bitfield() {
        let bits = [0xff, 0xe0];
        assert_eq!(
            PeerMessage::initial_availability(&bits),
            PeerMessage::Bitfield {
                bitfield: bits.to_vec()
            }
        );
        assert_eq!(
            PeerMessage::initial_availability(&[]),
            PeerMessage::HaveNone
        );
    }

    #[test]
    fn have_all_roundtrip() {
        let mut buf = encode(PeerMessage::HaveAll);
        assert_eq!(&buf[..], &[0, 0, 0, 1, 0x0E]);
        assert_eq!(decode(&mut buf), Some(PeerMessage::HaveAll));
    }

    #[test]
    fn have_none_roundtrip() {
        let mut buf = encode(PeerMessage::HaveNone);
        assert_eq!(&buf[..], &[0, 0, 0, 1, 0x0F]);
        assert_eq!(decode(&mut buf), Some(PeerMessage::HaveNone));
    }

    #[test]
    fn suggest_piece_roundtrip() {
        let msg = PeerMessage::SuggestPiece { piece_index: 42 };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &[0, 0, 0, 5]);
        assert_eq!(buf[4], 0x0D);
        assert_eq!(&buf[5..9], &42u32.to_be_bytes());
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn reject_request_roundtrip() {
        let msg = PeerMessage::RejectRequest {
            index: 1,
            begin: 0,
            length: 16384,
        };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &13u32.to_be_bytes());
        assert_eq!(buf[4], 0x10);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn allowed_fast_roundtrip() {
        let msg = PeerMessage::AllowedFast { piece_index: 99 };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &[0, 0, 0, 5]);
        assert_eq!(buf[4], 0x11);
        assert_eq!(&buf[5..9], &99u32.to_be_bytes());
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn suggest_piece_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(4); // length=4: 1 byte id + 3 bytes (need 4)
        buf.put_u8(MSG_SUGGEST_PIECE);
        buf.extend_from_slice(&[0, 0, 0]);
        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn reject_request_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(9); // length=9: 1 byte id + 8 bytes (need 12)
        buf.put_u8(MSG_REJECT_REQUEST);
        buf.extend_from_slice(&[0u8; 8]);
        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn allowed_fast_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(4); // length=4: 1 byte id + 3 bytes (need 4)
        buf.put_u8(MSG_ALLOWED_FAST);
        buf.extend_from_slice(&[0, 0, 0]);
        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn spec_test_vector_k7() {
        let infohash = [0xAA; 20];
        let ip = Ipv4Addr::new(80, 4, 4, 200);
        let set = AllowedFastSet::generate(7, 1313, &infohash, ip);
        assert_eq!(set.pieces(), &[1059, 431, 808, 1217, 287, 376, 1188]);
    }

    #[test]
    fn spec_test_vector_k9() {
        let infohash = [0xAA; 20];
        let ip = Ipv4Addr::new(80, 4, 4, 200);
        let set = AllowedFastSet::generate(9, 1313, &infohash, ip);
        assert_eq!(
            set.pieces(),
            &[1059, 431, 808, 1217, 287, 376, 1188, 353, 508]
        );
    }

    #[test]
    fn ip_masking_same_subnet() {
        let infohash = [0xBB; 20];
        let ip1 = Ipv4Addr::new(10, 0, 1, 50);
        let ip2 = Ipv4Addr::new(10, 0, 1, 200);
        let set1 = AllowedFastSet::generate(10, 1000, &infohash, ip1);
        let set2 = AllowedFastSet::generate(10, 1000, &infohash, ip2);
        assert_eq!(set1.pieces(), set2.pieces());
    }

    #[test]
    fn ip_masking_different_subnet() {
        let infohash = [0xBB; 20];
        let ip1 = Ipv4Addr::new(10, 0, 1, 50);
        let ip2 = Ipv4Addr::new(10, 0, 2, 50);
        let set1 = AllowedFastSet::generate(10, 1000, &infohash, ip1);
        let set2 = AllowedFastSet::generate(10, 1000, &infohash, ip2);
        assert_ne!(set1.pieces(), set2.pieces());
    }

    #[test]
    fn single_piece_torrent() {
        let infohash = [0xCC; 20];
        let ip = Ipv4Addr::new(1, 2, 3, 4);
        let set = AllowedFastSet::generate(10, 1, &infohash, ip);
        assert_eq!(set.len(), 1);
        assert_eq!(set.pieces(), &[0]);
    }

    #[test]
    fn contains_query() {
        let set = AllowedFastSet::from_pieces(vec![5, 10, 15]);
        assert!(set.contains(5));
        assert!(set.contains(10));
        assert!(set.contains(15));
        assert!(!set.contains(0));
        assert!(!set.contains(6));
    }

    #[test]
    fn empty_k_zero() {
        let infohash = [0xDD; 20];
        let ip = Ipv4Addr::new(1, 2, 3, 4);
        let set = AllowedFastSet::generate(0, 100, &infohash, ip);
        assert!(set.is_empty());
        assert_eq!(set.len(), 0);
    }

    #[test]
    fn no_duplicates() {
        let infohash = [0xEE; 20];
        let ip = Ipv4Addr::new(192, 168, 1, 1);
        let set = AllowedFastSet::generate(50, 500, &infohash, ip);
        let mut seen = std::collections::HashSet::new();
        for &p in set.pieces() {
            assert!(seen.insert(p), "duplicate piece index {p}");
        }
    }

    #[test]
    fn k_larger_than_pieces() {
        let infohash = [0xFF; 20];
        let ip = Ipv4Addr::new(1, 1, 1, 1);
        let set = AllowedFastSet::generate(20, 5, &infohash, ip);
        assert_eq!(set.len(), 5);
        let mut sorted = set.pieces().to_vec();
        sorted.sort();
        assert_eq!(sorted, vec![0, 1, 2, 3, 4]);
    }
}
