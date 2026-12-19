// BEP 3 message types.
//
// Binary wire format: 4-byte big-endian length prefix + 1-byte message ID + payload.

use crate::bep::{
    bep_0006 as fast,
    bep_0052::hashes::{self, HashRequest},
};
use bytes::{Buf, BufMut, BytesMut};
use std::io;
use tokio_util::codec::{Decoder, Encoder};

const MSG_CHOKE: u8 = 0;
const MSG_UNCHOKE: u8 = 1;
const MSG_INTERESTED: u8 = 2;
const MSG_NOT_INTERESTED: u8 = 3;
const MSG_HAVE: u8 = 4;
const MSG_BITFIELD: u8 = 5;
const MSG_REQUEST: u8 = 6;
const MSG_PIECE: u8 = 7;
const MSG_CANCEL: u8 = 8;
const MSG_PORT: u8 = 0x09;
const MSG_EXTENDED: u8 = 20;
const MAX_MESSAGE_LEN: u32 = hashes::MAX_MESSAGE_LEN;

#[derive(Debug, Clone, PartialEq)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have {
        piece_index: u32,
    },
    Bitfield {
        bitfield: Vec<u8>,
    },
    Request {
        index: u32,
        begin: u32,
        length: u32,
    },
    Piece {
        index: u32,
        begin: u32,
        data: Vec<u8>,
    },
    Cancel {
        index: u32,
        begin: u32,
        length: u32,
    },
    Extended {
        ext_id: u8,
        payload: Vec<u8>,
    },
    // BEP 5 DHT
    Port {
        port: u16,
    },
    // BEP 6 Fast Extension
    SuggestPiece {
        piece_index: u32,
    },
    HaveAll,
    HaveNone,
    RejectRequest {
        index: u32,
        begin: u32,
        length: u32,
    },
    AllowedFast {
        piece_index: u32,
    },
    // BEP 52 v2 hash messages
    HashRequest(HashRequest),
    Hashes {
        request: HashRequest,
        hashes: Vec<u8>,
    },
    HashReject(HashRequest),
}

#[derive(Default)]
pub struct PeerCodec {
    bitfield_limit: u32,
}

impl PeerCodec {
    pub fn for_pieces(pieces: u32) -> Self {
        Self {
            bitfield_limit: 1 + pieces.div_ceil(8),
        }
    }
}

impl Decoder for PeerCodec {
    type Item = PeerMessage;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // A skipped extension may already be followed by a complete frame.
        // Returning None would ask Framed to wait for an unnecessary read.
        while src.len() >= 4 {
            let length = (&src[..]).get_u32();
            // Only a bitfield may legitimately exceed the data message
            // limit. Wait for its opcode before reserving any large buffer.
            if length > MAX_MESSAGE_LEN && length <= self.bitfield_limit && src.len() == 4 {
                return Ok(None);
            }
            if length > MAX_MESSAGE_LEN
                && (length > self.bitfield_limit || src.get(4) != Some(&MSG_BITFIELD))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("message too large: {length}"),
                ));
            }
            let total = 4 + length as usize;
            if src.len() < total {
                src.reserve((total - src.len()).min(65536));
                return Ok(None);
            }
            src.advance(4);
            if length == 0 {
                return Ok(Some(PeerMessage::KeepAlive));
            }
            // A decoder cannot consume from or leak into a neighboring frame.
            let mut frame = src.split_to(length as usize);
            if let Some(message) = PeerMessage::decode_frame(&mut frame)? {
                return Ok(Some(message));
            }
        }
        Ok(None)
    }
}

impl PeerMessage {
    fn decode_frame(src: &mut BytesMut) -> io::Result<Option<Self>> {
        let msg_id = src.get_u8();
        let payload_len = src.len();

        let msg = match msg_id {
            MSG_CHOKE => PeerMessage::Choke,
            MSG_UNCHOKE => PeerMessage::Unchoke,
            MSG_INTERESTED => PeerMessage::Interested,
            MSG_NOT_INTERESTED => PeerMessage::NotInterested,
            MSG_HAVE => {
                if payload_len < 4 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "have too short"));
                }
                let piece_index = src.get_u32();
                PeerMessage::Have { piece_index }
            }
            MSG_BITFIELD => {
                let bitfield = src[..payload_len].to_vec();
                src.advance(payload_len);
                PeerMessage::Bitfield { bitfield }
            }
            MSG_REQUEST => {
                if payload_len < 12 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "request too short",
                    ));
                }
                let index = src.get_u32();
                let begin = src.get_u32();
                let length = src.get_u32();
                PeerMessage::Request {
                    index,
                    begin,
                    length,
                }
            }
            MSG_PIECE => {
                if payload_len <= 8 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "piece too short",
                    ));
                }
                if payload_len - 8 > super::piece::BLOCK_SIZE as usize {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "piece block larger than 16 KiB",
                    ));
                }
                let index = src.get_u32();
                let begin = src.get_u32();
                let data_len = payload_len - 8;
                let data = src[..data_len].to_vec();
                src.advance(data_len);
                PeerMessage::Piece { index, begin, data }
            }
            MSG_CANCEL => {
                if payload_len < 12 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "cancel too short",
                    ));
                }
                let index = src.get_u32();
                let begin = src.get_u32();
                let length = src.get_u32();
                PeerMessage::Cancel {
                    index,
                    begin,
                    length,
                }
            }
            MSG_PORT => {
                if payload_len < 2 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "port too short"));
                }
                let port = src.get_u16();
                PeerMessage::Port { port }
            }
            fast::MSG_SUGGEST_PIECE
            | fast::MSG_HAVE_ALL
            | fast::MSG_HAVE_NONE
            | fast::MSG_REJECT_REQUEST
            | fast::MSG_ALLOWED_FAST => PeerMessage::decode_fast(msg_id, src, payload_len)?,
            MSG_EXTENDED => {
                if payload_len < 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "extended too short",
                    ));
                }
                let ext_id = src[0];
                src.advance(1);
                let ext_payload_len = payload_len - 1;
                let payload = src[..ext_payload_len].to_vec();
                src.advance(ext_payload_len);
                PeerMessage::Extended { ext_id, payload }
            }
            hashes::MSG_HASH_REQUEST | hashes::MSG_HASHES | hashes::MSG_HASH_REJECT => {
                PeerMessage::decode_hash(msg_id, src, payload_len)?
            }
            _ => return Ok(None),
        };

        if !src.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected trailing bytes for peer message {msg_id}"),
            ));
        }
        Ok(Some(msg))
    }
}

impl Encoder<PeerMessage> for PeerCodec {
    type Error = io::Error;

    fn encode(&mut self, item: PeerMessage, dst: &mut BytesMut) -> Result<(), Self::Error> {
        match item {
            PeerMessage::KeepAlive => {
                dst.put_u32(0);
            }
            PeerMessage::Choke => {
                dst.put_u32(1);
                dst.put_u8(MSG_CHOKE);
            }
            PeerMessage::Unchoke => {
                dst.put_u32(1);
                dst.put_u8(MSG_UNCHOKE);
            }
            PeerMessage::Interested => {
                dst.put_u32(1);
                dst.put_u8(MSG_INTERESTED);
            }
            PeerMessage::NotInterested => {
                dst.put_u32(1);
                dst.put_u8(MSG_NOT_INTERESTED);
            }
            PeerMessage::Have { piece_index } => {
                dst.put_u32(5);
                dst.put_u8(MSG_HAVE);
                dst.put_u32(piece_index);
            }
            PeerMessage::Bitfield { bitfield } => {
                dst.put_u32(1 + bitfield.len() as u32);
                dst.put_u8(MSG_BITFIELD);
                dst.extend_from_slice(&bitfield);
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                dst.put_u32(13);
                dst.put_u8(MSG_REQUEST);
                dst.put_u32(index);
                dst.put_u32(begin);
                dst.put_u32(length);
            }
            PeerMessage::Piece { index, begin, data } => {
                dst.put_u32(9 + data.len() as u32);
                dst.put_u8(MSG_PIECE);
                dst.put_u32(index);
                dst.put_u32(begin);
                dst.extend_from_slice(&data);
            }
            PeerMessage::Cancel {
                index,
                begin,
                length,
            } => {
                dst.put_u32(13);
                dst.put_u8(MSG_CANCEL);
                dst.put_u32(index);
                dst.put_u32(begin);
                dst.put_u32(length);
            }
            PeerMessage::Extended { ext_id, payload } => {
                dst.put_u32(2 + payload.len() as u32);
                dst.put_u8(MSG_EXTENDED);
                dst.put_u8(ext_id);
                dst.extend_from_slice(&payload);
            }
            PeerMessage::Port { port } => {
                dst.put_u32(3);
                dst.put_u8(MSG_PORT);
                dst.put_u16(port);
            }
            PeerMessage::SuggestPiece { .. }
            | PeerMessage::HaveAll
            | PeerMessage::HaveNone
            | PeerMessage::RejectRequest { .. }
            | PeerMessage::AllowedFast { .. } => item.encode_fast(dst)?,
            PeerMessage::HashRequest(_)
            | PeerMessage::Hashes { .. }
            | PeerMessage::HashReject(_) => item.encode_hash(dst)?,
        }
        Ok(())
    }
}

#[cfg(test)]
pub(in crate::bep) mod wire_test {
    use super::*;

    pub fn encode(msg: PeerMessage) -> BytesMut {
        let mut buf = BytesMut::new();
        PeerCodec::default().encode(msg, &mut buf).unwrap();
        buf
    }

    pub fn decode(buf: &mut BytesMut) -> Option<PeerMessage> {
        PeerCodec::default().decode(buf).unwrap()
    }

    pub fn roundtrip(msg: PeerMessage) -> PeerMessage {
        let mut buf = encode(msg);
        decode(&mut buf).expect("should decode")
    }
}

#[cfg(test)]
mod tests {
    use super::wire_test::{decode, encode, roundtrip};
    use super::*;

    #[test]
    fn fragmented_bitfields_are_limited_by_the_known_swarm_size() {
        let report = PeerMessage::Bitfield {
            bitfield: vec![0x55; 18750],
        };
        let frame = encode(report.clone());
        let mut codec = PeerCodec::for_pieces(150000);
        let mut input = BytesMut::from(&frame[..4]);
        assert!(codec.decode(&mut input).unwrap().is_none());
        input.extend_from_slice(&frame[4..10]);
        assert!(codec.decode(&mut input).unwrap().is_none());
        input.extend_from_slice(&frame[10..]);
        assert_eq!(codec.decode(&mut input).unwrap(), Some(report));
        assert!(
            PeerCodec::for_pieces(149992)
                .decode(&mut frame.clone())
                .is_err()
        );
        let mut wrong = frame;
        wrong[4] = MSG_EXTENDED;
        assert!(codec.decode(&mut wrong).is_err());
    }

    #[test]
    fn keepalive_encode() {
        let buf = encode(PeerMessage::KeepAlive);
        assert_eq!(&buf[..], &[0, 0, 0, 0]);
    }

    #[test]
    fn keepalive_decode() {
        let mut buf = BytesMut::from(&[0u8, 0, 0, 0][..]);
        assert_eq!(decode(&mut buf), Some(PeerMessage::KeepAlive));
    }

    #[test]
    fn choke_roundtrip() {
        let mut buf = encode(PeerMessage::Choke);
        assert_eq!(&buf[..4], &[0, 0, 0, 1]); // length=1
        assert_eq!(buf[4], MSG_CHOKE);
        assert_eq!(decode(&mut buf), Some(PeerMessage::Choke));
    }

    #[test]
    fn unchoke_roundtrip() {
        let mut buf = encode(PeerMessage::Unchoke);
        assert_eq!(&buf[..4], &[0, 0, 0, 1]);
        assert_eq!(buf[4], MSG_UNCHOKE);
        assert_eq!(decode(&mut buf), Some(PeerMessage::Unchoke));
    }

    #[test]
    fn interested_roundtrip() {
        let mut buf = encode(PeerMessage::Interested);
        assert_eq!(&buf[..4], &[0, 0, 0, 1]);
        assert_eq!(buf[4], MSG_INTERESTED);
        assert_eq!(decode(&mut buf), Some(PeerMessage::Interested));
    }

    #[test]
    fn not_interested_roundtrip() {
        let mut buf = encode(PeerMessage::NotInterested);
        assert_eq!(&buf[..4], &[0, 0, 0, 1]);
        assert_eq!(buf[4], MSG_NOT_INTERESTED);
        assert_eq!(decode(&mut buf), Some(PeerMessage::NotInterested));
    }

    #[test]
    fn have_roundtrip() {
        let msg = PeerMessage::Have { piece_index: 42 };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &[0, 0, 0, 5]); // length=5
        assert_eq!(buf[4], MSG_HAVE);
        // piece_index big-endian
        assert_eq!(&buf[5..9], &42u32.to_be_bytes());
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn bitfield_roundtrip() {
        let bits = vec![0xFF, 0x00, 0xAB];
        let msg = PeerMessage::Bitfield {
            bitfield: bits.clone(),
        };
        let mut buf = encode(msg.clone());
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        assert_eq!(len, 1 + bits.len() as u32);
        assert_eq!(buf[4], MSG_BITFIELD);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn request_roundtrip() {
        let msg = PeerMessage::Request {
            index: 1,
            begin: 0,
            length: 16384,
        };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &13u32.to_be_bytes()); // length=13
        assert_eq!(buf[4], MSG_REQUEST);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn piece_roundtrip() {
        let data = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let msg = PeerMessage::Piece {
            index: 5,
            begin: 100,
            data: data.clone(),
        };
        let mut buf = encode(msg.clone());
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        assert_eq!(len, 9 + data.len() as u32);
        assert_eq!(buf[4], MSG_PIECE);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn cancel_roundtrip() {
        let msg = PeerMessage::Cancel {
            index: 3,
            begin: 0,
            length: 16384,
        };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &13u32.to_be_bytes());
        assert_eq!(buf[4], MSG_CANCEL);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn message_too_large() {
        let fake_len = MAX_MESSAGE_LEN + 1;
        let mut buf = BytesMut::new();
        buf.put_u32(fake_len);
        buf.put_u8(0); // msg_id
        buf.extend_from_slice(&vec![0u8; fake_len as usize - 1]);

        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too large"));
    }

    #[test]
    fn unknown_message_id_skipped() {
        let payload = vec![0u8; 5];
        let mut buf = BytesMut::new();
        buf.put_u32(1 + payload.len() as u32); // length
        buf.put_u8(99); // unknown msg_id
        buf.extend_from_slice(&payload);

        let result = PeerCodec::default().decode(&mut buf).unwrap();
        assert_eq!(result, None);
        assert!(buf.is_empty()); // payload consumed
    }

    #[test]
    fn buffered_frames_do_not_wait_for_more_io_after_unknown_ids() {
        let mut wire = BytesMut::new();
        for _ in 0..8 {
            wire.extend_from_slice(&[0, 0, 0, 3, 99, 0, 0]);
        }
        let have = PeerMessage::Have { piece_index: 1337 };
        wire.extend_from_slice(&encode(have.clone()));
        for split in 0..=wire.len() {
            let mut buffer = BytesMut::from(&wire[..split]);
            if split < wire.len() {
                assert_eq!(decode(&mut buffer), None);
                buffer.extend_from_slice(&wire[split..]);
            }
            assert_eq!(decode(&mut buffer), Some(have.clone()), "split {split}");
            assert!(buffer.is_empty());
        }
    }

    #[test]
    fn fixed_size_frames_must_consume_their_declared_length() {
        for (id, required) in [
            (0, 0),
            (1, 0),
            (2, 0),
            (3, 0),
            (4, 4),
            (6, 12),
            (8, 12),
            (9, 2),
        ] {
            for len in 0..=16 {
                let mut wire = BytesMut::new();
                wire.put_u32(1 + len);
                wire.put_u8(id);
                wire.put_bytes(0, len as usize);
                wire.extend_from_slice(&encode(PeerMessage::Unchoke));
                let result = PeerCodec::default().decode(&mut wire);
                assert_eq!(
                    matches!(result, Ok(Some(_))),
                    len == required,
                    "id {id} payload {len}"
                );
                assert_eq!(decode(&mut wire), Some(PeerMessage::Unchoke));
            }
        }
    }

    #[test]
    fn have_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(4); // length=4: 1 byte id + 3 bytes payload (too short for u32)
        buf.put_u8(MSG_HAVE);
        buf.extend_from_slice(&[0, 0, 0]); // only 3 bytes

        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn request_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(9); // length=9: 1 byte id + 8 bytes (need 12)
        buf.put_u8(MSG_REQUEST);
        buf.extend_from_slice(&[0u8; 8]);

        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn piece_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(8); // length=8: 1 byte id + 7 bytes (need at least 8 for index+begin)
        buf.put_u8(MSG_PIECE);
        buf.extend_from_slice(&[0u8; 7]);

        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn peer_piece_must_fit_a_nonempty_requested_block() {
        for size in [0, 1, 16_383, 16_384, 16_385] {
            let mut wire = encode(PeerMessage::Piece {
                index: 0,
                begin: 16_384,
                data: vec![0x87; size],
            });
            assert_eq!(
                matches!(PeerCodec::default().decode(&mut wire), Ok(Some(_))),
                (1..=16_384).contains(&size)
            );
        }
    }

    #[test]
    fn cancel_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(9);
        buf.put_u8(MSG_CANCEL);
        buf.extend_from_slice(&[0u8; 8]);

        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn extended_handshake_roundtrip() {
        // ext_id=0, realistic bencoded payload
        let payload = b"d1:md11:ut_metadatai1e6:ut_pexi2ee1:pi6881ee".to_vec();
        let msg = PeerMessage::Extended {
            ext_id: 0,
            payload: payload.clone(),
        };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn extended_message_roundtrip() {
        // ext_id=1, arbitrary payload
        let payload = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03];
        let msg = PeerMessage::Extended {
            ext_id: 1,
            payload: payload.clone(),
        };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn extended_too_short() {
        // length=1 means just msg_id byte, no ext_id
        let mut buf = BytesMut::new();
        buf.put_u32(1); // length = 1 (only msg_id, no ext_id)
        buf.put_u8(20); // MSG_EXTENDED

        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn extended_empty_payload() {
        // ext_id present but zero-length extension payload
        let msg = PeerMessage::Extended {
            ext_id: 5,
            payload: Vec::new(),
        };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn extended_wire_format() {
        let payload = vec![0x01, 0x02, 0x03];
        let buf = encode(PeerMessage::Extended {
            ext_id: 7,
            payload: payload.clone(),
        });
        // length prefix: 2 + payload.len() = 5
        assert_eq!(&buf[..4], &5u32.to_be_bytes());
        // msg_id = 20
        assert_eq!(buf[4], 20);
        // ext_id = 7
        assert_eq!(buf[5], 7);
        // payload
        assert_eq!(&buf[6..], &payload[..]);
    }

    // -- BEP 5 DHT PORT message --

    #[test]
    fn port_roundtrip() {
        let msg = PeerMessage::Port { port: 6881 };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &3u32.to_be_bytes()); // length=3
        assert_eq!(buf[4], MSG_PORT);
        assert_eq!(&buf[5..7], &6881u16.to_be_bytes());
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn port_wire_format() {
        let buf = encode(PeerMessage::Port { port: 0x1AE1 });
        assert_eq!(&buf[..], &[0, 0, 0, 3, 0x09, 0x1A, 0xE1]);
    }

    #[test]
    fn port_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(2); // length=2: 1 byte id + 1 byte (need 2)
        buf.put_u8(MSG_PORT);
        buf.extend_from_slice(&[0]);
        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn partial_message_buffering() {
        let full = encode(PeerMessage::Have { piece_index: 7 });
        let mid = full.len() / 2;

        let mut buf = BytesMut::from(&full[..mid]);
        // First decode: not enough data
        assert_eq!(PeerCodec::default().decode(&mut buf).unwrap(), None);

        // Append rest
        buf.extend_from_slice(&full[mid..]);
        assert_eq!(
            PeerCodec::default().decode(&mut buf).unwrap(),
            Some(PeerMessage::Have { piece_index: 7 })
        );
    }
}
