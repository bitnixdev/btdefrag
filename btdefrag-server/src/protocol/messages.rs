// BEP 3 message types.
//
// Binary wire format: 4-byte big-endian length prefix + 1-byte message ID + payload.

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
const MSG_SUGGEST_PIECE: u8 = 0x0D;
const MSG_HAVE_ALL: u8 = 0x0E;
const MSG_HAVE_NONE: u8 = 0x0F;
const MSG_REJECT_REQUEST: u8 = 0x10;
const MSG_ALLOWED_FAST: u8 = 0x11;
const MSG_EXTENDED: u8 = 20;
// BEP 52 v2 hash messages
const MSG_HASH_REQUEST: u8 = 21;
const MSG_HASHES: u8 = 22;
const MSG_HASH_REJECT: u8 = 23;

/// Maximum message size: large enough for Hashes response (512 base hashes + proof layers).
const MAX_MESSAGE_LEN: u32 = 1 + 48 + 512 * 32 + 32 * 32;

#[derive(Debug, Clone, PartialEq)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have { piece_index: u32 },
    Bitfield { bitfield: Vec<u8> },
    Request { index: u32, begin: u32, length: u32 },
    Piece { index: u32, begin: u32, data: Vec<u8> },
    Cancel { index: u32, begin: u32, length: u32 },
    Extended { ext_id: u8, payload: Vec<u8> },
    // BEP 5 DHT
    Port { port: u16 },
    // BEP 6 Fast Extension
    SuggestPiece { piece_index: u32 },
    HaveAll,
    HaveNone,
    RejectRequest { index: u32, begin: u32, length: u32 },
    AllowedFast { piece_index: u32 },
    // BEP 52 v2 hash messages
    HashRequest {
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
    },
    Hashes {
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
        hashes: Vec<u8>,
    },
    HashReject {
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
    },
}

pub struct PeerCodec;

impl Decoder for PeerCodec {
    type Item = PeerMessage;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < 4 {
            return Ok(None);
        }

        let length = u32::from_be_bytes([src[0], src[1], src[2], src[3]]);

        if length > MAX_MESSAGE_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("message too large: {length}"),
            ));
        }

        if length == 0 {
            src.advance(4);
            return Ok(Some(PeerMessage::KeepAlive));
        }

        let total = 4 + length as usize;
        if src.len() < total {
            src.reserve(total - src.len());
            return Ok(None);
        }

        src.advance(4);
        let msg_id = src[0];
        src.advance(1);
        let payload_len = (length - 1) as usize;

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
                if payload_len < 8 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "piece too short",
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
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "port too short",
                    ));
                }
                let port = src.get_u16();
                PeerMessage::Port { port }
            }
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
            MSG_HASH_REQUEST => {
                if payload_len < 48 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "hash request too short",
                    ));
                }
                let mut pieces_root = [0u8; 32];
                pieces_root.copy_from_slice(&src[..32]);
                src.advance(32);
                let base_layer = src.get_u32();
                let index = src.get_u32();
                let length = src.get_u32();
                let proof_layers = src.get_u32();
                PeerMessage::HashRequest {
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                }
            }
            MSG_HASHES => {
                if payload_len < 48 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "hashes too short",
                    ));
                }
                let mut pieces_root = [0u8; 32];
                pieces_root.copy_from_slice(&src[..32]);
                src.advance(32);
                let base_layer = src.get_u32();
                let index = src.get_u32();
                let length = src.get_u32();
                let proof_layers = src.get_u32();
                let hash_data_len = payload_len - 48;
                let hashes = src[..hash_data_len].to_vec();
                src.advance(hash_data_len);
                PeerMessage::Hashes {
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                    hashes,
                }
            }
            MSG_HASH_REJECT => {
                if payload_len < 48 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "hash reject too short",
                    ));
                }
                let mut pieces_root = [0u8; 32];
                pieces_root.copy_from_slice(&src[..32]);
                src.advance(32);
                let base_layer = src.get_u32();
                let index = src.get_u32();
                let length = src.get_u32();
                let proof_layers = src.get_u32();
                PeerMessage::HashReject {
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                }
            }
            _ => {
                // Unknown message — skip payload
                src.advance(payload_len);
                return Ok(None);
            }
        };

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
            // BEP 52 v2 hash messages
            PeerMessage::HashRequest {
                pieces_root,
                base_layer,
                index,
                length,
                proof_layers,
            } => {
                dst.put_u32(49); // 1 + 32 + 4*4
                dst.put_u8(MSG_HASH_REQUEST);
                dst.extend_from_slice(&pieces_root);
                dst.put_u32(base_layer);
                dst.put_u32(index);
                dst.put_u32(length);
                dst.put_u32(proof_layers);
            }
            PeerMessage::Hashes {
                pieces_root,
                base_layer,
                index,
                length,
                proof_layers,
                hashes,
            } => {
                dst.put_u32(49 + hashes.len() as u32);
                dst.put_u8(MSG_HASHES);
                dst.extend_from_slice(&pieces_root);
                dst.put_u32(base_layer);
                dst.put_u32(index);
                dst.put_u32(length);
                dst.put_u32(proof_layers);
                dst.extend_from_slice(&hashes);
            }
            PeerMessage::HashReject {
                pieces_root,
                base_layer,
                index,
                length,
                proof_layers,
            } => {
                dst.put_u32(49); // 1 + 32 + 4*4
                dst.put_u8(MSG_HASH_REJECT);
                dst.extend_from_slice(&pieces_root);
                dst.put_u32(base_layer);
                dst.put_u32(index);
                dst.put_u32(length);
                dst.put_u32(proof_layers);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_util::codec::{Decoder, Encoder};

    fn encode(msg: PeerMessage) -> BytesMut {
        let mut buf = BytesMut::new();
        PeerCodec.encode(msg, &mut buf).unwrap();
        buf
    }

    fn decode(buf: &mut BytesMut) -> Option<PeerMessage> {
        PeerCodec.decode(buf).unwrap()
    }

    fn roundtrip(msg: PeerMessage) -> PeerMessage {
        let mut buf = encode(msg);
        decode(&mut buf).expect("should decode")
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
        let msg = PeerMessage::Bitfield { bitfield: bits.clone() };
        let mut buf = encode(msg.clone());
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        assert_eq!(len, 1 + bits.len() as u32);
        assert_eq!(buf[4], MSG_BITFIELD);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn request_roundtrip() {
        let msg = PeerMessage::Request { index: 1, begin: 0, length: 16384 };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &13u32.to_be_bytes()); // length=13
        assert_eq!(buf[4], MSG_REQUEST);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn piece_roundtrip() {
        let data = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let msg = PeerMessage::Piece { index: 5, begin: 100, data: data.clone() };
        let mut buf = encode(msg.clone());
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        assert_eq!(len, 9 + data.len() as u32);
        assert_eq!(buf[4], MSG_PIECE);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn cancel_roundtrip() {
        let msg = PeerMessage::Cancel { index: 3, begin: 0, length: 16384 };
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

        let result = PeerCodec.decode(&mut buf);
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

        let result = PeerCodec.decode(&mut buf).unwrap();
        assert_eq!(result, None);
        assert!(buf.is_empty()); // payload consumed
    }

    #[test]
    fn have_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(4); // length=4: 1 byte id + 3 bytes payload (too short for u32)
        buf.put_u8(MSG_HAVE);
        buf.extend_from_slice(&[0, 0, 0]); // only 3 bytes

        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn request_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(9); // length=9: 1 byte id + 8 bytes (need 12)
        buf.put_u8(MSG_REQUEST);
        buf.extend_from_slice(&[0u8; 8]);

        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn piece_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(8); // length=8: 1 byte id + 7 bytes (need at least 8 for index+begin)
        buf.put_u8(MSG_PIECE);
        buf.extend_from_slice(&[0u8; 7]);

        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn cancel_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(9);
        buf.put_u8(MSG_CANCEL);
        buf.extend_from_slice(&[0u8; 8]);

        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn extended_handshake_roundtrip() {
        // ext_id=0, realistic bencoded payload
        let payload = b"d1:md11:ut_metadatai1e6:ut_pexi2ee1:pi6881ee".to_vec();
        let msg = PeerMessage::Extended { ext_id: 0, payload: payload.clone() };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn extended_message_roundtrip() {
        // ext_id=1, arbitrary payload
        let payload = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03];
        let msg = PeerMessage::Extended { ext_id: 1, payload: payload.clone() };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn extended_too_short() {
        // length=1 means just msg_id byte, no ext_id
        let mut buf = BytesMut::new();
        buf.put_u32(1); // length = 1 (only msg_id, no ext_id)
        buf.put_u8(20); // MSG_EXTENDED

        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn extended_empty_payload() {
        // ext_id present but zero-length extension payload
        let msg = PeerMessage::Extended { ext_id: 5, payload: Vec::new() };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn extended_wire_format() {
        let payload = vec![0x01, 0x02, 0x03];
        let buf = encode(PeerMessage::Extended { ext_id: 7, payload: payload.clone() });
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
        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    // -- BEP 6 Fast Extension messages --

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
        let msg = PeerMessage::RejectRequest { index: 1, begin: 0, length: 16384 };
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
    fn partial_message_buffering() {
        let full = encode(PeerMessage::Have { piece_index: 7 });
        let mid = full.len() / 2;

        let mut buf = BytesMut::from(&full[..mid]);
        // First decode: not enough data
        assert_eq!(PeerCodec.decode(&mut buf).unwrap(), None);

        // Append rest
        buf.extend_from_slice(&full[mid..]);
        assert_eq!(
            PeerCodec.decode(&mut buf).unwrap(),
            Some(PeerMessage::Have { piece_index: 7 })
        );
    }

    // -- BEP 52 v2 hash messages --

    #[test]
    fn hash_request_roundtrip() {
        let msg = PeerMessage::HashRequest {
            pieces_root: [0xAA; 32],
            base_layer: 3,
            index: 0,
            length: 8,
            proof_layers: 2,
        };
        let mut buf = encode(msg.clone());
        // length = 1 (msg_id) + 32 (root) + 4*4 (fields) = 49
        assert_eq!(&buf[..4], &49u32.to_be_bytes());
        assert_eq!(buf[4], MSG_HASH_REQUEST);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn hash_request_wire_format() {
        let root = [0xBB; 32];
        let buf = encode(PeerMessage::HashRequest {
            pieces_root: root,
            base_layer: 1,
            index: 2,
            length: 4,
            proof_layers: 3,
        });
        assert_eq!(&buf[..4], &49u32.to_be_bytes());
        assert_eq!(buf[4], MSG_HASH_REQUEST);
        assert_eq!(&buf[5..37], &root);
        assert_eq!(&buf[37..41], &1u32.to_be_bytes()); // base_layer
        assert_eq!(&buf[41..45], &2u32.to_be_bytes()); // index
        assert_eq!(&buf[45..49], &4u32.to_be_bytes()); // length
        assert_eq!(&buf[49..53], &3u32.to_be_bytes()); // proof_layers
    }

    #[test]
    fn hashes_roundtrip() {
        let hash_data = vec![0xCC; 64]; // 2 hashes
        let msg = PeerMessage::Hashes {
            pieces_root: [0xDD; 32],
            base_layer: 0,
            index: 0,
            length: 2,
            proof_layers: 1,
            hashes: hash_data.clone(),
        };
        let mut buf = encode(msg.clone());
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        assert_eq!(len, 49 + hash_data.len() as u32);
        assert_eq!(buf[4], MSG_HASHES);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn hashes_empty_hash_data() {
        let msg = PeerMessage::Hashes {
            pieces_root: [0xEE; 32],
            base_layer: 0,
            index: 0,
            length: 0,
            proof_layers: 0,
            hashes: Vec::new(),
        };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn hash_reject_roundtrip() {
        let msg = PeerMessage::HashReject {
            pieces_root: [0xFF; 32],
            base_layer: 5,
            index: 10,
            length: 16,
            proof_layers: 4,
        };
        let mut buf = encode(msg.clone());
        assert_eq!(&buf[..4], &49u32.to_be_bytes());
        assert_eq!(buf[4], MSG_HASH_REJECT);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn hash_request_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(40); // length=40: 1 byte id + 39 bytes (need 48)
        buf.put_u8(MSG_HASH_REQUEST);
        buf.extend_from_slice(&[0u8; 39]);
        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn hashes_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(40);
        buf.put_u8(MSG_HASHES);
        buf.extend_from_slice(&[0u8; 39]);
        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn hash_reject_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(40);
        buf.put_u8(MSG_HASH_REJECT);
        buf.extend_from_slice(&[0u8; 39]);
        let result = PeerCodec.decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }
}
