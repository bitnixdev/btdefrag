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

/// Maximum message size: 16 KiB block + 13 bytes overhead, plus margin.
const MAX_MESSAGE_LEN: u32 = 1 + 4 + 4 + 16 * 1024 + 128;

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
}
