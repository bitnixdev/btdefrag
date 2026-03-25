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
