//! BEP 52 hash requests, responses, and rejections share a fixed header.

use super::layers::PieceLayers;
use crate::bep::bep_0003::messages::PeerMessage;
use bytes::{Buf, BufMut, BytesMut};
use std::io;

const HEADER_LEN: usize = 32 + 4 * 4;
pub(in crate::bep) const MSG_HASH_REQUEST: u8 = 21;
pub(in crate::bep) const MSG_HASHES: u8 = 22;
pub(in crate::bep) const MSG_HASH_REJECT: u8 = 23;

/// Maximum message size: large enough for Hashes response (512 base hashes + proof layers).
pub(in crate::bep) const MAX_MESSAGE_LEN: u32 = 1 + HEADER_LEN as u32 + 512 * 32 + 32 * 32;

/// A peer echoes the entire original request in both a response and a rejection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashRequest {
    pieces_root: [u8; 32],
    base_layer: u32,
    index: u32,
    length: u32,
    proof_layers: u32,
}

impl HashRequest {
    pub fn new(
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
    ) -> Self {
        Self {
            pieces_root,
            base_layer,
            index,
            length,
            proof_layers,
        }
    }

    fn read(msg_id: u8, src: &mut BytesMut, payload_len: usize) -> io::Result<Self> {
        if payload_len < HEADER_LEN {
            let reason = match msg_id {
                MSG_HASH_REQUEST => "hash request too short",
                MSG_HASH_REJECT => "hash reject too short",
                _ => "hashes too short",
            };
            return Err(io::Error::new(io::ErrorKind::InvalidData, reason));
        }

        let mut pieces_root = [0; 32];
        src.copy_to_slice(&mut pieces_root);
        Ok(Self::new(
            pieces_root,
            src.get_u32(),
            src.get_u32(),
            src.get_u32(),
            src.get_u32(),
        ))
    }

    fn write(self, dst: &mut BytesMut, id: u8, hashes: &[u8]) {
        dst.put_u32(1 + HEADER_LEN as u32 + hashes.len() as u32);
        dst.put_u8(id);
        dst.extend_from_slice(&self.pieces_root);
        dst.put_u32(self.base_layer);
        dst.put_u32(self.index);
        dst.put_u32(self.length);
        dst.put_u32(self.proof_layers);
        dst.extend_from_slice(hashes);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HashResponse {
    Hashes {
        request: HashRequest,
        hashes: Vec<u8>,
    },
    Reject(HashRequest),
}

impl From<HashResponse> for PeerMessage {
    fn from(response: HashResponse) -> Self {
        match response {
            HashResponse::Hashes { request, hashes } => Self::Hashes { request, hashes },
            HashResponse::Reject(request) => Self::HashReject(request),
        }
    }
}

impl PieceLayers {
    /// Serve available hashes from the requested index, clipping at the end
    /// of the stored layer. The current implementation does not append proofs.
    pub fn answer(&self, request: HashRequest) -> HashResponse {
        let Some(layer) = self.hashes(&request.pieces_root) else {
            return HashResponse::Reject(request);
        };
        let start = request.index as usize;
        if start >= layer.len() {
            return HashResponse::Reject(request);
        }
        let end = start
            .saturating_add(request.length as usize)
            .min(layer.len());
        HashResponse::Hashes {
            request,
            hashes: layer[start..end].as_flattened().to_vec(),
        }
    }
}

impl PeerMessage {
    pub(in crate::bep) fn decode_hash(
        msg_id: u8,
        src: &mut BytesMut,
        payload_len: usize,
    ) -> io::Result<Self> {
        let request = HashRequest::read(msg_id, src, payload_len)?;
        Ok(match msg_id {
            MSG_HASH_REQUEST => Self::HashRequest(request),
            MSG_HASH_REJECT => Self::HashReject(request),
            MSG_HASHES => Self::Hashes {
                request,
                hashes: src.split_to(payload_len - HEADER_LEN).to_vec(),
            },
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unknown hash message",
                ));
            }
        })
    }

    pub(in crate::bep) fn encode_hash(self, dst: &mut BytesMut) -> io::Result<()> {
        match self {
            Self::HashRequest(request) => request.write(dst, MSG_HASH_REQUEST, &[]),
            Self::HashReject(request) => request.write(dst, MSG_HASH_REJECT, &[]),
            Self::Hashes { request, hashes } => request.write(dst, MSG_HASHES, &hashes),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected hash message",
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
        wire_test::{decode, encode, roundtrip},
    };
    use tokio_util::codec::Decoder;

    #[test]
    fn fragmented_hashes_leave_the_next_frame_intact() {
        let response = HashResponse::Hashes {
            request: HashRequest::new([0x2e; 32], 0, 2, 2, 0),
            hashes: vec![0xab; 64],
        };
        let frame = encode(response.into());
        let message = PeerMessage::Hashes {
            request: HashRequest::new([0x2e; 32], 0, 2, 2, 0),
            hashes: vec![0xab; 64],
        };
        for split in 0..frame.len() {
            let mut input = BytesMut::from(&frame[..split]);
            assert_eq!(decode(&mut input), None);
            input.extend_from_slice(&frame[split..]);
            input.extend_from_slice(&[0, 0, 0, 1, 0x0e]);
            assert_eq!(decode(&mut input), Some(message.clone()));
            assert_eq!(decode(&mut input), Some(PeerMessage::HaveAll));
            assert!(input.is_empty());
        }
    }

    #[test]
    fn hash_request_roundtrip() {
        let msg = PeerMessage::HashRequest(HashRequest::new([0xAA; 32], 3, 0, 8, 2));
        let mut buf = encode(msg.clone());
        // length = 1 (msg_id) + 32 (root) + 4*4 (fields) = 49
        assert_eq!(&buf[..4], &49u32.to_be_bytes());
        assert_eq!(buf[4], MSG_HASH_REQUEST);
        assert_eq!(decode(&mut buf), Some(msg));
    }

    #[test]
    fn hash_request_wire_format() {
        let root = [0xBB; 32];
        let buf = encode(PeerMessage::HashRequest(HashRequest::new(root, 1, 2, 4, 3)));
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
            request: HashRequest::new([0xDD; 32], 0, 0, 2, 1),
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
            request: HashRequest::new([0xEE; 32], 0, 0, 0, 0),
            hashes: Vec::new(),
        };
        let decoded = roundtrip(msg.clone());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn hash_reject_roundtrip() {
        let msg = PeerMessage::HashReject(HashRequest::new([0xFF; 32], 5, 10, 16, 4));
        let mut buf =
            encode(HashResponse::Reject(HashRequest::new([0xFF; 32], 5, 10, 16, 4)).into());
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
