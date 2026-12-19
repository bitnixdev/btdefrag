//! BEP 52 hash requests, responses, and rejections share a fixed header.

mod source;
pub use source::HashSource;

use super::layers::PieceLayers;
use super::merkle::{BLOCK_SIZE, Hash256, MerkleNode, MerkleTree};
use crate::bep::bep_0003::messages::PeerMessage;
use bytes::{Buf, BufMut, BytesMut};
use std::io;

const HEADER_LEN: usize = 32 + 4 * 4;
pub(in crate::bep) const MSG_HASH_REQUEST: u8 = 21;
pub(in crate::bep) const MSG_HASHES: u8 = 22;
pub(in crate::bep) const MSG_HASH_REJECT: u8 = 23;

/// Maximum message size: large enough for Hashes response (512 base hashes + proof layers).
const MAX_HEIGHT: u32 = i64::BITS - 1 - BLOCK_SIZE.ilog2();
pub(in crate::bep) const MAX_MESSAGE_LEN: u32 = 1 + HEADER_LEN as u32 + (512 + MAX_HEIGHT) * 32;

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

    /// Every complete pair removes one internal layer from the proof. The
    /// omitted layers still count toward the requested proof depth.
    fn response_size(self) -> Option<usize> {
        if !(2..=512).contains(&self.length)
            || !self.length.is_power_of_two()
            || !self.index.is_multiple_of(self.length)
            || self.base_layer.checked_add(self.proof_layers)? >= MAX_HEIGHT
        {
            return None;
        }
        let uncles = self.proof_layers.saturating_sub(self.length.ilog2() - 1);
        Some((self.length + uncles) as usize * 32)
    }

    fn fits(self, height: u32) -> bool {
        height <= MAX_HEIGHT
            && self.response_size().is_some()
            && self.base_layer + self.proof_layers < height
            && u64::from(self.index) + u64::from(self.length) <= 1u64 << (height - self.base_layer)
    }

    /// A reply is atomic. Missing even one requested hash requires a rejection.
    fn proof(self, node: impl Fn(u32, usize) -> Option<Hash256>) -> Option<HashResponse> {
        let mut hashes = Vec::with_capacity(self.response_size()?);
        let start = self.index as usize;
        for index in start..start.checked_add(self.length as usize)? {
            hashes.extend_from_slice(&node(self.base_layer, index)?);
        }
        for depth in self.length.ilog2()..=self.proof_layers {
            hashes.extend_from_slice(&node(
                self.base_layer + depth,
                ((u64::from(self.index) >> depth) ^ 1) as usize,
            )?);
        }
        Some(HashResponse::Hashes {
            request: self,
            hashes,
        })
    }

    /// Authenticate against the requested file root, not just the echoed header.
    pub fn authenticates(self, response: &HashResponse, root_layer: u32) -> bool {
        let HashResponse::Hashes { request, hashes } = response else {
            return false;
        };
        if self != *request || !self.fits(root_layer) || self.response_size() != Some(hashes.len())
        {
            return false;
        }
        let (base, uncles) = hashes.as_chunks::<32>().0.split_at(self.length as usize);
        if self.base_layer + self.length.ilog2() + uncles.len() as u32 != root_layer {
            return false;
        }
        let mut hash = MerkleTree::from_pieces(BLOCK_SIZE as u64, base.to_vec()).root();
        let mut index = self.index / self.length;
        for uncle in uncles {
            hash = if index.is_multiple_of(2) {
                hash.parent(uncle)
            } else {
                uncle.parent(&hash)
            };
            index /= 2;
        }
        index == 0 && hash == self.pieces_root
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

        if msg_id != MSG_HASHES && payload_len != HEADER_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "trailing hash header data",
            ));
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
    /// A stored layer can answer while choked, including padded siblings.
    pub fn answer(&self, request: HashRequest) -> HashResponse {
        let Some(tree) = self.tree(&request.pieces_root) else {
            return HashResponse::Reject(request);
        };
        if !tree.serves(request.base_layer, request.index) || !request.fits(tree.root_layer()) {
            return HashResponse::Reject(request);
        }
        request
            .proof(|layer, index| tree.node(layer, index))
            .unwrap_or(HashResponse::Reject(request))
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
            MSG_HASHES if request.response_size() == Some(payload_len - HEADER_LEN) => {
                Self::Hashes {
                    request,
                    hashes: src.split_to(payload_len - HEADER_LEN).to_vec(),
                }
            }
            MSG_HASHES => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid hash response size",
                ));
            }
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
            Self::Hashes { request, hashes } => {
                if request.response_size() != Some(hashes.len()) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid hash response size",
                    ));
                }
                request.write(dst, MSG_HASHES, &hashes)
            }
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
        wire_test::{decode, encode},
    };
    use tokio_util::codec::Decoder;

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0052() {
        use serde_json::json;
        let data: Vec<u8> = (0..8 * BLOCK_SIZE).map(|i| (i % 251) as u8).collect();
        let tree = MerkleTree::from_data(&data, BLOCK_SIZE as u64, data.len() as u64);
        let root = tree.root();
        let layers = PieceLayers::from_rows(
            BLOCK_SIZE as u64,
            vec![(root.to_vec(), tree.unpadded().concat())],
        );
        let mut pending = None;
        let mut trace = vec![json!({"state":{"pending": pending.is_some()}})];
        for known in [false, true] {
            for start in 0..=8 {
                for width in 0..=8 {
                    for proof in 0..=3 {
                        let request = HashRequest::new(
                            if known { root } else { [0; 32] },
                            0,
                            start,
                            width,
                            proof,
                        );
                        let reply = layers.answer(request);
                        for (intact, correlated) in
                            [(true, true), (true, false), (false, true), (false, false)]
                        {
                            let mut wire = encode(reply.clone().into());
                            let (rejected, count) = match decode(&mut wire).unwrap() {
                                PeerMessage::Hashes { request, hashes } => {
                                    let count = hashes.len() / 32;
                                    pending = Some(HashResponse::Hashes { request, hashes });
                                    (false, count)
                                }
                                PeerMessage::HashReject(echo) => {
                                    assert_eq!(echo, request);
                                    (true, 0)
                                }
                                other => panic!("unexpected reply {other:?}"),
                            };
                            trace.push(json!({"action":"request","args":[start,width,proof,known],
                                "state":{"pending":pending.is_some(),"rejected":rejected,"hashes":count}}));
                            let Some(mut response) = pending.take() else {
                                break;
                            };
                            if let HashResponse::Hashes {
                                request: echo,
                                hashes,
                            } = &mut response
                            {
                                if !intact {
                                    hashes[0] ^= 1;
                                }
                                if !correlated {
                                    echo.index ^= width;
                                }
                            }
                            trace.push(json!({"action":"check","args":[intact,correlated],
                                "state":{"pending":pending.is_some(),"verified":request.authenticates(&response, tree.root_layer())}}));
                        }
                    }
                }
            }
        }
        crate::bep::conformance::trace(52, trace);
    }

    #[test]
    fn multi_hash_proofs_skip_covered_layers_and_bind_the_header() {
        let leaves: Vec<_> = (0..7u8).map(|i| [i; 32]).collect();
        let tree = MerkleTree::from_pieces(65536, leaves.clone());
        let root = tree.root();
        let layers = PieceLayers::from_rows(65536, vec![(root.to_vec(), leaves.concat())]);
        let request = HashRequest::new(root, 2, 4, 4, 2);
        let response = layers.answer(request);
        let HashResponse::Hashes { hashes, .. } = &response else {
            panic!("expected proof");
        };
        let zero = [0; 32].parent(&[0; 32]);
        let left = leaves[0]
            .parent(&leaves[1])
            .parent(&leaves[2].parent(&leaves[3]));
        assert_eq!(
            *hashes,
            [leaves[4], leaves[5], leaves[6], zero.parent(&zero), left].concat()
        );
        assert!(request.authenticates(&response, 5));
        assert!(!request.authenticates(&response, 4));
        for (base, index, length, proof) in [
            (0, 4, 4, 2),
            (2, 2, 4, 2),
            (2, 8, 2, 0),
            (2, 0, 2, 3),
            (2, 0, 1024, 2),
            (2, u32::MAX - 1, 2, 0),
            (2, 0, 0, 0),
            (u32::MAX, 0, 2, u32::MAX),
        ] {
            let invalid = HashRequest::new(root, base, index, length, proof);
            assert_eq!(layers.answer(invalid), HashResponse::Reject(invalid));
        }
    }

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
        let hash_data = vec![0xCC; 96]; // 2 base hashes, 1 uncle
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
    fn reject_wrong_lengths_instead_of_desynchronizing_the_next_frame() {
        let request = HashRequest::new([0xEE; 32], 0, 0, 2, 1);
        for (msg_id, length) in [
            (MSG_HASH_REQUEST, 1),
            (MSG_HASH_REJECT, 1),
            (MSG_HASHES, 0),
            (MSG_HASHES, 64),
            (MSG_HASHES, 95),
            (MSG_HASHES, 97),
        ] {
            let mut wire = BytesMut::new();
            request.write(&mut wire, msg_id, &vec![0; length]);
            assert!(PeerCodec::default().decode(&mut wire).is_err());
        }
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
        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn hashes_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(40);
        buf.put_u8(MSG_HASHES);
        buf.extend_from_slice(&[0u8; 39]);
        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    #[test]
    fn hash_reject_too_short() {
        let mut buf = BytesMut::new();
        buf.put_u32(40);
        buf.put_u8(MSG_HASH_REJECT);
        buf.extend_from_slice(&[0u8; 39]);
        let result = PeerCodec::default().decode(&mut buf);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }
}
