// BEP 9 — Extension for Peers to Send Metadata Files (ut_metadata).
//
// Defines message types (request/data/reject) and a CQRS download state machine
// for assembling torrent metadata from multiple peers.

pub mod info_dict;
use crate::bep::bep_0010::ExtensionMessage;
use info_dict::InfoDictionary;
use std::collections::HashMap;
use std::sync::Arc;

use serde_bencode::value::Value;

/// Metadata is transferred in blocks of 16 KiB.
pub const METADATA_PIECE_SIZE: usize = 16384;

/// BEP 9 message types carried inside BEP 10 Extended messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UtMetadataMessage {
    /// msg_type=0: request a metadata piece.
    Request { piece: u32 },
    /// msg_type=1: metadata piece data. The `data` bytes are appended after the bencoded dict.
    Data {
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    /// msg_type=2: reject a metadata piece request.
    Reject { piece: u32 },
}

impl ExtensionMessage for UtMetadataMessage {
    const NAME: &'static str = "ut_metadata";

    /// Encode to bytes for transmission as an Extended message payload.
    ///
    /// For `Data` messages, the metadata bytes are appended after the bencoded dictionary
    /// (they are part of the message but not part of the dictionary).
    fn encode(&self) -> Vec<u8> {
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        match self {
            UtMetadataMessage::Request { piece } => {
                dict.insert(b"msg_type".to_vec(), Value::Int(0));
                dict.insert(b"piece".to_vec(), Value::Int(*piece as i64));
                serde_bencode::to_bytes(&Value::Dict(dict))
                    .expect("bencode encoding should not fail")
            }
            UtMetadataMessage::Data {
                piece,
                total_size,
                data,
            } => {
                dict.insert(b"msg_type".to_vec(), Value::Int(1));
                dict.insert(b"piece".to_vec(), Value::Int(*piece as i64));
                dict.insert(b"total_size".to_vec(), Value::Int(*total_size as i64));
                let mut encoded = serde_bencode::to_bytes(&Value::Dict(dict))
                    .expect("bencode encoding should not fail");
                encoded.extend_from_slice(data);
                encoded
            }
            UtMetadataMessage::Reject { piece } => {
                dict.insert(b"msg_type".to_vec(), Value::Int(2));
                dict.insert(b"piece".to_vec(), Value::Int(*piece as i64));
                serde_bencode::to_bytes(&Value::Dict(dict))
                    .expect("bencode encoding should not fail")
            }
        }
    }
}

/// The complete info dictionary shared with this peer, or none until it is available.
#[derive(Default)]
pub struct MetadataSource(Option<Arc<Vec<u8>>>);

impl MetadataSource {
    pub fn new(metadata: Option<Arc<Vec<u8>>>) -> Self {
        Self(metadata)
    }

    pub fn size(&self) -> Option<u64> {
        self.0.as_ref().map(|bytes| bytes.len() as u64)
    }

    fn piece(&self, piece: u32) -> Option<&[u8]> {
        let metadata = self.0.as_ref()?;
        let start = (piece as usize).checked_mul(METADATA_PIECE_SIZE)?;
        let remaining = metadata.get(start..)?;
        if remaining.is_empty() {
            return None;
        }
        Some(&remaining[..remaining.len().min(METADATA_PIECE_SIZE)])
    }

    pub fn response(&self, piece: u32) -> UtMetadataMessage {
        match (self.piece(piece), self.size()) {
            (Some(data), Some(total_size)) => UtMetadataMessage::Data {
                piece,
                total_size,
                data: data.to_vec(),
            },
            _ => UtMetadataMessage::Reject { piece },
        }
    }
}

impl UtMetadataMessage {
    /// Decode from bytes received as an Extended message payload.
    ///
    /// For `Data` messages, any bytes after the bencoded dictionary are the metadata piece data.
    pub fn decode(payload: &[u8]) -> Result<Self, MetadataDecodeError> {
        // We need to find where the bencoded dict ends and the raw data begins.
        // Strategy: decode the bencode, track the consumed length.
        let dict_end = find_bencode_dict_end(payload)?;
        let dict_bytes = &payload[..dict_end];
        let trailing = &payload[dict_end..];

        let value: Value = serde_bencode::from_bytes(dict_bytes)
            .map_err(|_| MetadataDecodeError::InvalidBencode)?;

        let dict = match value {
            Value::Dict(d) => d,
            _ => return Err(MetadataDecodeError::NotADict),
        };

        let msg_type = dict
            .get(&b"msg_type".to_vec())
            .and_then(|v| {
                if let Value::Int(i) = v {
                    Some(*i)
                } else {
                    None
                }
            })
            .ok_or(MetadataDecodeError::MissingMsgType)?;

        let piece = dict
            .get(&b"piece".to_vec())
            .and_then(|v| {
                if let Value::Int(i) = v {
                    Some(*i as u32)
                } else {
                    None
                }
            })
            .ok_or(MetadataDecodeError::MissingPiece)?;

        match msg_type {
            0 => Ok(UtMetadataMessage::Request { piece }),
            1 => {
                let total_size = dict
                    .get(&b"total_size".to_vec())
                    .and_then(|v| {
                        if let Value::Int(i) = v {
                            Some(*i as u64)
                        } else {
                            None
                        }
                    })
                    .ok_or(MetadataDecodeError::MissingTotalSize)?;
                Ok(UtMetadataMessage::Data {
                    piece,
                    total_size,
                    data: trailing.to_vec(),
                })
            }
            2 => Ok(UtMetadataMessage::Reject { piece }),
            _ => Err(MetadataDecodeError::UnknownMsgType(msg_type)),
        }
    }
}

/// Find the end offset of a bencoded dictionary in a byte slice.
///
/// BEP 9 Data messages append raw metadata bytes after the bencoded dict,
/// so we need to find exactly where the dict ends. A bencoded dict starts
/// with 'd' and ends with 'e', but we must handle nested structures.
fn find_bencode_dict_end(data: &[u8]) -> Result<usize, MetadataDecodeError> {
    if data.is_empty() || data[0] != b'd' {
        return Err(MetadataDecodeError::InvalidBencode);
    }
    let mut pos = 1; // skip opening 'd'
    let mut depth = 1u32;

    while pos < data.len() && depth > 0 {
        match data[pos] {
            b'd' | b'l' => {
                depth += 1;
                pos += 1;
            }
            b'e' => {
                depth -= 1;
                pos += 1;
            }
            b'i' => {
                // Integer: i<digits>e
                pos += 1;
                while pos < data.len() && data[pos] != b'e' {
                    pos += 1;
                }
                if pos < data.len() {
                    pos += 1; // skip 'e'
                }
            }
            b'0'..=b'9' => {
                // String: <length>:<data>
                let start = pos;
                while pos < data.len() && data[pos] != b':' {
                    pos += 1;
                }
                if pos >= data.len() {
                    return Err(MetadataDecodeError::InvalidBencode);
                }
                let len_str = std::str::from_utf8(&data[start..pos])
                    .map_err(|_| MetadataDecodeError::InvalidBencode)?;
                let len: usize = len_str
                    .parse()
                    .map_err(|_| MetadataDecodeError::InvalidBencode)?;
                pos += 1; // skip ':'
                pos += len; // skip string data
            }
            _ => {
                return Err(MetadataDecodeError::InvalidBencode);
            }
        }
    }

    if depth != 0 {
        return Err(MetadataDecodeError::InvalidBencode);
    }
    Ok(pos)
}

#[derive(Debug)]
pub enum MetadataDecodeError {
    InvalidBencode,
    NotADict,
    MissingMsgType,
    MissingPiece,
    MissingTotalSize,
    UnknownMsgType(i64),
}

impl std::fmt::Display for MetadataDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MetadataDecodeError::InvalidBencode => write!(f, "invalid bencode"),
            MetadataDecodeError::NotADict => write!(f, "ut_metadata message is not a dictionary"),
            MetadataDecodeError::MissingMsgType => write!(f, "missing msg_type"),
            MetadataDecodeError::MissingPiece => write!(f, "missing piece"),
            MetadataDecodeError::MissingTotalSize => {
                write!(f, "missing total_size in data message")
            }
            MetadataDecodeError::UnknownMsgType(t) => write!(f, "unknown msg_type: {t}"),
        }
    }
}

impl std::error::Error for MetadataDecodeError {}

// ── CQRS state machine for metadata download ──

/// Events that feed into the MetadataDownload state machine.
#[derive(Debug, Clone)]
pub enum MetadataEvent {
    /// A peer reported their metadata_size in their extension handshake.
    PeerHasMetadata {
        peer_id: [u8; 20],
        metadata_size: u64,
    },
    /// A peer sent us a metadata piece.
    PieceReceived {
        peer_id: [u8; 20],
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    /// A peer rejected our metadata piece request.
    PieceRejected { peer_id: [u8; 20], piece: u32 },
    /// A request timed out.
    RequestTimedOut { piece: u32 },
    /// A peer disconnected.
    PeerDisconnected { peer_id: [u8; 20] },
}

/// Actions produced by the MetadataDownload state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataAction {
    /// Send a metadata request to a specific peer.
    SendRequest { peer_id: [u8; 20], piece: u32 },
    /// The metadata has been fully assembled and verified.
    MetadataComplete { metadata: Vec<u8> },
    /// The assembled metadata failed info-hash verification.
    VerificationFailed,
}

/// CQRS state machine for downloading torrent metadata from peers via BEP 9.
///
/// Tracks which pieces we have, which are in-flight, and which peers are available.
/// Apply events to advance state, collect actions to execute.
#[derive(Debug)]
pub struct MetadataDownload {
    info_hash: [u8; 20],
    /// Total metadata size (learned from peers).
    metadata_size: Option<u64>,
    /// Number of pieces (computed from metadata_size).
    num_pieces: Option<u32>,
    /// Assembled metadata pieces (piece_index → data).
    pieces: HashMap<u32, Vec<u8>>,
    /// Pieces currently requested from a peer (piece_index → peer_id).
    in_flight: HashMap<u32, [u8; 20]>,
    /// Peers that have the complete metadata.
    available_peers: Vec<[u8; 20]>,
    /// Whether download is complete.
    complete: bool,
}

impl MetadataDownload {
    /// Create a new metadata download for the given info_hash.
    pub fn new(info_hash: [u8; 20]) -> Self {
        Self {
            info_hash,
            metadata_size: None,
            num_pieces: None,
            pieces: HashMap::new(),
            in_flight: HashMap::new(),
            available_peers: Vec::new(),
            complete: false,
        }
    }

    /// Apply an event and return any resulting actions.
    pub fn apply(&mut self, event: MetadataEvent) -> Vec<MetadataAction> {
        if self.complete {
            return Vec::new();
        }

        match event {
            MetadataEvent::PeerHasMetadata {
                peer_id,
                metadata_size,
            } => {
                if !self.available_peers.contains(&peer_id) {
                    self.available_peers.push(peer_id);
                }
                self.set_metadata_size(metadata_size);
                self.schedule_requests()
            }
            MetadataEvent::PieceReceived {
                peer_id: _,
                piece,
                total_size,
                data,
            } => {
                self.in_flight.remove(&piece);
                self.set_metadata_size(total_size);

                // Validate piece size
                if let Some(num_pieces) = self.num_pieces {
                    let expected_size = if piece == num_pieces - 1 {
                        // Last piece may be smaller
                        let remainder = self.metadata_size.unwrap() as usize % METADATA_PIECE_SIZE;
                        if remainder == 0 {
                            METADATA_PIECE_SIZE
                        } else {
                            remainder
                        }
                    } else {
                        METADATA_PIECE_SIZE
                    };
                    if data.len() != expected_size {
                        // Bad piece size — re-request
                        return self.schedule_requests();
                    }
                }

                self.pieces.insert(piece, data);
                self.try_assemble()
            }
            MetadataEvent::PieceRejected { peer_id: _, piece } => {
                self.in_flight.remove(&piece);
                self.schedule_requests()
            }
            MetadataEvent::RequestTimedOut { piece } => {
                self.in_flight.remove(&piece);
                self.schedule_requests()
            }
            MetadataEvent::PeerDisconnected { peer_id } => {
                self.available_peers.retain(|p| p != &peer_id);
                // Re-schedule any pieces that were in-flight to this peer
                let orphaned: Vec<u32> = self
                    .in_flight
                    .iter()
                    .filter(|(_, p)| *p == &peer_id)
                    .map(|(&piece, _)| piece)
                    .collect();
                for piece in orphaned {
                    self.in_flight.remove(&piece);
                }
                self.schedule_requests()
            }
        }
    }

    // ── Queries ──

    /// Whether the metadata download is complete.
    pub fn is_complete(&self) -> bool {
        self.complete
    }

    /// The known metadata size, if any peer has reported it.
    pub fn metadata_size(&self) -> Option<u64> {
        self.metadata_size
    }

    /// Number of pieces needed.
    pub fn num_pieces(&self) -> Option<u32> {
        self.num_pieces
    }

    /// Number of pieces received so far.
    pub fn pieces_received(&self) -> usize {
        self.pieces.len()
    }

    /// Whether we have any available peers.
    pub fn has_peers(&self) -> bool {
        !self.available_peers.is_empty()
    }

    // ── Internal ──

    fn set_metadata_size(&mut self, size: u64) {
        if self.metadata_size.is_some() {
            return; // already set
        }
        self.metadata_size = Some(size);
        self.num_pieces = Some(metadata_num_pieces(size));
    }

    fn schedule_requests(&mut self) -> Vec<MetadataAction> {
        let mut actions = Vec::new();
        let num_pieces = match self.num_pieces {
            Some(n) => n,
            None => return actions,
        };

        if self.available_peers.is_empty() {
            return actions;
        }

        // Round-robin peer selection
        let mut peer_idx = 0;
        for piece in 0..num_pieces {
            if self.pieces.contains_key(&piece) || self.in_flight.contains_key(&piece) {
                continue;
            }
            if self.available_peers.is_empty() {
                break;
            }
            let peer_id = self.available_peers[peer_idx % self.available_peers.len()];
            self.in_flight.insert(piece, peer_id);
            actions.push(MetadataAction::SendRequest { peer_id, piece });
            peer_idx += 1;
        }

        actions
    }

    fn try_assemble(&mut self) -> Vec<MetadataAction> {
        let num_pieces = match self.num_pieces {
            Some(n) => n,
            None => return self.schedule_requests(),
        };

        // Check if all pieces are received
        if self.pieces.len() != num_pieces as usize {
            return self.schedule_requests();
        }

        // Assemble
        let metadata_size = self.metadata_size.unwrap() as usize;
        let mut metadata = Vec::with_capacity(metadata_size);
        for piece in 0..num_pieces {
            if let Some(data) = self.pieces.get(&piece) {
                metadata.extend_from_slice(data);
            } else {
                return self.schedule_requests();
            }
        }

        let info = InfoDictionary::from_bytes(metadata);
        if info.matches(&self.info_hash) {
            self.complete = true;
            vec![MetadataAction::MetadataComplete {
                metadata: info.into_bytes(),
            }]
        } else {
            // Verification failed — discard and retry
            self.pieces.clear();
            let mut actions = vec![MetadataAction::VerificationFailed];
            actions.extend(self.schedule_requests());
            actions
        }
    }
}

/// Compute the number of metadata pieces for a given metadata size.
fn metadata_num_pieces(metadata_size: u64) -> u32 {
    ((metadata_size as usize + METADATA_PIECE_SIZE - 1) / METADATA_PIECE_SIZE) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Message encode/decode tests ──

    #[test]
    fn encode_decode_request() {
        let msg = UtMetadataMessage::Request { piece: 0 };
        let encoded = msg.encode();
        let decoded = UtMetadataMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, UtMetadataMessage::Request { piece: 0 });
    }

    #[test]
    fn encode_decode_request_nonzero_piece() {
        let msg = UtMetadataMessage::Request { piece: 5 };
        let encoded = msg.encode();
        let decoded = UtMetadataMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, UtMetadataMessage::Request { piece: 5 });
    }

    #[test]
    fn encode_decode_data() {
        let data = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03];
        let msg = UtMetadataMessage::Data {
            piece: 0,
            total_size: 3425,
            data: data.clone(),
        };
        let encoded = msg.encode();
        let decoded = UtMetadataMessage::decode(&encoded).unwrap();
        assert_eq!(
            decoded,
            UtMetadataMessage::Data {
                piece: 0,
                total_size: 3425,
                data,
            }
        );
    }

    #[test]
    fn encode_decode_reject() {
        let msg = UtMetadataMessage::Reject { piece: 2 };
        let encoded = msg.encode();
        let decoded = UtMetadataMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, UtMetadataMessage::Reject { piece: 2 });
    }

    #[test]
    fn decode_spec_example_request() {
        // BEP 9: d8:msg_typei0e5:piecei0ee
        let bytes = b"d8:msg_typei0e5:piecei0ee";
        let msg = UtMetadataMessage::decode(bytes).unwrap();
        assert_eq!(msg, UtMetadataMessage::Request { piece: 0 });
    }

    #[test]
    fn decode_spec_example_data_with_trailing() {
        // BEP 9: d8:msg_typei1e5:piecei0e10:total_sizei34256eexxxxxxxx...
        let dict = b"d8:msg_typei1e5:piecei0e10:total_sizei34256ee";
        let metadata_bytes = b"METADATA_PIECE_DATA_HERE";
        let mut payload = dict.to_vec();
        payload.extend_from_slice(metadata_bytes);

        let msg = UtMetadataMessage::decode(&payload).unwrap();
        assert_eq!(
            msg,
            UtMetadataMessage::Data {
                piece: 0,
                total_size: 34256,
                data: metadata_bytes.to_vec(),
            }
        );
    }

    #[test]
    fn decode_spec_example_reject() {
        // BEP 9: d8:msg_typei2e5:piecei0ee
        let bytes = b"d8:msg_typei2e5:piecei0ee";
        let msg = UtMetadataMessage::decode(bytes).unwrap();
        assert_eq!(msg, UtMetadataMessage::Reject { piece: 0 });
    }

    #[test]
    fn data_message_trailing_bytes_preserved() {
        // Ensure arbitrary binary data after the dict is captured
        let dict_bytes = b"d8:msg_typei1e5:piecei3e10:total_sizei99999ee";
        let binary_data: Vec<u8> = (0..256).map(|i| i as u8).collect();
        let mut payload = dict_bytes.to_vec();
        payload.extend_from_slice(&binary_data);

        let msg = UtMetadataMessage::decode(&payload).unwrap();
        match msg {
            UtMetadataMessage::Data {
                piece,
                total_size,
                data,
            } => {
                assert_eq!(piece, 3);
                assert_eq!(total_size, 99999);
                assert_eq!(data, binary_data);
            }
            other => panic!("expected Data, got {:?}", other),
        }
    }

    #[test]
    fn decode_missing_msg_type_errors() {
        let bytes = b"d5:piecei0ee";
        let result = UtMetadataMessage::decode(bytes);
        assert!(result.is_err());
    }

    #[test]
    fn decode_missing_piece_errors() {
        let bytes = b"d8:msg_typei0ee";
        let result = UtMetadataMessage::decode(bytes);
        assert!(result.is_err());
    }

    #[test]
    fn decode_unknown_msg_type_errors() {
        let bytes = b"d8:msg_typei99e5:piecei0ee";
        let result = UtMetadataMessage::decode(bytes);
        assert!(matches!(
            result.unwrap_err(),
            MetadataDecodeError::UnknownMsgType(99)
        ));
    }

    #[test]
    fn data_roundtrip_preserves_exact_bytes() {
        let original_data: Vec<u8> = (0..METADATA_PIECE_SIZE).map(|i| (i % 256) as u8).collect();
        let msg = UtMetadataMessage::Data {
            piece: 0,
            total_size: METADATA_PIECE_SIZE as u64,
            data: original_data.clone(),
        };
        let encoded = msg.encode();
        let decoded = UtMetadataMessage::decode(&encoded).unwrap();
        match decoded {
            UtMetadataMessage::Data { data, .. } => assert_eq!(data, original_data),
            _ => panic!("expected Data"),
        }
    }

    #[test]
    fn find_dict_end_simple() {
        let data = b"d8:msg_typei0e5:piecei0eeEXTRA";
        let end = find_bencode_dict_end(data).unwrap();
        assert_eq!(&data[..end], b"d8:msg_typei0e5:piecei0ee");
        assert_eq!(&data[end..], b"EXTRA");
    }

    #[test]
    fn find_dict_end_nested() {
        let data = b"d4:infod4:name5:helloee";
        let end = find_bencode_dict_end(data).unwrap();
        assert_eq!(end, data.len());
    }

    #[test]
    fn find_dict_end_with_list() {
        let data = b"d4:listl5:helloeeTRAILING";
        let end = find_bencode_dict_end(data).unwrap();
        assert_eq!(&data[end..], b"TRAILING");
    }

    // ── Metadata piece helper tests ──

    #[test]
    fn metadata_num_pieces_exact() {
        assert_eq!(metadata_num_pieces(METADATA_PIECE_SIZE as u64), 1);
        assert_eq!(metadata_num_pieces(METADATA_PIECE_SIZE as u64 * 3), 3);
    }

    #[test]
    fn metadata_num_pieces_remainder() {
        assert_eq!(metadata_num_pieces(1), 1);
        assert_eq!(metadata_num_pieces(METADATA_PIECE_SIZE as u64 + 1), 2);
        assert_eq!(metadata_num_pieces(METADATA_PIECE_SIZE as u64 * 2 + 100), 3);
    }

    #[test]
    fn metadata_piece_data_single_piece() {
        let metadata = vec![0xAB; 1000];
        let source = MetadataSource::new(Some(Arc::new(metadata.clone())));
        let piece = source.piece(0).unwrap();
        assert_eq!(piece, &metadata[..]);
    }

    #[test]
    fn metadata_piece_data_multi_piece() {
        let size = METADATA_PIECE_SIZE * 2 + 100;
        let metadata: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();
        let source = MetadataSource::new(Some(Arc::new(metadata)));
        let p0 = source.piece(0).unwrap();
        assert_eq!(p0.len(), METADATA_PIECE_SIZE);
        let p1 = source.piece(1).unwrap();
        assert_eq!(p1.len(), METADATA_PIECE_SIZE);
        let p2 = source.piece(2).unwrap();
        assert_eq!(p2.len(), 100);
        assert!(source.piece(3).is_none());
    }

    // ── MetadataDownload state machine tests ──

    fn make_info_hash(metadata: &[u8]) -> [u8; 20] {
        use sha1::{Digest, Sha1};
        Sha1::digest(metadata).into()
    }

    fn peer(n: u8) -> [u8; 20] {
        let mut id = [0u8; 20];
        id[0] = n;
        id
    }

    #[test]
    fn download_single_piece_metadata() {
        let metadata = vec![0xAB; 500];
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        // Peer announces metadata
        let actions = dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: 500,
        });
        assert_eq!(actions.len(), 1);
        assert_eq!(
            actions[0],
            MetadataAction::SendRequest {
                peer_id: peer(1),
                piece: 0,
            }
        );
        assert_eq!(dl.num_pieces(), Some(1));

        // Receive piece
        let actions = dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 0,
            total_size: 500,
            data: metadata.clone(),
        });
        assert_eq!(actions.len(), 1);
        assert_eq!(
            actions[0],
            MetadataAction::MetadataComplete {
                metadata: metadata.clone(),
            }
        );
        assert!(dl.is_complete());
    }

    #[test]
    fn download_multi_piece_metadata() {
        let metadata: Vec<u8> = (0..METADATA_PIECE_SIZE * 2 + 100)
            .map(|i| (i % 256) as u8)
            .collect();
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        let actions = dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: metadata.len() as u64,
        });
        // Should request all 3 pieces
        assert_eq!(actions.len(), 3);
        assert_eq!(dl.num_pieces(), Some(3));

        // Deliver pieces out of order
        let p1_data = metadata[METADATA_PIECE_SIZE..METADATA_PIECE_SIZE * 2].to_vec();
        let actions = dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 1,
            total_size: metadata.len() as u64,
            data: p1_data,
        });
        assert!(actions.is_empty()); // not complete yet

        let p0_data = metadata[..METADATA_PIECE_SIZE].to_vec();
        let actions = dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 0,
            total_size: metadata.len() as u64,
            data: p0_data,
        });
        assert!(actions.is_empty()); // still not complete

        let p2_data = metadata[METADATA_PIECE_SIZE * 2..].to_vec();
        let actions = dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 2,
            total_size: metadata.len() as u64,
            data: p2_data,
        });
        assert_eq!(actions.len(), 1);
        assert_eq!(
            actions[0],
            MetadataAction::MetadataComplete {
                metadata: metadata.clone(),
            }
        );
    }

    #[test]
    fn download_verification_failure_retries() {
        let metadata = vec![0xAB; 500];
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: 500,
        });

        // Deliver bad data
        let bad_data = vec![0xFF; 500];
        let actions = dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 0,
            total_size: 500,
            data: bad_data,
        });
        assert!(actions.contains(&MetadataAction::VerificationFailed));
        // Should re-request
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, MetadataAction::SendRequest { piece: 0, .. }))
        );
        assert!(!dl.is_complete());
        assert_eq!(dl.pieces_received(), 0);
    }

    #[test]
    fn download_reject_reschedules() {
        let metadata = vec![0xAB; 500];
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: 500,
        });

        // Peer rejects
        let actions = dl.apply(MetadataEvent::PieceRejected {
            peer_id: peer(1),
            piece: 0,
        });
        // Should retry
        assert_eq!(actions.len(), 1);
        assert_eq!(
            actions[0],
            MetadataAction::SendRequest {
                peer_id: peer(1),
                piece: 0,
            }
        );
    }

    #[test]
    fn download_timeout_reschedules() {
        let metadata = vec![0xAB; 500];
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: 500,
        });

        let actions = dl.apply(MetadataEvent::RequestTimedOut { piece: 0 });
        assert_eq!(actions.len(), 1);
        assert!(matches!(
            actions[0],
            MetadataAction::SendRequest { piece: 0, .. }
        ));
    }

    #[test]
    fn download_peer_disconnect_reschedules_to_other_peer() {
        let metadata = vec![0xAB; 500];
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        // Two peers
        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: 500,
        });
        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(2),
            metadata_size: 500,
        });

        // Peer 1 disconnects (piece was in-flight to peer 1)
        let actions = dl.apply(MetadataEvent::PeerDisconnected { peer_id: peer(1) });
        // Should reschedule to peer 2
        assert!(actions.iter().any(|a| matches!(
            a,
            MetadataAction::SendRequest { peer_id, piece: 0 } if *peer_id == peer(2)
        )));
    }

    #[test]
    fn download_multi_peer_distribution() {
        let metadata: Vec<u8> = (0..METADATA_PIECE_SIZE * 3)
            .map(|i| (i % 256) as u8)
            .collect();
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: metadata.len() as u64,
        });
        // Adding a second peer should try to spread requests
        let actions = dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(2),
            metadata_size: metadata.len() as u64,
        });
        // Pieces 0,1,2 were already requested from peer(1), so no new requests
        // (they're in_flight)
        assert!(actions.is_empty());
    }

    #[test]
    fn download_ignores_events_after_complete() {
        let metadata = vec![0xAB; 500];
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: 500,
        });

        dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 0,
            total_size: 500,
            data: metadata.clone(),
        });
        assert!(dl.is_complete());

        // Further events should be no-ops
        let actions = dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(2),
            metadata_size: 500,
        });
        assert!(actions.is_empty());
    }

    #[test]
    fn download_no_peers_no_actions() {
        let dl = MetadataDownload::new([0u8; 20]);
        assert!(!dl.has_peers());
        assert!(dl.metadata_size().is_none());
    }

    #[test]
    fn download_exact_piece_boundary() {
        // Metadata size is exactly 2 * METADATA_PIECE_SIZE
        let metadata: Vec<u8> = (0..METADATA_PIECE_SIZE * 2)
            .map(|i| (i % 256) as u8)
            .collect();
        let info_hash = make_info_hash(&metadata);
        let mut dl = MetadataDownload::new(info_hash);

        dl.apply(MetadataEvent::PeerHasMetadata {
            peer_id: peer(1),
            metadata_size: metadata.len() as u64,
        });
        assert_eq!(dl.num_pieces(), Some(2));

        dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 0,
            total_size: metadata.len() as u64,
            data: metadata[..METADATA_PIECE_SIZE].to_vec(),
        });

        let actions = dl.apply(MetadataEvent::PieceReceived {
            peer_id: peer(1),
            piece: 1,
            total_size: metadata.len() as u64,
            data: metadata[METADATA_PIECE_SIZE..].to_vec(),
        });
        assert!(dl.is_complete());
        assert_eq!(
            actions[0],
            MetadataAction::MetadataComplete {
                metadata: metadata.clone(),
            }
        );
    }
}
