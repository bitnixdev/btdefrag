//! BEP 9 transfers exactly the encoded info dictionary in 16 KiB pieces.

mod download;
pub mod info_dict;
mod magnet;

pub use download::{MetadataAction, MetadataDownload, MetadataEvent};
pub use magnet::{Magnet, PeerHints};

use crate::bep::{bep_0003::bencode::Bencoded, bep_0010::ExtensionMessage};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::ops::Range;
use std::sync::Arc;

pub const METADATA_PIECE_SIZE: usize = 16 * 1024;

/// The wire handshake carries only twenty bytes. A v2 magnet authenticates all
/// thirty-two bytes, and a hybrid magnet commits to both hashes of the same bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataIdentity {
    V1([u8; 20]),
    V2([u8; 32]),
    Hybrid { v1: [u8; 20], v2: [u8; 32] },
}

impl MetadataIdentity {
    pub fn wire_hash(self) -> [u8; 20] {
        match self {
            Self::V1(v1) | Self::Hybrid { v1, .. } => v1,
            Self::V2(v2) => *v2.first_chunk().unwrap(),
        }
    }

    /// Also search the alternate swarm before using untrusted discovery hints.
    pub fn alternate(self) -> Option<[u8; 20]> {
        match self {
            Self::Hybrid { v2, .. } => Some(*v2.first_chunk().unwrap()),
            _ => None,
        }
    }

    /// Check the exact encoded dictionary. Layout validation (files, roots and
    /// piece layers) belongs to the torrent parser after metadata acquisition.
    pub fn verify(self, info: &[u8]) -> bool {
        let Some(actual) = Self::from_info(info) else {
            return false;
        };
        match (self, actual) {
            (Self::V1(expected), Self::Hybrid { v1, .. }) => expected == v1,
            (Self::V2(expected), Self::Hybrid { v2, .. }) => expected == v2,
            _ => self == actual,
        }
    }

    fn from_info(info: &[u8]) -> Option<Self> {
        let encoded = Bencoded::new(info);
        encoded.validate_canonical().ok()?;
        match encoded.dictionary_value(b"meta version").ok()? {
            None => Some(Self::V1(Sha1::digest(info).into())),
            Some(b"i2e") => {
                let v2 = Sha256::digest(info).into();
                if encoded.dictionary_value(b"pieces").ok()?.is_some() {
                    Some(Self::Hybrid {
                        v1: Sha1::digest(info).into(),
                        v2,
                    })
                } else {
                    Some(Self::V2(v2))
                }
            }
            _ => None,
        }
    }

    pub(crate) fn accepts_wire_hash(self, expected: [u8; 20]) -> bool {
        self.wire_hash() == expected
            || matches!(self, Self::Hybrid{ v2, .. } if Self::V2(v2).wire_hash() == expected)
    }
}

/// The total size determines every block range, including a full-size last piece.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MetadataSize(usize);

impl MetadataSize {
    fn range(self, piece: u32) -> Option<Range<usize>> {
        let start = (piece as usize).checked_mul(METADATA_PIECE_SIZE)?;
        (start < self.0).then(|| start..start.saturating_add(METADATA_PIECE_SIZE).min(self.0))
    }

    fn pieces(self) -> u32 {
        self.0.div_ceil(METADATA_PIECE_SIZE) as u32
    }
}

impl TryFrom<u64> for MetadataSize {
    type Error = MetadataDecodeError;

    fn try_from(bytes: u64) -> Result<Self, Self::Error> {
        // Local acquisition limit. Never allocate from the handshake alone.
        if !(1..=16 * 1024 * 1024).contains(&bytes) {
            return Err(MetadataDecodeError::InvalidSize);
        }
        Ok(Self(bytes as usize))
    }
}

/// One verified dictionary shared by every peer of a seeding swarm.
/// Missing or inconsistent database records can only produce rejects.
#[derive(Default, Clone)]
pub struct MetadataSource(Option<Arc<Vec<u8>>>);

impl MetadataSource {
    pub fn verified(expected: [u8; 20], metadata: Option<Arc<Vec<u8>>>) -> Self {
        Self(metadata.filter(|bytes| {
            MetadataIdentity::from_info(bytes)
                .is_some_and(|identity| identity.accepts_wire_hash(expected))
        }))
    }

    pub fn size(&self) -> Option<u64> {
        self.0.as_ref().map(|bytes| bytes.len() as u64)
    }

    pub fn response(&self, piece: u32) -> UtMetadataMessage {
        if let Some(bytes) = &self.0
            && let Some(range) = MetadataSize(bytes.len()).range(piece)
        {
            return UtMetadataMessage::Data {
                piece,
                total_size: bytes.len() as u64,
                data: bytes[range].to_vec(),
            };
        }
        UtMetadataMessage::Reject { piece }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UtMetadataMessage {
    Request {
        piece: u32,
    },
    Data {
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    Reject {
        piece: u32,
    },
}

impl ExtensionMessage for UtMetadataMessage {
    const NAME: &'static str = "ut_metadata";

    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Request { piece } => format!("d8:msg_typei0e5:piecei{piece}ee").into_bytes(),
            Self::Reject { piece } => format!("d8:msg_typei2e5:piecei{piece}ee").into_bytes(),
            Self::Data {
                piece,
                total_size,
                data,
            } => {
                let mut payload =
                    format!("d8:msg_typei1e5:piecei{piece}e10:total_sizei{total_size}ee")
                        .into_bytes();
                payload.extend_from_slice(data);
                payload
            }
        }
    }
}

impl UtMetadataMessage {
    /// Read one bounded bencoded header. Raw bytes belong only to a data message.
    pub fn decode(payload: &[u8]) -> Result<Self, MetadataDecodeError> {
        use MetadataDecodeError::*;
        let end = Bencoded::new(payload)
            .value_len()
            .map_err(|_| InvalidBencode)?;
        let (header, body) = payload.split_at(end);
        let integer = |key| {
            let raw = Bencoded::new(header)
                .dictionary_value(key)
                .map_err(|_| InvalidBencode)?
                .ok_or(MissingInteger)?;
            let [b'i', digits @ .., b'e'] = raw else {
                return Err(MissingInteger);
            };
            std::str::from_utf8(digits)
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(MissingInteger)
        };
        let kind = integer(b"msg_type")?;
        if !matches!(kind, 0..=2) {
            return Err(UnknownMsgType(kind));
        }
        let piece = u32::try_from(integer(b"piece")?).map_err(|_| InvalidPiece)?;
        match kind {
            0 if body.is_empty() => Ok(Self::Request { piece }),
            2 if body.is_empty() => Ok(Self::Reject { piece }),
            1 => {
                let total_size = u64::try_from(integer(b"total_size")?).map_err(|_| InvalidSize)?;
                let range = MetadataSize::try_from(total_size)?
                    .range(piece)
                    .ok_or(InvalidPiece)?;
                if range.len() != body.len() {
                    return Err(InvalidPiece);
                }
                Ok(Self::Data {
                    piece,
                    total_size,
                    data: body.to_vec(),
                })
            }
            _ => Err(InvalidBencode),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum MetadataDecodeError {
    InvalidBencode,
    MissingInteger,
    InvalidPiece,
    InvalidSize,
    UnknownMsgType(i64),
}

impl std::fmt::Display for MetadataDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidBencode => f.write_str("invalid ut_metadata encoding"),
            Self::MissingInteger => f.write_str("missing or invalid ut_metadata integer"),
            Self::InvalidPiece => f.write_str("invalid metadata piece index or length"),
            Self::InvalidSize => f.write_str("unsupported metadata size"),
            Self::UnknownMsgType(t) => write!(f, "unknown ut_metadata message {t}"),
        }
    }
}

impl std::error::Error for MetadataDecodeError {}

#[cfg(test)]
mod tests;
