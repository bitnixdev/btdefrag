pub mod file_attributes;
pub mod info_dict;
pub mod merkle;
pub mod metadata;
pub mod piece_map;
pub mod v2;

use merkle::MerkleVerifier;

/// Version-aware piece verification data.
pub enum PieceVerification {
    /// V1: flat SHA-1 hashes indexed by piece number.
    V1 { piece_hashes: Vec<[u8; 20]> },
    /// V2: per-file MerkleVerifier keyed by file_index.
    V2 { verifiers: Vec<(i32, MerkleVerifier)> },
}
