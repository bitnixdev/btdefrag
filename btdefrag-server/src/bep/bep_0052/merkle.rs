//! BEP 52 Merkle trees. Only leaf hashes outside the file are zero. A missing
//! subtree at any higher layer is the hash of two smaller missing subtrees.

use sha2::{Digest, Sha256};
use std::sync::Arc;

pub const BLOCK_SIZE: usize = 16 * 1024;
pub type Hash256 = [u8; 32];

/// File identity is independent of the piece size chosen by a torrent.
#[cfg(test)]
pub fn merkle_root(data: &[u8]) -> Hash256 {
    MerkleTree::from_data(data, data.len() as u64, data.len() as u64).root()
}

pub(super) trait MerkleNode {
    fn parent(&self, right: &Hash256) -> Hash256;
}

impl MerkleNode for Hash256 {
    fn parent(&self, right: &Hash256) -> Hash256 {
        Sha256::new()
            .chain_update(self)
            .chain_update(right)
            .finalize()
            .into()
    }
}

/// A complete binary subtree. The base may be the block layer or the
/// authenticated piece layer stored in metainfo.
#[derive(Debug)]
pub struct MerkleTree {
    base: u32,
    count: usize,
    levels: Vec<Vec<Hash256>>,
}

impl MerkleTree {
    pub(super) fn from_pieces(piece_length: u64, hashes: Vec<Hash256>) -> Self {
        let base = (piece_length / BLOCK_SIZE as u64).ilog2();
        Self::new(base, hashes, 1)
    }

    /// A file fitting in one piece has a tree only as tall as the file requires.
    /// A short final piece in a larger file must reach the normal piece layer.
    pub fn from_data(bytes: &[u8], piece_length: u64, file_size: u64) -> Self {
        let blocks = bytes
            .chunks(BLOCK_SIZE)
            .map(|b| Sha256::digest(b).into())
            .collect();
        let width = if file_size > piece_length {
            piece_length as usize / BLOCK_SIZE
        } else {
            1
        };
        Self::new(0, blocks, width)
    }

    fn new(base: u32, mut hashes: Vec<Hash256>, width: usize) -> Self {
        let count = hashes.len();
        let mut empty = [0; 32];
        for _ in 0..base {
            empty = empty.parent(&empty);
        }
        hashes.resize(count.next_power_of_two().max(width), empty);
        let mut levels = vec![hashes];
        while let Some(level) = levels.last().filter(|l| l.len() > 1) {
            let parents = level
                .chunks_exact(2)
                .map(|pair| pair[0].parent(&pair[1]))
                .collect();
            levels.push(parents);
        }
        Self {
            base,
            count,
            levels,
        }
    }

    pub fn root(&self) -> Hash256 {
        self.levels.last().unwrap()[0]
    }

    /// The serialized layer excludes all nodes entirely beyond the file.
    pub(super) fn unpadded(&self) -> &[Hash256] {
        &self.levels[0][..self.count]
    }

    pub(super) fn node(&self, layer: u32, index: usize) -> Option<Hash256> {
        self.levels
            .get(layer.checked_sub(self.base)? as usize)?
            .get(index)
            .copied()
    }

    pub(super) fn root_layer(&self) -> u32 {
        self.base + self.levels.len() as u32 - 1
    }

    pub(super) fn serves(&self, base: u32, index: u32) -> bool {
        self.base == base && (index as usize) < self.count
    }
}

/// Verification is a pure decision for the bytes read on this attempt.
/// Availability belongs to the swarm and is never cached here.
pub struct MerkleVerification {
    piece_length: u64,
    file_size: u64,
    tree: Option<Arc<MerkleTree>>,
}

impl MerkleVerification {
    pub(crate) fn from_layer(
        root: Hash256,
        piece_length: u64,
        file_size: u64,
        layer: Option<&[u8]>,
    ) -> Option<Self> {
        if file_size == 0 || piece_length == 0 {
            return None;
        }
        let count = file_size.div_ceil(piece_length);
        let tree = if count == 1 {
            None
        } else {
            let bytes = layer?;
            if bytes.len() % 32 != 0 {
                return None;
            }
            let hashes: Vec<Hash256> = bytes
                .chunks_exact(32)
                .map(|c| {
                    let mut h = [0u8; 32];
                    h.copy_from_slice(c);
                    h
                })
                .collect();
            Some(Arc::new(MerkleTree::from_pieces(piece_length, hashes)))
        };
        let verification = Self::new(root, piece_length, file_size, tree);
        verification.tree.is_some().then_some(verification)
    }

    pub(super) fn new(
        root: Hash256,
        piece_length: u64,
        file_size: u64,
        tree: Option<Arc<MerkleTree>>,
    ) -> Self {
        let count = file_size.div_ceil(piece_length);
        let tree = if count == 1 {
            Some(Arc::new(MerkleTree::from_pieces(piece_length, vec![root])))
        } else {
            tree.filter(|t| t.unpadded().len() as u64 == count && t.root() == root)
        };
        Self {
            piece_length,
            file_size,
            tree,
        }
    }

    pub fn verify_piece(&self, index: u32, data: &[u8]) -> bool {
        let Some(expected) = self
            .tree
            .as_ref()
            .and_then(|t| t.unpadded().get(index as usize))
        else {
            return false;
        };
        let length = self
            .piece_length
            .min(self.file_size - u64::from(index) * self.piece_length);
        data.len() as u64 == length
            && MerkleTree::from_data(data, self.piece_length, self.file_size).root() == *expected
    }

    /// A v1 hash includes explicit BEP 47 padding. A v2 hash ends at the last
    /// byte of file data, before those padding bytes.
    pub fn verify_hybrid_piece(&self, index: u32, data: &[u8], v1: [u8; 20]) -> bool {
        if index >= self.num_pieces() || data.len() as u64 > self.piece_length {
            return false;
        }
        let length = self
            .piece_length
            .min(self.file_size - u64::from(index) * self.piece_length);
        let Some((file, padding)) = data.split_at_checked(length as usize) else {
            return false;
        };
        (padding.is_empty()
            || data.len() as u64 == self.piece_length && padding.iter().all(|&b| b == 0))
            && crate::bep::bep_0003::piece::PieceHash::from(v1).matches(data)
            && self.verify_piece(index, file)
    }

    pub fn num_pieces(&self) -> u32 {
        self.file_size.div_ceil(self.piece_length) as u32
    }

    pub fn has_piece_hashes(&self) -> bool {
        self.tree.is_some()
    }

    /// Return the authenticated piece-layer hashes (one 32-byte Merkle root per piece).
    pub fn piece_hashes(&self) -> Option<&[Hash256]> {
        self.tree.as_ref().map(|t| t.unpadded())
    }
}

/// Compute the BEP 52 Merkle hash of a full all-zero piece of `piece_length` bytes
/// in O(log piece_length) time without allocating a piece buffer.
pub fn zero_piece_merkle_hash(piece_length: u64) -> Hash256 {
    let blocks = (piece_length / BLOCK_SIZE as u64).max(1);
    let levels = blocks.next_power_of_two().trailing_zeros();
    let mut hash: Hash256 = Sha256::digest([0u8; BLOCK_SIZE]).into();
    for _ in 0..levels {
        hash = hash.parent(&hash);
    }
    hash
}

/// Streaming BEP 52 Merkle root calculator over 16 KiB blocks in O(log N) memory.
pub struct StreamingMerkleRoot {
    pending: Vec<u8>,
    stack: Vec<Option<Hash256>>,
    blocks: u64,
}

impl StreamingMerkleRoot {
    pub fn new() -> Self {
        Self {
            pending: Vec::with_capacity(BLOCK_SIZE),
            stack: Vec::new(),
            blocks: 0,
        }
    }

    pub fn update(&mut self, mut bytes: &[u8]) {
        if !self.pending.is_empty() {
            let need = BLOCK_SIZE - self.pending.len();
            let take = bytes.len().min(need);
            self.pending.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.pending.len() == BLOCK_SIZE {
                let leaf: Hash256 = Sha256::digest(&self.pending).into();
                self.pending.clear();
                self.push_leaf(leaf);
            }
        }
        while bytes.len() >= BLOCK_SIZE {
            let (block, rest) = bytes.split_at(BLOCK_SIZE);
            let leaf: Hash256 = Sha256::digest(block).into();
            self.push_leaf(leaf);
            bytes = rest;
        }
        if !bytes.is_empty() {
            self.pending.extend_from_slice(bytes);
        }
    }

    /// Finalize the BEP 52 file `pieces root`. Returns `None` for empty (0-byte) files.
    pub fn finish(mut self) -> Option<Hash256> {
        if !self.pending.is_empty() {
            let leaf: Hash256 = Sha256::digest(&self.pending).into();
            self.pending.clear();
            self.push_leaf(leaf);
        }
        if self.blocks == 0 {
            return None;
        }
        if self.blocks == 1 {
            return self.stack.first().copied().flatten();
        }
        let target_level = self.blocks.next_power_of_two().trailing_zeros() as usize;
        let mut empty = [0u8; 32];
        let mut carry: Option<Hash256> = None;
        for level in 0..target_level {
            let left = self.stack.get_mut(level).and_then(Option::take);
            carry = match (left, carry) {
                (Some(l), Some(r)) => Some(l.parent(&r)),
                (Some(l), None) => Some(l.parent(&empty)),
                (None, Some(r)) => Some(r.parent(&empty)),
                (None, None) => None,
            };
            empty = empty.parent(&empty);
        }
        carry.or_else(|| self.stack.get(target_level).copied().flatten())
    }

    fn push_leaf(&mut self, mut hash: Hash256) {
        self.blocks += 1;
        let mut level = 0usize;
        while let Some(slot) = self.stack.get_mut(level) {
            if let Some(left) = slot.take() {
                hash = left.parent(&hash);
                level += 1;
            } else {
                *slot = Some(hash);
                return;
            }
        }
        self.stack.push(Some(hash));
    }
}

impl Default for StreamingMerkleRoot {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_file_uses_minimal_tree_and_only_absent_leaves_are_zero() {
        let data = vec![0x58; 2 * BLOCK_SIZE + 13];
        let full: Hash256 = Sha256::digest(&data[..BLOCK_SIZE]).into();
        let tail: Hash256 = Sha256::digest(&data[2 * BLOCK_SIZE..]).into();
        let left = full.parent(&full);
        let right = tail.parent(&[0; 32]);
        let tree = MerkleTree::from_data(&data, 1 << 20, data.len() as u64);
        assert_eq!(tree.root(), left.parent(&right));
        assert_eq!(tree.node(0, 3), Some([0; 32]));
        assert_eq!(tree.node(1, 1), Some(right));
        assert_eq!(tree.node(3, 0), None);
        let partial = MerkleTree::from_data(&data[2 * BLOCK_SIZE..], 32768, data.len() as u64);
        assert_eq!(partial.root(), right);
    }

    #[test]
    fn verification_requires_correct_piece_index_and_actual_byte_length() {
        let data = b"fragment";
        let root = Sha256::digest(data).into();
        let file = MerkleVerification::new(root, 65536, data.len() as u64, None);
        assert!(file.verify_piece(0, data));
        assert!(!file.verify_piece(0, b"fragmenT"));
        assert!(!file.verify_piece(1, data));
        let wrong_length = MerkleVerification::new(root, 65536, 9, None);
        assert!(!wrong_length.verify_piece(0, data));
    }

    #[test]
    fn hybrid_checks_both_hashes_and_never_substitutes_nonzero_padding() {
        let bytes = b"short file";
        let root = Sha256::digest(bytes).into();
        let file = MerkleVerification::new(root, BLOCK_SIZE as u64, bytes.len() as u64, None);
        let mut padded = bytes.to_vec();
        padded.resize(BLOCK_SIZE, 0);
        let v1 = sha1::Sha1::digest(&padded).into();
        assert!(file.verify_hybrid_piece(0, &padded, v1));
        assert!(!file.verify_hybrid_piece(0, &padded, [0; 20]));
        padded[BLOCK_SIZE - 1] = 1;
        assert!(!file.verify_hybrid_piece(0, &padded, sha1::Sha1::digest(&padded).into()));
        padded[BLOCK_SIZE - 1] = 0;
        padded[0] ^= 1;
        assert!(!file.verify_hybrid_piece(0, &padded, sha1::Sha1::digest(&padded).into()));
    }

    #[test]
    fn streaming_merkle_root_matches_reference_across_sizes_and_chunkings() {
        let mut empty = StreamingMerkleRoot::new();
        empty.update(&[]);
        assert_eq!(empty.finish(), None);

        let sizes = [
            1usize,
            13,
            BLOCK_SIZE - 1,
            BLOCK_SIZE,
            BLOCK_SIZE + 1,
            2 * BLOCK_SIZE,
            2 * BLOCK_SIZE + 7,
            3 * BLOCK_SIZE,
            4 * BLOCK_SIZE,
            5 * BLOCK_SIZE + 999,
            7 * BLOCK_SIZE + 1,
            8 * BLOCK_SIZE,
            9 * BLOCK_SIZE + 500,
        ];
        let chunk_sizes = [1usize, 7, 4096, BLOCK_SIZE - 1, BLOCK_SIZE, 64 * 1024];

        for size in sizes {
            let data: Vec<u8> = (0..size).map(|i| ((i * 37 + 11) % 251) as u8).collect();
            let expected = merkle_root(&data);
            for &chunk_size in &chunk_sizes {
                let mut streaming = StreamingMerkleRoot::new();
                for chunk in data.chunks(chunk_size) {
                    streaming.update(chunk);
                }
                assert_eq!(
                    streaming.finish(),
                    Some(expected),
                    "mismatch for size={size}, chunk_size={chunk_size}"
                );
            }
        }
    }
}
