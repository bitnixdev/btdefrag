// BEP 52 merkle tree computation.
//
// SHA-256 based merkle trees for v2 torrents. Leaf nodes are 16 KiB blocks.
// Trees are padded to power-of-2 with zero hashes.

use super::layout::PieceAlignment;
use sha2::{Digest, Sha256};

/// BEP 52: leaf block size is always 16 KiB.
pub const BLOCK_SIZE: usize = 16 * 1024;

/// A SHA-256 hash.
pub type Hash256 = [u8; 32];

/// The zero hash (32 zero bytes), used for padding merkle trees to power-of-2.
pub const ZERO_HASH: Hash256 = [0u8; 32];

/// Hash a single leaf block (data may be less than BLOCK_SIZE for the last block).
pub fn hash_leaf(data: &[u8]) -> Hash256 {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

/// Hash a pair of child nodes: SHA-256(left || right).
pub fn hash_pair(left: &Hash256, right: &Hash256) -> Hash256 {
    let mut hasher = Sha256::new();
    hasher.update(left);
    hasher.update(right);
    hasher.finalize().into()
}

/// Build a complete merkle tree from file data.
///
/// Returns layers from leaves (index 0) to root (last index).
/// The leaf layer contains hashes of 16 KiB blocks.
/// Each layer is padded to a power of 2 with ZERO_HASH.
/// Empty files return an empty vec.
pub fn build_merkle_tree(file_data: &[u8]) -> Vec<Vec<Hash256>> {
    if file_data.is_empty() {
        return Vec::new();
    }

    // Build leaf hashes
    let leaves: Vec<Hash256> = file_data.chunks(BLOCK_SIZE).map(hash_leaf).collect();

    build_merkle_tree_from_leaves(leaves)
}

/// Build a merkle tree from pre-computed leaf hashes.
/// Pads to power-of-2 with ZERO_HASH.
fn build_merkle_tree_from_leaves(leaves: Vec<Hash256>) -> Vec<Vec<Hash256>> {
    if leaves.is_empty() {
        return Vec::new();
    }

    // Pad to power of 2
    let padded_len = leaves.len().next_power_of_two();
    let mut layer = leaves;
    layer.resize(padded_len, ZERO_HASH);

    let mut layers = Vec::new();
    layers.push(layer.clone());

    // Build parent layers
    while layer.len() > 1 {
        let parent: Vec<Hash256> = layer
            .chunks(2)
            .map(|pair| hash_pair(&pair[0], &pair[1]))
            .collect();
        layers.push(parent.clone());
        layer = parent;
    }

    layers
}

/// Compute the merkle root of file data.
/// Returns ZERO_HASH for empty files.
pub fn merkle_root(file_data: &[u8]) -> Hash256 {
    if file_data.is_empty() {
        return ZERO_HASH;
    }
    let tree = build_merkle_tree(file_data);
    tree.last().unwrap()[0]
}

/// The shape of one file's Merkle tree at the torrent's piece granularity.
pub(super) struct PieceTree {
    num_pieces: u32,
    depth: u32,
}

impl PieceTree {
    pub(super) fn new(piece_length: u64, file_size: u64) -> Self {
        let num_pieces = PieceAlignment::new(piece_length).piece_count(file_size);
        // A file that fits in one piece uses its own root, even when the
        // configured piece size could hold a much taller tree.
        let depth = if num_pieces > 1 {
            piece_layer_depth(piece_length)
        } else {
            0
        };
        Self { num_pieces, depth }
    }

    pub(super) fn file_root(&self, hashes: &[Hash256]) -> Option<Hash256> {
        if hashes.len() != self.num_pieces as usize {
            return None;
        }
        // Omitted pieces stand for entire subtrees of zero block hashes.
        let mut empty = ZERO_HASH;
        for _ in 0..self.depth {
            empty = hash_pair(&empty, &empty);
        }
        Some(Self::root(hashes.to_vec(), empty, 0))
    }

    fn piece_root(&self, blocks: Vec<Hash256>) -> Hash256 {
        Self::root(blocks, ZERO_HASH, self.depth)
    }

    /// Fold the populated prefix in place. Only the final node in a row
    /// can have an absent sibling. No file bytes are ever synthesized.
    fn root(mut nodes: Vec<Hash256>, mut empty: Hash256, min_depth: u32) -> Hash256 {
        if nodes.is_empty() {
            return ZERO_HASH;
        }
        let mut depth = 0;
        while nodes.len() > 1 || depth < min_depth {
            let parents = nodes.len().div_ceil(2);
            for i in 0..parents {
                let left = &nodes[2 * i];
                let right = nodes.get(2 * i + 1).unwrap_or(&empty);
                nodes[i] = hash_pair(left, right);
            }
            nodes.truncate(parents);
            depth += 1;
            if parents > 1 || depth < min_depth {
                empty = hash_pair(&empty, &empty);
            }
        }
        nodes[0]
    }
}

/// Which tree layer corresponds to pieces of the given piece_length.
///
/// piece_length must be a power of 2 and >= BLOCK_SIZE.
/// Layer 0 = leaves (16 KiB blocks), layer N = nodes covering 2^N blocks.
/// E.g., piece_length = 16 KiB -> 0, 32 KiB -> 1, 64 KiB -> 2, 128 KiB -> 3.
pub fn piece_layer_depth(piece_length: u64) -> u32 {
    (piece_length / BLOCK_SIZE as u64).trailing_zeros()
}

/// Extract the piece-layer hashes from a merkle tree.
///
/// The piece layer is the tree layer at depth `piece_layer_depth(piece_length)`.
/// Per BEP 52, trailing hashes beyond the file's actual content are omitted.
pub fn extract_piece_layer(
    tree: &[Vec<Hash256>],
    piece_length: u64,
    file_size: u64,
) -> Vec<Hash256> {
    if tree.is_empty() || file_size == 0 {
        return Vec::new();
    }

    let depth = piece_layer_depth(piece_length) as usize;
    if depth >= tree.len() {
        // The full file tree fits below the configured piece layer.
        return vec![tree.last().unwrap()[0]];
    }

    let layer = &tree[depth];

    // How many pieces does this file actually need?
    let num_pieces = PieceAlignment::new(piece_length).piece_count(file_size) as usize;

    layer[..num_pieces.min(layer.len())].to_vec()
}

/// Generate a merkle proof for serving `hashes` messages (BEP 52).
///
/// - `tree`: the full merkle tree
/// - `base_layer`: which layer the requested hashes are from
/// - `index`: index into that layer
/// - `length`: number of hashes requested at base_layer
/// - `proof_layers`: number of uncle hashes to include above
///
/// Returns a flat vec of hashes: first `length` base hashes, then uncle hashes
/// going up the tree.
pub fn generate_proof(
    tree: &[Vec<Hash256>],
    base_layer: u32,
    index: u32,
    length: u32,
    proof_layers: u32,
) -> Vec<Hash256> {
    let base = base_layer as usize;
    if base >= tree.len() {
        return Vec::new();
    }

    let layer = &tree[base];
    let start = index as usize;
    let end = (start + length as usize).min(layer.len());

    let mut result: Vec<Hash256> = layer[start..end].to_vec();
    // Pad with ZERO_HASH if requested range extends beyond layer
    while result.len() < length as usize {
        result.push(ZERO_HASH);
    }

    // Uncle hashes: for each proof layer above, include the sibling subtree root
    let mut current_index = index / 2; // parent index of the first requested node pair
    for proof_layer_offset in 1..=proof_layers {
        let uncle_layer = base + proof_layer_offset as usize;
        if uncle_layer >= tree.len() {
            result.push(ZERO_HASH);
            continue;
        }
        // The sibling of the subtree covering our range
        let sibling = if current_index % 2 == 0 {
            current_index + 1
        } else {
            current_index - 1
        };
        let uncle_layer_hashes = &tree[uncle_layer];
        if (sibling as usize) < uncle_layer_hashes.len() {
            result.push(uncle_layer_hashes[sibling as usize]);
        } else {
            result.push(ZERO_HASH);
        }
        current_index /= 2;
    }

    result
}

/// Verify a merkle proof against a known root.
///
/// - `root`: the known pieces_root (merkle root of the file)
/// - `base_hashes`: the hashes at the base layer
/// - `uncle_hashes`: the proof/uncle hashes going up the tree
/// - `base_layer`: which layer the base hashes are from
/// - `index`: starting index in that layer
///
/// Returns true if the proof is valid.
pub fn verify_proof(
    root: &Hash256,
    base_hashes: &[Hash256],
    uncle_hashes: &[Hash256],
    _base_layer: u32,
    index: u32,
) -> bool {
    if base_hashes.is_empty() {
        return false;
    }

    // Build up from base_hashes to reconstruct a subtree root,
    // then combine with uncles to reach the root.
    let mut current: Vec<Hash256> = base_hashes.to_vec();

    // Pad to power of 2
    let padded = current.len().next_power_of_two();
    current.resize(padded, ZERO_HASH);

    // Reduce base hashes to a single subtree root
    while current.len() > 1 {
        current = current
            .chunks(2)
            .map(|pair| hash_pair(&pair[0], &pair[1]))
            .collect();
    }

    let mut hash = current[0];
    let mut idx = index / (base_hashes.len().next_power_of_two() as u32);

    // Walk up using uncle hashes
    for uncle in uncle_hashes {
        if idx % 2 == 0 {
            hash = hash_pair(&hash, uncle);
        } else {
            hash = hash_pair(uncle, &hash);
        }
        idx /= 2;
    }

    hash == *root
}

// -- CQRS MerkleVerification state machine --

/// Events fed into the MerkleVerification.
#[derive(Debug)]
pub enum MerkleVerifyEvent {
    /// Piece-layer hashes received (from torrent file or peer).
    PieceLayerReceived { hashes: Vec<Hash256> },
    /// Hashes message received from a peer (BEP 52 wire).
    HashesReceived {
        base_layer: u32,
        index: u32,
        hashes: Vec<Hash256>,
    },
    /// A piece's data has been hashed locally (leaf hashes computed).
    PieceDataHashed {
        piece_index: u32,
        leaf_hashes: Vec<Hash256>,
    },
}

/// Actions emitted by the MerkleVerification.
#[derive(Debug, PartialEq)]
pub enum MerkleVerifyAction {
    /// Request hash data from a peer.
    SendHashRequest {
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
    },
    /// A piece has been verified correct.
    PieceVerified { piece_index: u32 },
    /// A piece has failed verification.
    PieceRejected { piece_index: u32 },
}

/// State machine for incremental merkle verification of a file's pieces.
pub struct MerkleVerification {
    pieces_root: Hash256,
    tree: PieceTree,
    /// Piece-layer hashes (one per piece). None if not yet received.
    piece_hashes: Option<Vec<Hash256>>,
    /// Which pieces have been verified.
    verified: Vec<bool>,
}

impl MerkleVerification {
    pub fn new(pieces_root: Hash256, piece_length: u64, file_size: u64) -> Self {
        let tree = PieceTree::new(piece_length, file_size);
        Self {
            pieces_root,
            verified: vec![false; tree.num_pieces as usize],
            tree,
            piece_hashes: None,
        }
    }

    /// Verify this read against the file's piece layer, including a short final block.
    pub fn verify_piece(&mut self, index: u32, data: &[u8]) -> bool {
        let leaf_hashes = data.chunks(BLOCK_SIZE).map(hash_leaf).collect();
        let actions = self.apply(MerkleVerifyEvent::PieceDataHashed {
            piece_index: index,
            leaf_hashes,
        });
        matches!(
            actions.as_slice(),
            [MerkleVerifyAction::PieceVerified { .. }]
        )
    }

    pub fn apply(&mut self, event: MerkleVerifyEvent) -> Vec<MerkleVerifyAction> {
        match event {
            MerkleVerifyEvent::PieceLayerReceived { hashes } => {
                // Verify that these piece-layer hashes produce the correct root
                if self.tree.file_root(&hashes) == Some(self.pieces_root) {
                    self.piece_hashes = Some(hashes);
                }
                Vec::new()
            }
            MerkleVerifyEvent::HashesReceived { .. } => {
                // Future: integrate proof verification for incremental hash fetching
                Vec::new()
            }
            MerkleVerifyEvent::PieceDataHashed {
                piece_index,
                leaf_hashes,
            } => {
                let Some(ref piece_hashes) = self.piece_hashes else {
                    return Vec::new();
                };
                if piece_index as usize >= piece_hashes.len() {
                    return vec![MerkleVerifyAction::PieceRejected { piece_index }];
                }

                // The piece hash is the merkle root of the leaf hashes within this piece
                let piece_root = self.tree.piece_root(leaf_hashes);
                if piece_root == piece_hashes[piece_index as usize] {
                    self.verified[piece_index as usize] = true;
                    vec![MerkleVerifyAction::PieceVerified { piece_index }]
                } else {
                    vec![MerkleVerifyAction::PieceRejected { piece_index }]
                }
            }
        }
    }

    pub fn is_piece_verified(&self, piece_index: u32) -> bool {
        self.verified
            .get(piece_index as usize)
            .copied()
            .unwrap_or(false)
    }

    pub fn num_pieces(&self) -> u32 {
        self.tree.num_pieces
    }

    pub fn has_piece_hashes(&self) -> bool {
        self.piece_hashes.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_block_root_is_leaf_hash() {
        let data = b"hello world";
        let root = merkle_root(data);
        let expected = hash_leaf(data);
        assert_eq!(root, expected);
    }

    #[test]
    fn two_blocks_root() {
        let data = vec![0xAA; BLOCK_SIZE * 2];
        let tree = build_merkle_tree(&data);
        assert_eq!(tree.len(), 2); // leaf layer + root layer
        assert_eq!(tree[0].len(), 2);
        assert_eq!(tree[1].len(), 1);

        let expected_root = hash_pair(&tree[0][0], &tree[0][1]);
        assert_eq!(tree[1][0], expected_root);
        assert_eq!(merkle_root(&data), expected_root);
    }

    #[test]
    fn three_blocks_padded_to_four() {
        let data = vec![0xBB; BLOCK_SIZE * 3];
        let tree = build_merkle_tree(&data);
        // 3 blocks -> padded to 4
        assert_eq!(tree[0].len(), 4);
        assert_eq!(tree[0][3], ZERO_HASH); // padding

        let left = hash_pair(&tree[0][0], &tree[0][1]);
        let right = hash_pair(&tree[0][2], &ZERO_HASH);
        let root = hash_pair(&left, &right);
        assert_eq!(tree[2][0], root);
    }

    #[test]
    fn empty_file_returns_zero_hash() {
        assert_eq!(merkle_root(b""), ZERO_HASH);
        assert!(build_merkle_tree(b"").is_empty());
    }

    #[test]
    fn piece_layer_depth_values() {
        assert_eq!(piece_layer_depth(16 * 1024), 0);
        assert_eq!(piece_layer_depth(32 * 1024), 1);
        assert_eq!(piece_layer_depth(64 * 1024), 2);
        assert_eq!(piece_layer_depth(128 * 1024), 3);
        assert_eq!(piece_layer_depth(256 * 1024), 4);
        assert_eq!(piece_layer_depth(1024 * 1024), 6); // 1 MiB
    }

    #[test]
    fn extract_piece_layer_basic() {
        // 4 blocks, piece_length = 2 blocks (32 KiB)
        let data = vec![0xCC; BLOCK_SIZE * 4];
        let tree = build_merkle_tree(&data);
        let piece_length = (BLOCK_SIZE * 2) as u64;
        let file_size = data.len() as u64;

        let pieces = extract_piece_layer(&tree, piece_length, file_size);
        // 4 blocks / 2 blocks per piece = 2 pieces
        assert_eq!(pieces.len(), 2);
        // These should be the hashes at layer 1 (depth 1)
        assert_eq!(pieces[0], tree[1][0]);
        assert_eq!(pieces[1], tree[1][1]);
    }

    #[test]
    fn extract_piece_layer_omits_trailing() {
        // 3 blocks, piece_length = 2 blocks (32 KiB) -> 2 pieces (last is partial)
        let data = vec![0xDD; BLOCK_SIZE * 3];
        let tree = build_merkle_tree(&data);
        let piece_length = (BLOCK_SIZE * 2) as u64;
        let file_size = data.len() as u64;

        let pieces = extract_piece_layer(&tree, piece_length, file_size);
        assert_eq!(pieces.len(), 2); // ceil(3 blocks / 2 blocks per piece)
    }

    #[test]
    fn extract_piece_layer_single_block_piece() {
        // piece_length = 16 KiB (one block per piece)
        let data = vec![0xEE; BLOCK_SIZE * 3];
        let tree = build_merkle_tree(&data);
        let piece_length = BLOCK_SIZE as u64;
        let file_size = data.len() as u64;

        let pieces = extract_piece_layer(&tree, piece_length, file_size);
        assert_eq!(pieces.len(), 3);
        // With piece_length == BLOCK_SIZE, piece layer IS the leaf layer
        assert_eq!(pieces[0], tree[0][0]);
        assert_eq!(pieces[1], tree[0][1]);
        assert_eq!(pieces[2], tree[0][2]);
    }

    #[test]
    fn generate_and_verify_proof_roundtrip() {
        // Build a tree with 8 blocks
        let data = vec![0xFF; BLOCK_SIZE * 8];
        let tree = build_merkle_tree(&data);
        let root = tree.last().unwrap()[0];

        // Request hashes at layer 0 (leaves), index 0, length 2, with 2 proof layers
        let proof = generate_proof(&tree, 0, 0, 2, 2);
        // Should have 2 base hashes + 2 uncle hashes = 4
        assert_eq!(proof.len(), 4);

        let base_hashes = &proof[..2];
        let uncle_hashes = &proof[2..];
        assert!(verify_proof(&root, base_hashes, uncle_hashes, 0, 0));
    }

    #[test]
    fn verify_proof_wrong_root_fails() {
        let data = vec![0xFF; BLOCK_SIZE * 4];
        let tree = build_merkle_tree(&data);
        let wrong_root = [0x42u8; 32];

        let proof = generate_proof(&tree, 0, 0, 2, 1);
        let base_hashes = &proof[..2];
        let uncle_hashes = &proof[2..];
        assert!(!verify_proof(&wrong_root, base_hashes, uncle_hashes, 0, 0));
    }

    #[test]
    fn merkle_verification_piece_layer_then_verify() {
        // 4 blocks, piece_length = 32 KiB (2 blocks per piece) -> 2 pieces
        let piece_length = (BLOCK_SIZE * 2) as u64;
        let data = vec![0xAA; BLOCK_SIZE * 4];
        let file_size = data.len() as u64;
        let tree = build_merkle_tree(&data);
        let root = tree.last().unwrap()[0];

        let piece_hashes = extract_piece_layer(&tree, piece_length, file_size);

        let mut verification = MerkleVerification::new(root, piece_length, file_size);
        assert!(!verification.has_piece_hashes());

        // Feed piece layer
        let actions = verification.apply(MerkleVerifyEvent::PieceLayerReceived {
            hashes: piece_hashes,
        });
        assert!(actions.is_empty());
        assert!(verification.has_piece_hashes());

        // Verify piece 0: hash the leaf blocks of piece 0
        let piece0_data = &data[..BLOCK_SIZE * 2];
        let leaf_hashes: Vec<Hash256> = piece0_data.chunks(BLOCK_SIZE).map(hash_leaf).collect();
        let actions = verification.apply(MerkleVerifyEvent::PieceDataHashed {
            piece_index: 0,
            leaf_hashes,
        });
        assert_eq!(
            actions,
            vec![MerkleVerifyAction::PieceVerified { piece_index: 0 }]
        );
        assert!(verification.is_piece_verified(0));
        assert!(!verification.is_piece_verified(1));
    }

    #[test]
    fn merkle_verification_rejects_bad_data() {
        let piece_length = (BLOCK_SIZE * 2) as u64;
        let data = vec![0xAA; BLOCK_SIZE * 4];
        let file_size = data.len() as u64;
        let tree = build_merkle_tree(&data);
        let root = tree.last().unwrap()[0];
        let piece_hashes = extract_piece_layer(&tree, piece_length, file_size);

        let mut verification = MerkleVerification::new(root, piece_length, file_size);
        verification.apply(MerkleVerifyEvent::PieceLayerReceived {
            hashes: piece_hashes,
        });

        // Feed wrong leaf hashes
        let bad_leaves = vec![hash_leaf(b"wrong data"); 2];
        let actions = verification.apply(MerkleVerifyEvent::PieceDataHashed {
            piece_index: 0,
            leaf_hashes: bad_leaves,
        });
        assert_eq!(
            actions,
            vec![MerkleVerifyAction::PieceRejected { piece_index: 0 }]
        );
        assert!(!verification.is_piece_verified(0));
    }

    #[test]
    fn merkle_verification_rejects_bad_piece_layer() {
        let piece_length = BLOCK_SIZE as u64;
        let data = vec![0xAA; BLOCK_SIZE * 2];
        let file_size = data.len() as u64;
        let root = merkle_root(&data);

        let mut verification = MerkleVerification::new(root, piece_length, file_size);

        // Feed wrong piece hashes
        let bad_hashes = vec![[0x42u8; 32]; 2];
        let actions =
            verification.apply(MerkleVerifyEvent::PieceLayerReceived { hashes: bad_hashes });
        assert!(actions.is_empty());
        assert!(!verification.has_piece_hashes()); // Should not accept bad hashes
    }

    #[test]
    fn hash_pair_deterministic() {
        let a = hash_leaf(b"block a");
        let b = hash_leaf(b"block b");
        assert_eq!(hash_pair(&a, &b), hash_pair(&a, &b));
        assert_ne!(hash_pair(&a, &b), hash_pair(&b, &a));
    }

    #[test]
    fn single_block_tree_structure() {
        let data = vec![0x01; 100]; // Less than one block
        let tree = build_merkle_tree(&data);
        assert_eq!(tree.len(), 1); // Just the leaf layer (padded to 1 = power of 2)
        assert_eq!(tree[0].len(), 1);
        assert_eq!(tree[0][0], hash_leaf(&data));
    }

    #[test]
    fn power_of_two_blocks_no_padding() {
        let data = vec![0x02; BLOCK_SIZE * 4];
        let tree = build_merkle_tree(&data);
        assert_eq!(tree[0].len(), 4); // exactly 4 leaves, no padding needed
    }
}
