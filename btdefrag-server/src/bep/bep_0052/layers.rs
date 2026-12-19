//! Piece hashes indexed by the Merkle root of the file they describe.
use super::merkle::{BLOCK_SIZE, Hash256, MerkleTree, MerkleVerification};
use anyhow::{Result, bail};
use serde_bencode::value::Value;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone, Default)]
pub struct PieceLayers(HashMap<Hash256, Arc<MerkleTree>>);

impl PieceLayers {
    /// Every key must identify the complete layer it names, including the
    /// implicitly omitted zero subtrees at this torrent's piece depth.
    pub(super) fn from_dict(piece_length: u64, dict: &HashMap<Vec<u8>, Value>) -> Result<Self> {
        let mut layers = HashMap::new();
        for (key, value) in dict {
            let Ok(root) = Hash256::try_from(key.as_slice()) else {
                bail!("invalid piece layer key");
            };
            let Value::Bytes(bytes) = value else {
                bail!("invalid piece layer value");
            };
            let tree = MerkleTree::from_layer(piece_length, root, bytes)?;
            layers.insert(root, Arc::new(tree));
        }
        Ok(Self(layers))
    }

    pub fn from_rows(piece_length: u64, rows: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        if piece_length < BLOCK_SIZE as u64 || !piece_length.is_power_of_two() {
            return Self::default();
        }
        Self(
            rows.into_iter()
                .filter_map(|(root, bytes)| {
                    let root = root.try_into().ok()?;
                    let tree = MerkleTree::from_layer(piece_length, root, &bytes).ok()?;
                    Some((root, Arc::new(tree)))
                })
                .collect(),
        )
    }

    pub fn hashes(&self, root: &Hash256) -> Option<&[Hash256]> {
        self.tree(root).map(MerkleTree::unpadded)
    }

    pub(super) fn tree(&self, root: &Hash256) -> Option<&MerkleTree> {
        self.0.get(root).map(Arc::as_ref)
    }

    pub(super) fn covers_exactly(&self, count: usize) -> bool {
        self.0.len() == count
    }

    pub fn verification(
        &self,
        root: Hash256,
        piece_length: u64,
        length: u64,
    ) -> MerkleVerification {
        MerkleVerification::new(root, piece_length, length, self.0.get(&root).cloned())
    }
}

impl MerkleTree {
    fn from_layer(piece_length: u64, root: Hash256, bytes: &[u8]) -> Result<Self> {
        let (hashes, tail) = bytes.as_chunks::<32>();
        if !tail.is_empty() || hashes.len() < 2 {
            bail!("invalid piece layer length");
        }
        let tree = Self::from_pieces(piece_length, hashes.to_vec());
        if tree.root() != root {
            bail!("piece layer root mismatch");
        }
        Ok(tree)
    }
}

#[cfg(test)]
mod tests {
    use super::super::hashes::{HashRequest, HashResponse};
    use super::*;

    #[test]
    fn metainfo_rejects_incomplete_hashes() {
        let dict = HashMap::from([(vec![42; 32], Value::Bytes(vec![1; 63]))]);
        assert!(PieceLayers::from_dict(16384, &dict).is_err());
    }

    #[test]
    fn single_piece_verification_checks_each_attempt_against_the_file_root() {
        use super::super::merkle::{BLOCK_SIZE, merkle_root};
        let mut data = vec![0x35; BLOCK_SIZE + 1];
        let root = merkle_root(&data);
        let verification =
            PieceLayers::default().verification(root, 2 * BLOCK_SIZE as u64, data.len() as u64);
        assert!(verification.verify_piece(0, &data));
        data[BLOCK_SIZE] ^= 1;
        assert!(!verification.verify_piece(0, &data));
    }

    #[test]
    fn short_piece_verification_matches_the_full_file_tree() {
        use sha2::{Digest, Sha256};
        for power in 0..=4 {
            let piece = BLOCK_SIZE << power;
            for size in [
                5,
                piece - 1,
                piece,
                piece + 5,
                2 * piece + 5,
                3 * piece - 1,
                4 * piece + 1,
            ] {
                let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
                // Independent whole-file reduction. Capture the serialized
                // piece layer before continuing to the known file root.
                let mut nodes: Vec<Hash256> = data
                    .chunks(BLOCK_SIZE)
                    .map(|block| Sha256::digest(block).into())
                    .collect();
                nodes.resize(nodes.len().next_power_of_two(), [0; 32]);
                let mut layer = vec![];
                let mut depth = 0;
                while nodes.len() > 1 {
                    if depth == power {
                        layer = nodes[..size.div_ceil(piece)].concat();
                    }
                    nodes = nodes
                        .chunks_exact(2)
                        .map(|pair| Sha256::digest(pair.as_flattened()).into())
                        .collect();
                    depth += 1;
                }
                let root = nodes[0];
                let mut layers = PieceLayers::default();
                if size > piece {
                    layers = PieceLayers::from_rows(piece as u64, vec![(root.to_vec(), layer)]);
                }
                let verification = layers.verification(root, piece as u64, size as u64);
                assert!(verification.has_piece_hashes(), "piece={piece} size={size}");
                for (i, bytes) in data.chunks(piece).enumerate() {
                    assert!(
                        verification.verify_piece(i as u32, bytes),
                        "piece={piece} size={size} i={i}"
                    );
                    let mut altered = bytes.to_vec();
                    altered[bytes.len() - 1] ^= 1;
                    assert!(!verification.verify_piece(i as u32, &altered));
                }
            }
        }
    }

    #[test]
    fn stored_layers_serve_only_complete_hashes_in_range() {
        use super::super::merkle::MerkleNode;
        let root = [1; 32].parent(&[2; 32]);
        let layers = PieceLayers::from_rows(
            16384,
            vec![(
                root.to_vec(),
                [[1; 32].as_slice(), &[2; 32], &[3; 31]].concat(),
            )],
        );
        for request in [
            HashRequest::new(root, 0, 0, 2, 0),
            HashRequest::new(root, 2, 1, u32::MAX, 3),
            HashRequest::new(root, 0, 2, 1, 0),
            HashRequest::new([0; 32], 1, 0, 1, 4),
        ] {
            assert_eq!(layers.answer(request), HashResponse::Reject(request));
        }
    }
}
