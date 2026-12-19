//! Piece hashes indexed by the Merkle root of the file they describe.
use super::merkle::{Hash256, MerkleVerification, MerkleVerifyEvent};
use anyhow::{Result, bail};
use serde_bencode::value::Value;
use std::collections::HashMap;

#[derive(Debug, Clone, Default)]
pub struct PieceLayers(HashMap<Hash256, Vec<Hash256>>);

impl PieceLayers {
    /// Metainfo requires complete hashes. Ignore entries without a usable root or byte string.
    pub(super) fn from_dict(dict: &HashMap<Vec<u8>, Value>) -> Result<Self> {
        let mut layers = HashMap::new();
        for (key, value) in dict {
            let Ok(root) = Hash256::try_from(key.as_slice()) else {
                continue;
            };
            let Value::Bytes(bytes) = value else {
                continue;
            };
            let (hashes, tail) = bytes.as_chunks::<32>();
            if !tail.is_empty() {
                bail!("piece layer hashes not a multiple of 32 bytes");
            }
            layers.insert(root, hashes.to_vec());
        }
        Ok(Self(layers))
    }

    pub fn from_rows(rows: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        Self(
            rows.into_iter()
                .filter_map(|(root, bytes)| {
                    Some((root.try_into().ok()?, bytes.as_chunks::<32>().0.to_vec()))
                })
                .collect(),
        )
    }

    pub fn hashes(&self, root: &Hash256) -> Option<&[Hash256]> {
        self.0.get(root).map(Vec::as_slice)
    }

    pub fn verification(
        &self,
        root: Hash256,
        piece_length: u64,
        length: u64,
    ) -> MerkleVerification {
        let mut verification = MerkleVerification::new(root, piece_length, length);
        let hashes = match self.hashes(&root) {
            Some(hashes) => hashes.to_vec(),
            None if verification.num_pieces() == 1 => vec![root],
            None => return verification,
        };
        verification.apply(MerkleVerifyEvent::PieceLayerReceived { hashes });
        verification
    }
}

impl From<HashMap<Hash256, Vec<Hash256>>> for PieceLayers {
    fn from(layers: HashMap<Hash256, Vec<Hash256>>) -> Self {
        Self(layers)
    }
}

#[cfg(test)]
mod tests {
    use super::super::hashes::{HashRequest, HashResponse};
    use super::*;

    #[test]
    fn metainfo_rejects_incomplete_hashes() {
        let dict = HashMap::from([(vec![42; 32], Value::Bytes(vec![1; 63]))]);
        assert!(PieceLayers::from_dict(&dict).is_err());
    }

    #[test]
    fn single_piece_verification_checks_each_attempt_against_the_file_root() {
        use super::super::merkle::{BLOCK_SIZE, merkle_root};
        let mut data = vec![0x35; BLOCK_SIZE + 1];
        let root = merkle_root(&data);
        let mut verification =
            PieceLayers::default().verification(root, 2 * BLOCK_SIZE as u64, data.len() as u64);
        assert!(verification.verify_piece(0, &data));
        data[BLOCK_SIZE] ^= 1;
        assert!(!verification.verify_piece(0, &data));
    }

    #[test]
    fn short_piece_verification_matches_the_full_file_tree() {
        use super::super::merkle::{BLOCK_SIZE, build_merkle_tree, extract_piece_layer};
        for piece in [BLOCK_SIZE, 2 * BLOCK_SIZE, 4 * BLOCK_SIZE, 8 * BLOCK_SIZE] {
            for size in [5, piece - 1, piece, piece + 5, 2 * piece + 5, 3 * piece - 1] {
                let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
                let tree = build_merkle_tree(&data);
                let root = tree.last().unwrap()[0];
                let mut layers = PieceLayers::default();
                if size > piece {
                    let layer = extract_piece_layer(&tree, piece as u64, size as u64);
                    layers = PieceLayers::from_rows(vec![(root.to_vec(), layer.concat())]);
                }
                let mut verification = layers.verification(root, piece as u64, size as u64);
                assert!(verification.has_piece_hashes(), "piece={piece} size={size}");
                for (i, bytes) in data.chunks(piece).enumerate() {
                    assert!(
                        verification.verify_piece(i as u32, bytes),
                        "piece={piece} size={size} i={i}"
                    );
                }
            }
        }
    }

    #[test]
    fn stored_layers_serve_only_complete_hashes_in_range() {
        let root = [42; 32];
        let layers = PieceLayers::from_rows(vec![(
            root.to_vec(),
            [[1; 32].as_slice(), &[2; 32], &[3; 31]].concat(),
        )]);
        for (index, length, expected) in [
            (0, 1, vec![1; 32]),
            (1, u32::MAX, vec![2; 32]),
            (0, 0, vec![]),
        ] {
            let request = HashRequest::new(root, 2, index, length, 3);
            assert_eq!(
                layers.answer(request),
                HashResponse::Hashes {
                    request,
                    hashes: expected
                }
            );
        }
        for request in [
            HashRequest::new(root, 0, 2, 1, 0),
            HashRequest::new([0; 32], 1, 0, 1, 4),
        ] {
            assert_eq!(layers.answer(request), HashResponse::Reject(request));
        }
    }
}
