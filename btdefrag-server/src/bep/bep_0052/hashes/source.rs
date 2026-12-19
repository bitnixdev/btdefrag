//! Serve the piece layer from metainfo, and materialize only the requested
//! leaf subtrees from verified local pieces. No cache of file bytes survives
//! a detach or a failed verification.
use super::{HashRequest, HashResponse};
use crate::{
    bep::{
        bep_0003::bitfield::Bitfield,
        bep_0052::{
            layers::PieceLayers,
            merkle::{BLOCK_SIZE, Hash256, MerkleTree},
            metainfo::TorrentVersion,
        },
    },
    storage::layout::TorrentLayout,
};
use std::collections::HashMap;

struct FileSpan {
    first_piece: u32,
    size: u64,
}

pub struct HashSource {
    piece_length: u64,
    layers: PieceLayers,
    files: HashMap<Hash256, Vec<FileSpan>>,
    complete: bool,
}

impl HashSource {
    pub fn new(
        piece_length: u64,
        layers: PieceLayers,
        layout: &TorrentLayout,
        rows: Vec<(i32, i64, Option<Vec<u8>>)>,
    ) -> Self {
        let mut files: HashMap<Hash256, Vec<FileSpan>> = HashMap::new();
        let mut complete = rows.len() == layout.files.len()
            && (BLOCK_SIZE as u64..=u32::MAX as u64).contains(&piece_length)
            && piece_length.is_power_of_two();
        if complete {
            for (file, (index, size, root)) in layout.files.iter().zip(rows) {
                if file.is_padding || file.size == 0 {
                    continue;
                }
                let Some(root) = root.and_then(|r| Hash256::try_from(r).ok()) else {
                    complete = false;
                    continue;
                };
                if file.file_index != index
                    || file.size != size
                    || size < 0
                    || file.offset_in_torrent < 0
                    || !(file.offset_in_torrent as u64).is_multiple_of(piece_length)
                    || (size as u64 > piece_length
                        && !layers.hashes(&root).is_some_and(|v| {
                            v.len() as u64 == (size as u64).div_ceil(piece_length)
                        }))
                {
                    complete = false;
                    continue;
                }
                files.entry(root).or_default().push(FileSpan {
                    first_piece: (file.offset_in_torrent as u64 / piece_length) as u32,
                    size: size as u64,
                });
            }
        }
        Self {
            piece_length,
            layers,
            files,
            complete,
        }
    }

    /// Legacy hybrids without authenticated v2 layers remain v1-only seeds.
    pub fn seeding_version(&self, version: TorrentVersion) -> TorrentVersion {
        if version == TorrentVersion::Hybrid && !self.complete {
            TorrentVersion::V1Only
        } else {
            version
        }
    }

    pub async fn answer(
        &self,
        request: HashRequest,
        layout: &TorrentLayout,
        have: &Bitfield,
    ) -> HashResponse {
        if request.base_layer != 0 || self.piece_length == BLOCK_SIZE as u64 {
            return self.layers.answer(request);
        }
        if let Some(files) = self.files.get(&request.pieces_root) {
            for file in files {
                if let Some(reply) = self.leaf_reply(request, file, layout, have).await {
                    return reply;
                }
            }
        }
        HashResponse::Reject(request)
    }

    async fn leaf_reply(
        &self,
        request: HashRequest,
        file: &FileSpan,
        layout: &TorrentLayout,
        have: &Bitfield,
    ) -> Option<HashResponse> {
        let blocks = file.size.div_ceil(BLOCK_SIZE as u64);
        let height = blocks.next_power_of_two().ilog2();
        if !request.fits(height) || u64::from(request.index) >= blocks {
            return None;
        }
        let depth = (self.piece_length / BLOCK_SIZE as u64).ilog2().min(height);
        let start = u64::from(request.index) >> depth;
        let last = (u64::from(request.index) + u64::from(request.length) - 1) >> depth;
        let upper = self.layers.tree(&request.pieces_root);
        let mut subtrees = Vec::new();
        for piece in start..=last {
            let size = self
                .piece_length
                .min(file.size.saturating_sub(piece * self.piece_length));
            let bytes = if size == 0 {
                Vec::new()
            } else {
                let global = file.first_piece.checked_add(u32::try_from(piece).ok()?)?;
                if !have.contains(global) {
                    return None;
                }
                // Explicit hybrid padding belongs to the v1 hash only.
                layout.read_block(global, 0, size as u32).await.ok()?
            };
            let tree = MerkleTree::from_data(&bytes, self.piece_length, file.size);
            let expected = if file.size <= self.piece_length {
                request.pieces_root
            } else {
                upper?.node(depth, piece as usize)?
            };
            if tree.root() != expected {
                return None;
            }
            subtrees.push(tree);
        }
        request.proof(|level, index| {
            if level >= depth {
                return upper?.node(level, index);
            }
            let width = 1usize << (depth - level);
            let subtree = (index / width).checked_sub(start as usize)?;
            subtrees.get(subtree)?.node(level, index % width)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::layout::TorrentFile;
    use sha2::{Digest, Sha256};

    #[tokio::test]
    async fn leaf_proofs_span_pieces_without_reading_padding_or_unverified_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        let piece_length = (2 * BLOCK_SIZE) as u64;
        for size in [BLOCK_SIZE + 7, 4 * BLOCK_SIZE + 7, 7 * BLOCK_SIZE] {
            let bytes: Vec<_> = (0..size).map(|i| (i % 251) as u8).collect();
            std::fs::write(&path, &bytes).unwrap();
            let full = MerkleTree::from_data(&bytes, piece_length, size as u64);
            let root = full.root();
            let pieces = size.div_ceil(piece_length as usize);
            let rows = if pieces > 1 {
                let layer: Vec<_> = (0..pieces).map(|n| full.node(1, n).unwrap()).collect();
                vec![(root.to_vec(), layer.concat())]
            } else {
                vec![]
            };
            let layers = PieceLayers::from_rows(piece_length, rows);
            let pad = piece_length as i64 - size as i64 % piece_length as i64;
            let layout = TorrentLayout::from_resolved(
                [0; 20],
                piece_length as i64,
                TorrentVersion::Hybrid,
                vec![
                    TorrentFile {
                        file_index: 0,
                        path: "file.bin".into(),
                        size: size as i64,
                        disk_path: path.to_string_lossy().into_owned(),
                        is_padding: false,
                    },
                    TorrentFile {
                        file_index: 1,
                        path: ".pad/tail".into(),
                        size: pad,
                        disk_path: String::new(),
                        is_padding: true,
                    },
                ],
            );
            let missing = HashSource::new(
                piece_length,
                layers.clone(),
                &layout,
                vec![(0, size as i64, None), (1, pad, None)],
            );
            assert_eq!(
                missing.seeding_version(TorrentVersion::Hybrid),
                TorrentVersion::V1Only
            );
            let source = HashSource::new(
                piece_length,
                layers,
                &layout,
                vec![(0, size as i64, Some(root.to_vec())), (1, pad, None)],
            );
            assert_eq!(
                source.seeding_version(TorrentVersion::Hybrid),
                TorrentVersion::Hybrid
            );
            let indices: Vec<_> = (0..pieces as i32).collect();
            let have = Bitfield::from_indices(layout.total_pieces, &indices);
            let none = Bitfield::from_indices(layout.total_pieces, &[]);
            let coverage = size.div_ceil(BLOCK_SIZE).next_power_of_two();
            for depth in 1..=coverage.ilog2() {
                let length = 1usize << depth;
                for index in (0..size.div_ceil(BLOCK_SIZE)).step_by(length) {
                    let request = HashRequest::new(
                        root,
                        0,
                        index as u32,
                        length as u32,
                        full.root_layer() - 1,
                    );
                    let response = source.answer(request, &layout, &have).await;
                    assert!(
                        request.authenticates(&response, full.root_layer()),
                        "size={size} index={index} length={length}"
                    );
                    assert_eq!(
                        source.answer(request, &layout, &none).await,
                        HashResponse::Reject(request)
                    );
                    let HashResponse::Hashes { hashes, .. } = response else {
                        unreachable!()
                    };
                    let first = index * BLOCK_SIZE;
                    let expected = Sha256::digest(&bytes[first..(first + BLOCK_SIZE).min(size)]);
                    assert_eq!(&hashes[..32], expected.as_slice());
                }
            }
            std::fs::write(&path, vec![0x55; size]).unwrap();
            let stale = HashRequest::new(root, 0, 0, 2, 0);
            assert_eq!(
                source.answer(stale, &layout, &have).await,
                HashResponse::Reject(stale)
            );
        }
    }
}
