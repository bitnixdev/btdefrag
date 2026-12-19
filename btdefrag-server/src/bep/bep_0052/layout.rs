//! BEP 52 assigns whole pieces to each file. A short last piece leaves a gap
//! before the first byte of the next file.

use super::{
    layers::PieceLayers,
    merkle::{Hash256, MerkleVerification},
    metainfo::V2TorrentInfo,
};
use std::borrow::Cow;

#[derive(Clone, Copy)]
pub struct PieceAlignment {
    piece_length: u64,
}

impl PieceAlignment {
    pub fn new(piece_length: u64) -> Self {
        Self { piece_length }
    }

    pub fn piece_count(self, file_length: u64) -> u32 {
        if file_length == 0 {
            return 0;
        }
        file_length.div_ceil(self.piece_length) as u32
    }

    /// Round an absolute byte offset up to the start of the next file.
    pub fn aligned_end(self, file_end: i64) -> i64 {
        (file_end as u64).next_multiple_of(self.piece_length) as i64
    }
}

impl super::metainfo::TorrentVersion {
    /// Hybrids already carry explicit BEP 47 padding in their v1 file list.
    pub fn implicit_alignment(self, piece_length: i64) -> Option<PieceAlignment> {
        (self == Self::V2Only && piece_length > 0).then(|| PieceAlignment::new(piece_length as u64))
    }
}

impl V2TorrentInfo {
    pub fn piece_count(&self) -> u32 {
        let alignment = PieceAlignment::new(self.piece_length);
        self.files
            .iter()
            .map(|file| alignment.piece_count(file.length))
            .sum()
    }
}

/// The same per-file verification schedule for an import and a restored swarm.
pub struct VerificationPlan<'a> {
    piece_length: u64,
    files: Vec<(i32, u64, Option<Hash256>)>,
    layers: Cow<'a, PieceLayers>,
}

impl<'a> VerificationPlan<'a> {
    pub fn from_metainfo(info: &'a V2TorrentInfo) -> Self {
        Self {
            piece_length: info.piece_length,
            files: info
                .files
                .iter()
                .enumerate()
                .map(|(i, f)| (i as i32, f.length, f.pieces_root))
                .collect(),
            layers: Cow::Borrowed(&info.piece_layers),
        }
    }

    pub fn from_rows(
        piece_length: u64,
        files: Vec<(i32, i64, Option<Vec<u8>>)>,
        layers: PieceLayers,
    ) -> Self {
        Self {
            piece_length,
            files: files
                .into_iter()
                .map(|(i, length, root)| (i, length as u64, root.and_then(|r| r.try_into().ok())))
                .collect(),
            layers: Cow::Owned(layers),
        }
    }

    pub fn piece_count(&self) -> u32 {
        let alignment = PieceAlignment::new(self.piece_length);
        self.files
            .iter()
            .map(|(_, length, _)| alignment.piece_count(*length))
            .sum()
    }

    pub fn files(&self) -> impl Iterator<Item = (i32, u32, MerkleVerification)> + '_ {
        let alignment = PieceAlignment::new(self.piece_length);
        let mut offset = 0;
        self.files.iter().filter_map(move |&(index, length, root)| {
            if length == 0 {
                return None;
            }
            // A missing root prevents verification but the file still owns its pieces.
            let start = offset;
            offset += alignment.piece_count(length);
            let verification = self.layers.verification(root?, self.piece_length, length);
            Some((index, start, verification))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restored_files_keep_their_piece_indices_when_an_earlier_root_is_missing() {
        let plan = VerificationPlan::from_rows(
            16384,
            vec![(0, 16385, None), (1, 0, None), (2, 5, Some(vec![1; 32]))],
            PieceLayers::default(),
        );
        assert_eq!(plan.piece_count(), 3);
        let verified: Vec<_> = plan.files().map(|(file, start, _)| (file, start)).collect();
        assert_eq!(verified, [(2, 2)]);
    }

    #[test]
    fn file_piece_counts_match_minimal_aligned_offsets() {
        for power in 14..=24 {
            let size = 1_i64 << power;
            let alignment = PieceAlignment::new(size as u64);
            let mut offset = 0;
            let mut pieces = 0;
            for length in [
                0,
                1,
                size - 1,
                size,
                0,
                size + 1,
                2 * size,
                19 * size - 1,
                1_i64 << 40,
            ] {
                let end = offset + length;
                offset = alignment.aligned_end(end);
                pieces += alignment.piece_count(length as u64);
                assert!((0..size).contains(&(offset - end)));
                assert_eq!(offset, i64::from(pieces) * size);
                assert_eq!(alignment.aligned_end(offset), offset);
            }
        }
    }
}
