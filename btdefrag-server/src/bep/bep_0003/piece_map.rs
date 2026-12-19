use std::ops::RangeInclusive;

/// Indices covering a validated, nonempty target file. A boundary piece can
/// contain bytes from adjacent files and must still be requested in full.
fn file_byte_range_to_pieces(piece_length: i64, offset: i64, size: i64) -> RangeInclusive<u32> {
    let first = offset / piece_length;
    let last = (offset + size - 1) / piece_length;
    first as u32..=last as u32
}

/// The wire piece grid for one file in a validated torrent.
#[derive(Clone, Copy)]
pub struct PieceMap {
    piece_length: i64,
    total_size: i64,
    file_offset_in_torrent: i64,
    file_size: i64,
}

impl PieceMap {
    pub fn new(
        piece_length: i64,
        total_size: i64,
        file_offset_in_torrent: i64,
        file_size: i64,
    ) -> Self {
        Self {
            piece_length,
            total_size,
            file_offset_in_torrent,
            file_size,
        }
    }
    pub fn pieces(&self) -> RangeInclusive<u32> {
        if self.file_size == 0 {
            return RangeInclusive::new(1, 0);
        }
        file_byte_range_to_pieces(
            self.piece_length,
            self.file_offset_in_torrent,
            self.file_size,
        )
    }
    pub fn piece_size(&self, index: u32) -> u32 {
        self.piece_size_in(index, self.total_size)
    }

    /// The v1 stream can include deterministic zeroes beyond the bytes
    /// requested from the peer. Its last piece may itself be short.
    pub fn piece_size_in(&self, index: u32, end: i64) -> u32 {
        (end - i64::from(index) * self.piece_length).min(self.piece_length) as u32
    }
    /// File-relative extent and starting byte in the full piece.
    pub fn file_slice(&self, index: u32) -> (std::ops::Range<u64>, usize) {
        let start = i64::from(index) * self.piece_length;
        let from = start.max(self.file_offset_in_torrent);
        let to = (start + i64::from(self.piece_size(index)))
            .min(self.file_offset_in_torrent + self.file_size);
        (
            (from - self.file_offset_in_torrent) as u64..(to - self.file_offset_in_torrent) as u64,
            (from - start) as usize,
        )
    }

    pub fn intersecting(&self, range: &std::ops::Range<u64>) -> RangeInclusive<u32> {
        file_byte_range_to_pieces(
            self.piece_length,
            self.file_offset_in_torrent + range.start as i64,
            (range.end - range.start) as i64,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn slices_partition_files_even_when_boundary_pieces_are_shared() {
        for length in [1, 2, 3, 4, 7, 16] {
            for total in 1..=21 {
                for start in 0..total {
                    for end in start + 1..=total {
                        let map = PieceMap::new(length, total, start, end - start);
                        let mut reconstructed = Vec::new();
                        for index in map.pieces() {
                            let (range, offset) = map.file_slice(index);
                            assert_eq!(range.start, reconstructed.len() as u64);
                            assert!(
                                offset + (range.end - range.start) as usize
                                    <= map.piece_size(index) as usize
                            );
                            assert_eq!(map.intersecting(&range), index..=index);
                            let begin = i64::from(index) * length + offset as i64;
                            reconstructed.extend(begin..begin + (range.end - range.start) as i64);
                        }
                        assert_eq!(reconstructed, (start..end).collect::<Vec<_>>());
                    }
                }
            }
        }
    }
}
