/// Cross-torrent piece index translation.
///
/// Different torrents containing the same file will have different piece sizes
/// and piece boundaries. This module translates between them, enabling
/// multi-source downloads where the same file bytes can be sourced from
/// any swarm that contains them.

/// A request for a specific piece from a specific torrent.
#[derive(Debug, Clone)]
pub struct PieceRequest {
    pub info_hash: [u8; 20],
    pub piece_index: u32,
    pub offset_in_piece: u32,
    pub length: u32,
}

/// Given a file's byte range, compute which pieces in a torrent cover those bytes.
pub fn file_byte_range_to_pieces(
    piece_length: i64,
    file_offset_in_torrent: i64,
    byte_start: i64,
    byte_end: i64,
) -> Vec<(u32, u32, u32)> {
    // Returns Vec<(piece_index, offset_in_piece, length)>
    let abs_start = file_offset_in_torrent + byte_start;
    let abs_end = file_offset_in_torrent + byte_end;

    let first_piece = (abs_start / piece_length) as u32;
    let last_piece = ((abs_end - 1) / piece_length) as u32;

    let mut result = Vec::new();
    for piece_idx in first_piece..=last_piece {
        let piece_start = piece_idx as i64 * piece_length;
        let piece_end = piece_start + piece_length;

        let overlap_start = abs_start.max(piece_start);
        let overlap_end = abs_end.min(piece_end);

        if overlap_start < overlap_end {
            result.push((
                piece_idx,
                (overlap_start - piece_start) as u32,
                (overlap_end - overlap_start) as u32,
            ));
        }
    }
    result
}

/// Compute the byte offset of a file within a multi-file torrent.
pub fn file_offset_in_torrent(file_sizes: &[i64], file_index: usize) -> i64 {
    file_sizes[..file_index].iter().sum()
}
