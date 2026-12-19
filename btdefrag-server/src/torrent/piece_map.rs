use std::ops::RangeInclusive;

/// Indices covering a validated, nonempty target file. A boundary piece can
/// contain bytes from adjacent files and must still be requested in full.
pub fn file_byte_range_to_pieces(piece_length: i64, offset: i64, size: i64) -> RangeInclusive<u32> {
    let first = offset / piece_length;
    let last = (offset + size - 1) / piece_length;
    first as u32..=last as u32
}
