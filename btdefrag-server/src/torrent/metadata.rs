use super::{Metainfo, Verification};
use std::ops::Range;

#[derive(Debug)]
struct Interior {
    /// File-relative offset of the first complete piece.
    offset: u64,
    pieces: Range<usize>,
}

/// Only hashes whose entire byte range belongs to one file are comparable.
/// The torrent's last piece can be short, including before trailing empty files.
fn layout(
    piece_length: i64,
    piece_count: usize,
    sizes: impl Iterator<Item = i64>,
) -> Option<Vec<Interior>> {
    let length = u64::try_from(piece_length).ok().filter(|&n| n > 0)?;
    let mut total = 0i64;
    let mut ranges = Vec::new();
    for size in sizes {
        if size < 0 {
            return None;
        }
        let start = total as u64;
        total = total.checked_add(size)?;
        ranges.push(start..total as u64);
    }
    let total = total as u64;
    if total.div_ceil(length) != piece_count as u64 {
        return None;
    }

    Some(
        ranges
            .into_iter()
            .map(|range| {
                let first = range.start.div_ceil(length);
                let end = if range.end == total {
                    piece_count as u64
                } else {
                    range.end / length
                };
                Interior {
                    offset: first * length - range.start,
                    pieces: first as usize..end.max(first) as usize,
                }
            })
            .collect(),
    )
}

pub struct FilePieceInfo<'a> {
    pub path: String,
    pub size: i64,
    piece_length: i64,
    offset: u64,
    hashes: &'a [[u8; 20]],
}

impl Metainfo {
    /// Only v1 and hybrid torrents have hashes comparable with the SHA-1
    /// pieces in bitmagnet. V2 candidates can still be found by file size.
    pub fn comparable_files(&self) -> Option<Vec<FilePieceInfo<'_>>> {
        let hashes = match &self.verification {
            Verification::V1(hashes) | Verification::Hybrid { hashes, .. } => hashes.as_slice(),
            Verification::V2(_) | Verification::Merkle(_) => &[],
        };
        let files = &self.file_metas;
        let ranges = if hashes.is_empty() {
            files
                .iter()
                .map(|_| Interior {
                    offset: 0,
                    pieces: 0..0,
                })
                .collect()
        } else {
            layout(
                self.piece_length,
                hashes.len(),
                files.iter().map(|file| file.size),
            )?
        };
        Some(
            files
                .iter()
                .zip(ranges)
                .filter(|(file, _)| !file.is_padding() && file.size > 0)
                .map(|(file, range)| FilePieceInfo {
                    path: file.path.clone(),
                    size: file.size,
                    piece_length: self.piece_length,
                    offset: range.offset,
                    hashes: &hashes[range.pieces],
                })
                .collect(),
        )
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Comparison {
    pub matching: u32,
    pub compared: u32,
}

impl Comparison {
    /// Keep incomparable candidates. Exclude only files with evidence
    /// against every compared piece.
    pub fn verification(&self) -> Option<&'static str> {
        match (self.matching, self.compared) {
            (_, 0) => Some("SIZE ONLY"),
            (0, _) => None,
            (matched, total) if matched == total => Some("VERIFIED"),
            _ => Some("PARTIAL"),
        }
    }
}

impl FilePieceInfo<'_> {
    /// Compare every equal-size sibling independently. An incomplete layout
    /// cannot establish offsets, so the caller retains the original size hits.
    pub fn compare_candidates<'a>(
        &self,
        piece_length: i64,
        blob: &[u8],
        files: &'a [(i32, String, i64)],
    ) -> Option<Vec<(i32, &'a str, Comparison)>> {
        let (hashes, remainder) = blob.as_chunks::<20>();
        if self.piece_length != piece_length
            || !remainder.is_empty()
            || files
                .iter()
                .enumerate()
                .any(|(i, f)| usize::try_from(f.0) != Ok(i))
        {
            return None;
        }
        let ranges = layout(piece_length, hashes.len(), files.iter().map(|f| f.2))?;
        let mut siblings = Vec::new();
        for ((index, path, size), range) in files.iter().zip(ranges) {
            if *size != self.size {
                continue;
            }
            let mut result = Comparison::default();
            if self.offset == range.offset {
                for (source, candidate) in self.hashes.iter().zip(&hashes[range.pieces]) {
                    result.compared += 1;
                    if source.as_slice() == candidate {
                        result.matching += 1;
                    }
                }
            }
            siblings.push((*index, path.as_str(), result));
        }
        Some(siblings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interior_matches_byte_ownership() {
        // Exhaustive small layouts include empty files, aligned boundaries,
        // pieces spanning three files, and short final pieces.
        for length in 1..=8 {
            for a in 0..=10 {
                for b in 0..=10 {
                    for c in 0..=10 {
                        let sizes = [a, b, c];
                        let owners: Vec<_> = sizes
                            .iter()
                            .enumerate()
                            .flat_map(|(i, &size)| std::iter::repeat_n(i, size as usize))
                            .collect();
                        let chunks = owners.chunks(length);
                        let ranges =
                            layout(length as i64, chunks.len(), sizes.into_iter()).unwrap();
                        assert_eq!(ranges.len(), sizes.len());
                        for (i, range) in ranges.iter().enumerate() {
                            let expected: Vec<_> = chunks
                                .clone()
                                .enumerate()
                                .filter(|(_, chunk)| chunk.iter().all(|&owner| owner == i))
                                .map(|(piece, _)| piece)
                                .collect();
                            assert_eq!(
                                range.pieces.clone().collect::<Vec<_>>(),
                                expected,
                                "{sizes:?} @ {length}"
                            );
                            if let Some(first) = expected.first() {
                                let offset = owners[..first * length]
                                    .iter()
                                    .filter(|&&owner| owner == i)
                                    .count();
                                assert_eq!(range.offset, offset as u64);
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn full_and_partial_siblings_remain_distinct_from_misses_and_unknowns() {
        let source = FilePieceInfo {
            path: "source.flac".into(),
            size: 12,
            piece_length: 4,
            offset: 0,
            hashes: &[[1; 20], [2; 20], [3; 20]],
        };
        let files = [
            (0, "partial.flac".into(), 12),
            (1, "right.flac".into(), 12),
            (2, "wrong.flac".into(), 12),
        ];
        let hashes = [
            [1; 20], [4; 20], [3; 20], [1; 20], [2; 20], [3; 20], [3; 20], [4; 20], [5; 20],
        ];
        let results = source
            .compare_candidates(4, hashes.as_flattened(), &files)
            .unwrap();
        assert_eq!(
            results,
            [
                (
                    0,
                    "partial.flac",
                    Comparison {
                        matching: 2,
                        compared: 3
                    }
                ),
                (
                    1,
                    "right.flac",
                    Comparison {
                        matching: 3,
                        compared: 3
                    }
                ),
                (
                    2,
                    "wrong.flac",
                    Comparison {
                        matching: 0,
                        compared: 3
                    }
                ),
            ]
        );
        assert_eq!(results[0].2.verification(), Some("PARTIAL"));
        assert_eq!(results[1].2.verification(), Some("VERIFIED"));
        assert_eq!(results[2].2.verification(), None);
        let shifted = [(0, "notes".into(), 1), (1, "shifted.flac".into(), 12)];
        let results = source
            .compare_candidates(4, hashes[..4].as_flattened(), &shifted)
            .unwrap();
        assert_eq!(results[0].2.verification(), Some("SIZE ONLY"));
        assert!(
            source
                .compare_candidates(4, hashes[3..].as_flattened(), &files[1..])
                .is_none()
        );
        assert!(
            source
                .compare_candidates(4, &hashes.as_flattened()[..179], &files)
                .is_none()
        );
    }
}
