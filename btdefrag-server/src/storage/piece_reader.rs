// Piece reader: reads piece data from disk files for serving to peers.
//
// Handles multi-file torrents where a single piece may span file boundaries.

use anyhow::{Context, Result, bail};
use std::{ops::Range, path::PathBuf, sync::Arc};

/// A file within a torrent layout, with its resolved disk path and position.
#[derive(Debug, Clone)]
pub struct LayoutFile {
    pub file_index: i32,
    pub disk_path: PathBuf,
    pub size: i64,
    /// Byte offset of this file within the torrent's concatenated data.
    pub offset_in_torrent: i64,
    /// BEP 47 padding file — content is all zeros, no disk file exists.
    pub is_padding: bool,
}

/// Describes the on-disk layout of a torrent's files.
#[derive(Debug, Clone)]
pub struct TorrentLayout {
    pub info_hash: [u8; 20],
    pub piece_length: i64,
    pub total_size: i64,
    pub total_pieces: u32,
    /// Ordered by torrent offset, shared across blocking read tasks.
    pub files: Arc<[LayoutFile]>,
}

impl TorrentLayout {
    pub fn new(
        info_hash: [u8; 20],
        piece_length: i64,
        total_size: i64,
        files: Vec<LayoutFile>,
    ) -> Self {
        let total_pieces = if total_size > 0 && piece_length > 0 {
            u32::try_from(1 + (total_size - 1) / piece_length).unwrap_or(0)
        } else {
            0
        };
        Self {
            info_hash,
            piece_length,
            total_size,
            total_pieces,
            files: files.into(),
        }
    }

    fn piece_range(&self, index: u32) -> Result<Range<i64>> {
        if index >= self.total_pieces {
            bail!("piece index {index} out of range");
        }
        let start = i64::from(index) * self.piece_length;
        let mut end = start.saturating_add(self.piece_length).min(self.total_size);

        // BEP 52: a file may end early and the next one start at the next
        // piece boundary. This implicit alignment gap isn't part of the hash.
        // Explicit BEP 47 padding, in contrast, belongs to the piece.
        let next = self.files.partition_point(|f| f.offset_in_torrent < end);
        if next > 0
            && self
                .files
                .get(next)
                .is_some_and(|f| f.offset_in_torrent == end)
        {
            let last = &self.files[next - 1];
            end = end.min(
                last.offset_in_torrent
                    .checked_add(last.size)
                    .context("file end overflow")?,
            );
        }
        if end <= start {
            bail!("no data for piece {index}");
        }
        Ok(start..end)
    }
}

/// Reads piece data from disk for a given torrent layout.
#[derive(Clone)]
pub struct PieceReader;

impl PieceReader {
    pub fn new() -> Self {
        Self
    }

    /// A peer request must stay inside the one piece it names.
    pub async fn read_block(
        &self,
        layout: &TorrentLayout,
        piece_index: u32,
        offset: u32,
        length: u32,
    ) -> Result<Vec<u8>> {
        let piece = layout.piece_range(piece_index)?;
        let end = i64::from(offset) + i64::from(length);
        if length == 0 || end > piece.end - piece.start {
            bail!("invalid block: piece {piece_index} offset {offset} length {length}");
        }
        Self::read_range(layout, piece.start + i64::from(offset)..piece.start + end).await
    }

    pub async fn read_piece(&self, layout: &TorrentLayout, piece_index: u32) -> Result<Vec<u8>> {
        Self::read_range(layout, layout.piece_range(piece_index)?).await
    }

    async fn read_range(layout: &TorrentLayout, range: Range<i64>) -> Result<Vec<u8>> {
        let files = Arc::clone(&layout.files);
        tokio::task::spawn_blocking(move || Self::read_range_sync(&files, range.start, range.end))
            .await
            .context("spawn_blocking join error")?
    }

    fn read_range_sync(files: &[LayoutFile], abs_start: i64, abs_end: i64) -> Result<Vec<u8>> {
        use std::io::{Read, Seek, SeekFrom};

        let first =
            files.partition_point(|f| f.offset_in_torrent.saturating_add(f.size) <= abs_start);
        let mut result = Vec::new();
        result.try_reserve_exact(usize::try_from(abs_end - abs_start)?)?;
        let mut cursor = abs_start;
        for file in &files[first..] {
            let file_start = file.offset_in_torrent;
            if file_start >= abs_end {
                break;
            }
            let file_end = file_start
                .checked_add(file.size)
                .context("file end overflow")?;
            if file_start.max(abs_start) != cursor || file_end < cursor {
                bail!("non-contiguous file layout at byte {cursor}");
            }
            let end = file_end.min(abs_end);
            let before = result.len();
            result.resize((end - abs_start) as usize, 0);
            if !file.is_padding && cursor < end {
                let mut f = std::fs::File::open(&file.disk_path)
                    .with_context(|| format!("open {:?}", file.disk_path))?;
                f.seek(SeekFrom::Start((cursor - file_start) as u64))
                    .with_context(|| format!("seek {:?}", file.disk_path))?;
                f.read_exact(&mut result[before..])
                    .with_context(|| format!("read {:?}", file.disk_path))?;
            }
            cursor = end;
        }
        if cursor != abs_end {
            bail!("incomplete file layout at byte {cursor}, expected end {abs_end}");
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn make_padding(offset: i64, size: i64) -> LayoutFile {
        LayoutFile {
            file_index: 0,
            disk_path: PathBuf::new(),
            size,
            offset_in_torrent: offset,
            is_padding: true,
        }
    }

    fn make_real_file(path: &std::path::Path, offset: i64, content: &[u8]) -> LayoutFile {
        let mut f = std::fs::File::create(path).unwrap();
        f.write_all(content).unwrap();
        LayoutFile {
            file_index: 0,
            disk_path: path.to_path_buf(),
            size: content.len() as i64,
            offset_in_torrent: offset,
            is_padding: false,
        }
    }

    #[test]
    fn read_entirely_padding() {
        let files = vec![make_padding(0, 1024)];
        let data = PieceReader::read_range_sync(&files, 0, 1024).unwrap();
        assert_eq!(data.len(), 1024);
        assert!(data.iter().all(|&b| b == 0));
    }

    #[test]
    fn read_real_then_padding() {
        let dir = tempfile::tempdir().unwrap();
        let content = vec![0xABu8; 512];
        let real = make_real_file(&dir.path().join("real.bin"), 0, &content);
        let pad = make_padding(512, 512);

        let data = PieceReader::read_range_sync(&[real, pad], 0, 1024).unwrap();
        assert_eq!(&data[..512], &content[..]);
        assert!(data[512..].iter().all(|&b| b == 0));
    }

    #[test]
    fn read_padding_then_real() {
        let dir = tempfile::tempdir().unwrap();
        let content = vec![0xCDu8; 512];
        let pad = make_padding(0, 512);
        let real = make_real_file(&dir.path().join("real.bin"), 512, &content);

        let data = PieceReader::read_range_sync(&[pad, real], 0, 1024).unwrap();
        assert!(data[..512].iter().all(|&b| b == 0));
        assert_eq!(&data[512..], &content[..]);
    }

    #[test]
    fn read_partial_padding_range() {
        let files = vec![make_padding(0, 1024)];
        let data = PieceReader::read_range_sync(&files, 100, 300).unwrap();
        assert_eq!(data.len(), 200);
        assert!(data.iter().all(|&b| b == 0));
    }

    #[test]
    fn read_multi_file_middle_padding() {
        let dir = tempfile::tempdir().unwrap();
        let content_a = vec![0x11u8; 256];
        let content_b = vec![0x22u8; 256];
        let real_a = make_real_file(&dir.path().join("a.bin"), 0, &content_a);
        let pad = make_padding(256, 512);
        let real_b = make_real_file(&dir.path().join("b.bin"), 768, &content_b);

        let data = PieceReader::read_range_sync(&[real_a, pad, real_b], 0, 1024).unwrap();
        assert_eq!(&data[..256], &content_a[..]);
        assert!(data[256..768].iter().all(|&b| b == 0));
        assert_eq!(&data[768..], &content_b[..]);
    }

    #[test]
    fn total_pieces_exact() {
        let layout = TorrentLayout::new([0u8; 20], 1024, 2048, vec![]);
        assert_eq!(layout.total_pieces, 2);
    }

    #[test]
    fn total_pieces_remainder() {
        let layout = TorrentLayout::new([0u8; 20], 1024, 1025, vec![]);
        assert_eq!(layout.total_pieces, 2);
    }

    #[test]
    fn total_pieces_zero() {
        let layout = TorrentLayout::new([0u8; 20], 1024, 0, vec![]);
        assert_eq!(layout.total_pieces, 0);
    }

    #[tokio::test]
    async fn every_block_matches_the_piece_slice_or_fails() {
        let dir = tempfile::tempdir().unwrap();
        let files = vec![
            make_real_file(&dir.path().join("header"), 0, b"abc"),
            make_padding(3, 2),
            make_real_file(&dir.path().join("body"), 5, b"defghij"),
            make_padding(12, 0),
            make_real_file(&dir.path().join("tail"), 12, b"klmnopq"),
        ];
        let expected = b"abc\0\0defghijklmnopq";
        let layout = TorrentLayout::new([0; 20], 8, expected.len() as i64, files);
        let reader = PieceReader::new();
        for (index, piece) in expected.chunks(8).enumerate() {
            let index = index as u32;
            assert_eq!(reader.read_piece(&layout, index).await.unwrap(), piece);
            for offset in 0..=9 {
                for length in 0..=9 {
                    let block = reader.read_block(&layout, index, offset, length).await;
                    let slice = piece
                        .get(offset as usize..(offset + length) as usize)
                        .filter(|b| !b.is_empty());
                    assert_eq!(
                        block.ok().as_deref(),
                        slice,
                        "piece {index}, offset {offset}, length {length}"
                    );
                }
            }
        }
        assert!(reader.read_block(&layout, 0, u32::MAX, 1).await.is_err());
        assert!(reader.read_piece(&layout, u32::MAX).await.is_err());
    }

    #[tokio::test]
    async fn aligned_file_tail_excludes_implicit_gap() {
        let layout = TorrentLayout::new(
            [0; 20],
            16384,
            16385,
            vec![make_padding(0, 8193), make_padding(16384, 1)],
        );
        let reader = PieceReader::new();
        assert_eq!(reader.read_piece(&layout, 0).await.unwrap().len(), 8193);
        assert!(reader.read_block(&layout, 0, 8192, 2).await.is_err());
        assert_eq!(reader.read_piece(&layout, 1).await.unwrap(), [0]);
    }

    #[test]
    fn malformed_ranges_never_return_partial_or_shifted_data() {
        for files in [
            vec![make_padding(0, 7)],
            vec![make_padding(0, 3), make_padding(4, 4)],
            vec![make_padding(0, 5), make_padding(4, 4)],
        ] {
            assert!(PieceReader::read_range_sync(&files, 0, 8).is_err());
        }
    }
}
