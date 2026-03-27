// Piece reader: reads piece data from disk files for serving to peers.
//
// Handles multi-file torrents where a single piece may span file boundaries.

use anyhow::{Context, Result, bail};
use std::path::PathBuf;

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
    pub files: Vec<LayoutFile>,
}

impl TorrentLayout {
    pub fn new(
        info_hash: [u8; 20],
        piece_length: i64,
        total_size: i64,
        files: Vec<LayoutFile>,
    ) -> Self {
        let total_pieces = if total_size == 0 {
            0
        } else {
            ((total_size + piece_length - 1) / piece_length) as u32
        };
        Self {
            info_hash,
            piece_length,
            total_size,
            total_pieces,
            files,
        }
    }
}

/// Reads piece data from disk for a given torrent layout.
#[derive(Clone)]
pub struct PieceReader;

impl PieceReader {
    pub fn new() -> Self {
        Self
    }

    /// Read a block of data from a piece. Uses spawn_blocking for disk I/O.
    pub async fn read_block(
        &self,
        layout: &TorrentLayout,
        piece_index: u32,
        offset: u32,
        length: u32,
    ) -> Result<Vec<u8>> {
        let piece_start = piece_index as i64 * layout.piece_length + offset as i64;
        let piece_end = piece_start + length as i64;

        if piece_end > layout.total_size {
            bail!(
                "read beyond torrent size: piece {piece_index} offset {offset} length {length}"
            );
        }

        let files = layout.files.clone();
        let data = tokio::task::spawn_blocking(move || {
            Self::read_range_sync(&files, piece_start, piece_end)
        })
        .await
        .context("spawn_blocking join error")??;

        Ok(data)
    }

    /// Read an entire piece. Uses spawn_blocking for disk I/O.
    pub async fn read_piece(&self, layout: &TorrentLayout, piece_index: u32) -> Result<Vec<u8>> {
        let piece_start = piece_index as i64 * layout.piece_length;
        let piece_end = (piece_start + layout.piece_length).min(layout.total_size);

        if piece_start >= layout.total_size {
            bail!("piece index {piece_index} out of range");
        }

        let files = layout.files.clone();
        let data = tokio::task::spawn_blocking(move || {
            Self::read_range_sync(&files, piece_start, piece_end)
        })
        .await
        .context("spawn_blocking join error")??;

        Ok(data)
    }

    fn read_range_sync(files: &[LayoutFile], abs_start: i64, abs_end: i64) -> Result<Vec<u8>> {
        use std::io::{Read, Seek, SeekFrom};

        let total_len = (abs_end - abs_start) as usize;
        let mut result = Vec::with_capacity(total_len);

        for file in files {
            let file_start = file.offset_in_torrent;
            let file_end = file.offset_in_torrent + file.size;

            // Skip files before our range
            if file_end <= abs_start {
                continue;
            }
            // Stop if past our range
            if file_start >= abs_end {
                break;
            }

            let overlap_start = abs_start.max(file_start);
            let overlap_end = abs_end.min(file_end);
            let read_len = (overlap_end - overlap_start) as usize;

            // Padding files (BEP 47) contribute zeros — no disk read needed
            if file.is_padding {
                let before = result.len();
                result.resize(before + read_len, 0);
                continue;
            }

            let read_offset = overlap_start - file_start;

            let mut f = std::fs::File::open(&file.disk_path)
                .with_context(|| format!("open {:?}", file.disk_path))?;
            f.seek(SeekFrom::Start(read_offset as u64))
                .with_context(|| format!("seek {:?}", file.disk_path))?;

            let before = result.len();
            result.resize(before + read_len, 0);
            f.read_exact(&mut result[before..])
                .with_context(|| format!("read {:?}", file.disk_path))?;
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
}
