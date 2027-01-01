//! Reads across torrent file boundaries, including explicit padding and implicit alignment gaps.

pub(crate) mod upload;

use crate::bep::{bep_0003::bitfield::Bitfield, bep_0052::metainfo::TorrentVersion};
use anyhow::{Context, Result, bail};
use std::{ops::Range, path::PathBuf, sync::Arc};

/// A metainfo entry and its current disk location, if known.
#[derive(Debug, Clone)]
pub struct TorrentFile {
    pub file_index: i32,
    pub path: String,
    pub size: i64,
    pub disk_path: String,
    pub is_padding: bool,
}

/// A file within a torrent layout, with its resolved disk path and position.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    piece_length: i64,
    /// End of the last file in piece address space, including gaps between files.
    end_offset: i64,
    pub total_pieces: u32,
    /// Ordered by torrent offset, shared across blocking read tasks.
    pub files: Arc<[LayoutFile]>,
}

impl TorrentLayout {
    /// Imports and restored swarms share one address space. An implicit BEP 52
    /// gap advances the next file's start without contributing any piece bytes.
    pub fn from_resolved(
        info_hash: [u8; 20],
        piece_length: i64,
        version: TorrentVersion,
        files: Vec<TorrentFile>,
    ) -> Self {
        let alignment = version.implicit_alignment(piece_length);
        let mut end = 0;
        let mut layout = Vec::with_capacity(files.len());
        for file in files {
            if file.size > 0
                && let Some(alignment) = alignment
            {
                end = alignment.aligned_end(end);
            }
            layout.push(LayoutFile {
                file_index: file.file_index,
                disk_path: PathBuf::from(file.disk_path),
                size: file.size,
                offset_in_torrent: end,
                is_padding: file.is_padding,
            });
            end += file.size;
        }
        Self::new(info_hash, piece_length, end, layout)
    }

    fn new(
        info_hash: [u8; 20],
        piece_length: i64,
        end_offset: i64,
        files: Vec<LayoutFile>,
    ) -> Self {
        let total_pieces = if end_offset > 0 && piece_length > 0 {
            u32::try_from(1 + (end_offset - 1) / piece_length).unwrap_or(0)
        } else {
            0
        };
        Self {
            info_hash,
            piece_length,
            end_offset,
            total_pieces,
            files: files.into(),
        }
    }

    /// Substitute one file for a fill operation without changing piece boundaries.
    pub fn with_disk_path(&self, file_index: i32, path: PathBuf) -> Result<Self> {
        let mut layout = self.clone();
        let file = Arc::make_mut(&mut layout.files)
            .iter_mut()
            .find(|f| f.file_index == file_index)
            .context("file missing from torrent layout")?;
        file.disk_path = path;
        Ok(layout)
    }

    /// Mask every piece touching a changed path, including both shared edges.
    pub(crate) fn without_paths(
        &self,
        paths: &std::collections::HashSet<String>,
        available: &Bitfield,
    ) -> Option<Bitfield> {
        let mut changed = None;
        for file in self.files.iter() {
            if file.is_padding
                || file.size == 0
                || !file
                    .disk_path
                    .to_str()
                    .is_some_and(|path| paths.contains(path))
            {
                continue;
            }
            let first = file.offset_in_torrent / self.piece_length;
            let last = (file.offset_in_torrent + file.size - 1) / self.piece_length;
            for piece in first..=last {
                if available.contains(piece as u32) {
                    changed
                        .get_or_insert_with(|| available.clone())
                        .clear(piece as u32);
                }
            }
        }
        changed
    }

    /// Tracker announces count the same bytes a peer can request. Each v2 file
    /// can have a short final piece, including files in the middle of a torrent.
    pub fn bytes_left(&self, have: &Bitfield) -> Result<u64> {
        let mut missing = 0;
        for index in 0..self.total_pieces {
            if !have.contains(index) {
                let piece = self.piece_range(index)?;
                missing += (piece.end - piece.start) as u64;
            }
        }
        Ok(missing)
    }

    pub(crate) fn piece_size(&self, index: u32) -> Result<u32> {
        let range = self.piece_range(index)?;
        Ok(u32::try_from(range.end - range.start)?)
    }

    fn piece_range(&self, index: u32) -> Result<Range<i64>> {
        if index >= self.total_pieces {
            bail!("piece index {index} out of range");
        }
        let start = i64::from(index) * self.piece_length;
        let mut end = start.saturating_add(self.piece_length).min(self.end_offset);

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

    /// A peer request must stay inside the one piece it names.
    pub async fn read_block(&self, piece_index: u32, offset: u32, length: u32) -> Result<Vec<u8>> {
        self.read_range(self.block_range(piece_index, offset, length)?)
            .await
    }

    /// A read crossing an update remains valid when every file supplying
    /// this particular block still maps the same bytes to the same path.
    pub(crate) fn same_block(&self, current: &Self, index: u32, begin: u32, length: u32) -> bool {
        let Ok(range) = self.block_range(index, begin, length) else {
            return false;
        };
        self.info_hash == current.info_hash
            && current
                .block_range(index, begin, length)
                .is_ok_and(|r| r == range)
            && self.covering(&range).eq(current.covering(&range))
    }

    /// Only pieces crossing a file boundary with all their inputs mapped.
    pub(crate) fn shared_pieces(
        &self,
        published: Option<std::ops::RangeInclusive<u32>>,
    ) -> Vec<u32> {
        if self.total_pieces == 0 {
            return Vec::new();
        }
        let mut candidates = match published {
            Some(range) if range.is_empty() => return Vec::new(),
            Some(range) => vec![*range.start(), *range.end()],
            None => self
                .files
                .iter()
                .filter(|file| file.size > 0 && file.offset_in_torrent % self.piece_length != 0)
                .map(|file| (file.offset_in_torrent / self.piece_length) as u32)
                .collect(),
        };
        candidates.dedup();
        candidates.retain(|&index| {
            let Ok(range) = self.piece_range(index) else {
                return false;
            };
            let mut count = 0;
            for file in self.covering(&range).filter(|f| f.size > 0) {
                if !file.is_padding && file.disk_path.as_os_str().is_empty() {
                    return false;
                }
                count += 1;
            }
            count > 1
        });
        candidates
    }

    fn covering(&self, range: &Range<i64>) -> impl Iterator<Item = &LayoutFile> {
        let first = self
            .files
            .partition_point(|f| f.offset_in_torrent.saturating_add(f.size) <= range.start);
        let end = range.end;
        self.files[first..]
            .iter()
            .take_while(move |file| file.offset_in_torrent < end)
    }

    fn block_range(&self, piece_index: u32, offset: u32, length: u32) -> Result<Range<i64>> {
        let piece = self.piece_range(piece_index)?;
        let end = i64::from(offset) + i64::from(length);
        if length == 0 || end > piece.end - piece.start {
            bail!("invalid block: piece {piece_index} offset {offset} length {length}");
        }
        Ok(piece.start + i64::from(offset)..piece.start + end)
    }

    /// All contributors, including both sides of a shared edge, must
    /// supply their entire part of the piece.
    pub(crate) fn available_range(
        &self,
        index: u32,
        extent: impl Fn(i32) -> Option<i64>,
    ) -> Result<Option<Range<i64>>> {
        let range = self.piece_range(index)?;
        for file in self.covering(&range) {
            let end = range.end.min(file.offset_in_torrent + file.size) - file.offset_in_torrent;
            if !file.is_padding
                && file.size > 0
                && extent(file.file_index).is_none_or(|bytes| bytes < end)
            {
                return Ok(None);
            }
        }
        Ok(Some(range))
    }

    /// Skip known holes and truncations. An I/O failure inside a recorded
    /// extent must not masquerade as a missing piece.
    pub(crate) fn read_available_piece(
        &self,
        index: u32,
        extent: impl Fn(i32) -> Option<i64>,
    ) -> Result<Option<Vec<u8>>> {
        self.available_range(index, extent)?
            .map(|range| self.read_range_sync(range))
            .transpose()
    }

    /// For callers already on a blocking thread, e.g. a budgeted
    /// read-and-verify task. Same coverage and gap rules as read_piece.
    pub(crate) fn read_piece_sync(&self, index: u32) -> Result<Vec<u8>> {
        self.read_range_sync(self.piece_range(index)?)
    }

    pub async fn read_piece(&self, piece_index: u32) -> Result<Vec<u8>> {
        self.read_range(self.piece_range(piece_index)?).await
    }

    async fn read_range(&self, range: Range<i64>) -> Result<Vec<u8>> {
        let layout = self.clone();
        tokio::task::spawn_blocking(move || layout.read_range_sync(range))
            .await
            .context("spawn_blocking join error")?
    }

    fn read_range_sync(&self, range: Range<i64>) -> Result<Vec<u8>> {
        let abs_start = range.start;
        let abs_end = range.end;
        use std::io::{Read, Seek, SeekFrom};

        let mut result = Vec::new();
        result.try_reserve_exact(usize::try_from(abs_end - abs_start)?)?;
        let mut cursor = abs_start;
        for file in self.covering(&range) {
            let file_start = file.offset_in_torrent;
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
    fn shared_piece_edges_match_concatenated_file_owners() {
        for a in 0..=6 {
            for b in 1..=9 {
                for c in 0..=6 {
                    let sizes = [a, b, c];
                    let layout = TorrentLayout::from_resolved(
                        [0; 20],
                        4,
                        TorrentVersion::V1Only,
                        sizes
                            .into_iter()
                            .enumerate()
                            .map(|(i, size)| TorrentFile {
                                file_index: i as i32,
                                path: i.to_string(),
                                size: size as i64,
                                disk_path: i.to_string(),
                                is_padding: false,
                            })
                            .collect(),
                    );
                    let owners = sizes
                        .into_iter()
                        .enumerate()
                        .flat_map(|(i, size)| std::iter::repeat_n(i, size))
                        .collect::<Vec<_>>();
                    let have = Bitfield::from_indices(
                        layout.total_pieces,
                        &(0..layout.total_pieces as i32).collect::<Vec<_>>(),
                    );
                    let changed = std::collections::HashSet::from(["1".to_owned()]);
                    let have = layout.without_paths(&changed, &have).unwrap();
                    assert!(layout.without_paths(&changed, &have).is_none());
                    for (piece, bytes) in owners.chunks(4).enumerate() {
                        assert_eq!(
                            have.contains(piece as u32),
                            !bytes.contains(&1),
                            "{sizes:?}"
                        );
                    }
                    let shared = owners
                        .chunks(4)
                        .enumerate()
                        .filter(|(_, chunk)| chunk.first() != chunk.last());
                    let all = shared.clone().map(|(i, _)| i as u32).collect::<Vec<_>>();
                    let middle = shared
                        .filter(|(_, chunk)| chunk.contains(&1))
                        .map(|(i, _)| i as u32)
                        .collect::<Vec<_>>();
                    assert_eq!(layout.shared_pieces(None), all);
                    assert_eq!(
                        layout.shared_pieces(Some((a / 4) as u32..=((a + b - 1) / 4) as u32)),
                        middle
                    );
                }
            }
        }
    }

    #[test]
    fn rerouting_affects_only_blocks_that_overlap_the_new_path() {
        let original = TorrentLayout::from_resolved(
            [0; 20],
            8,
            TorrentVersion::V1Only,
            (0..4)
                .map(|file_index| TorrentFile {
                    file_index,
                    path: file_index.to_string(),
                    size: 4,
                    disk_path: file_index.to_string(),
                    is_padding: false,
                })
                .collect(),
        );
        for file in 0..4 {
            let changed = original.with_disk_path(file, "replacement".into()).unwrap();
            for piece in 0..2 {
                for begin in 0..8 {
                    for len in 1..=8 - begin {
                        let start = piece * 8 + begin;
                        let touches = (start..start + len).any(|byte| byte / 4 == file as u32);
                        assert_eq!(original.same_block(&changed, piece, begin, len), !touches);
                    }
                }
            }
        }
    }

    #[test]
    fn read_entirely_padding() {
        let files = vec![make_padding(0, 1024)];
        let data = TorrentLayout::new([0; 20], 1024, 1024, files)
            .read_range_sync(0..1024)
            .unwrap();
        assert_eq!(data.len(), 1024);
        assert!(data.iter().all(|&b| b == 0));
    }

    #[test]
    fn read_real_then_padding() {
        let dir = tempfile::tempdir().unwrap();
        let content = vec![0xABu8; 512];
        let real = make_real_file(&dir.path().join("real.bin"), 0, &content);
        let pad = make_padding(512, 512);

        let data = TorrentLayout::new([0; 20], 1024, 1024, vec![real, pad])
            .read_range_sync(0..1024)
            .unwrap();
        assert_eq!(&data[..512], &content[..]);
        assert!(data[512..].iter().all(|&b| b == 0));
    }

    #[test]
    fn read_padding_then_real() {
        let dir = tempfile::tempdir().unwrap();
        let content = vec![0xCDu8; 512];
        let pad = make_padding(0, 512);
        let real = make_real_file(&dir.path().join("real.bin"), 512, &content);

        let data = TorrentLayout::new([0; 20], 1024, 1024, vec![pad, real])
            .read_range_sync(0..1024)
            .unwrap();
        assert!(data[..512].iter().all(|&b| b == 0));
        assert_eq!(&data[512..], &content[..]);
    }

    #[test]
    fn read_partial_padding_range() {
        let files = vec![make_padding(0, 1024)];
        let data = TorrentLayout::new([0; 20], 1024, 1024, files)
            .read_range_sync(100..300)
            .unwrap();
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

        let data = TorrentLayout::new([0; 20], 1024, 1024, vec![real_a, pad, real_b])
            .read_range_sync(0..1024)
            .unwrap();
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
        for (index, piece) in expected.chunks(8).enumerate() {
            let index = index as u32;
            assert_eq!(layout.read_piece(index).await.unwrap(), piece);
            for offset in 0..=9 {
                for length in 0..=9 {
                    let block = layout.read_block(index, offset, length).await;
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
        assert!(layout.read_block(0, u32::MAX, 1).await.is_err());
        assert!(layout.read_piece(u32::MAX).await.is_err());
    }

    #[tokio::test]
    async fn aligned_file_tail_excludes_implicit_gap() {
        let layout = TorrentLayout::new(
            [0; 20],
            16384,
            16385,
            vec![make_padding(0, 8193), make_padding(16384, 1)],
        );
        assert_eq!(layout.read_piece(0).await.unwrap().len(), 8193);
        assert!(layout.read_block(0, 8192, 2).await.is_err());
        assert_eq!(layout.read_piece(1).await.unwrap(), [0]);
    }

    #[test]
    fn malformed_ranges_never_return_partial_or_shifted_data() {
        for files in [
            vec![make_padding(0, 7)],
            vec![make_padding(0, 3), make_padding(4, 4)],
            vec![make_padding(0, 5), make_padding(4, 4)],
        ] {
            assert!(
                TorrentLayout::new([0; 20], 8, 8, files)
                    .read_range_sync(0..8)
                    .is_err()
            );
        }
    }
}
