// Piece writer: writes piece data to disk files for downloading.
//
// Mirrors PieceReader — handles multi-file torrents where a single piece may
// span file boundaries.

use anyhow::{Context, Result};

use crate::storage::piece_reader::{LayoutFile, TorrentLayout};

/// Writes piece/block data to disk for a given torrent layout.
#[derive(Clone)]
pub struct PieceWriter;

impl PieceWriter {
    pub fn new() -> Self {
        Self
    }

    /// Write a block of data at a given piece offset. Uses spawn_blocking for disk I/O.
    pub async fn write_block(
        &self,
        layout: &TorrentLayout,
        piece_index: u32,
        offset: u32,
        data: &[u8],
    ) -> Result<()> {
        let abs_start = piece_index as i64 * layout.piece_length + offset as i64;
        let files = layout.files.clone();
        let data = data.to_vec();
        tokio::task::spawn_blocking(move || Self::write_range_sync(&files, abs_start, &data))
            .await
            .context("spawn_blocking join error")?
    }

    /// Pre-create all files at correct sizes (sparse if supported).
    pub async fn allocate_files(layout: &TorrentLayout) -> Result<()> {
        let files = layout.files.clone();
        tokio::task::spawn_blocking(move || {
            for file in &files {
                if let Some(parent) = file.disk_path.parent() {
                    std::fs::create_dir_all(parent)
                        .with_context(|| format!("create dirs for {:?}", file.disk_path))?;
                }
                let f = std::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&file.disk_path)
                    .with_context(|| format!("create {:?}", file.disk_path))?;
                f.set_len(file.size as u64)
                    .with_context(|| format!("set_len {:?}", file.disk_path))?;
            }
            Ok(())
        })
        .await
        .context("spawn_blocking join error")?
    }

    fn write_range_sync(files: &[LayoutFile], abs_start: i64, data: &[u8]) -> Result<()> {
        use std::io::{Seek, SeekFrom, Write};

        let abs_end = abs_start + data.len() as i64;
        let mut written = 0usize;

        for file in files {
            let file_start = file.offset_in_torrent;
            let file_end = file.offset_in_torrent + file.size;

            if file_end <= abs_start {
                continue;
            }
            if file_start >= abs_end {
                break;
            }

            let overlap_start = abs_start.max(file_start);
            let overlap_end = abs_end.min(file_end);
            let write_offset = overlap_start - file_start;
            let write_len = (overlap_end - overlap_start) as usize;

            if let Some(parent) = file.disk_path.parent() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("create dirs for {:?}", file.disk_path))?;
            }

            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&file.disk_path)
                .with_context(|| format!("open {:?}", file.disk_path))?;

            f.seek(SeekFrom::Start(write_offset as u64))
                .with_context(|| format!("seek {:?}", file.disk_path))?;

            f.write_all(&data[written..written + write_len])
                .with_context(|| format!("write {:?}", file.disk_path))?;

            written += write_len;
        }

        Ok(())
    }
}
