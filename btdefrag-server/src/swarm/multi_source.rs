// Cross-swarm piece scheduler - the core differentiator.
//
// For a target file, joins all torrent swarms simultaneously and downloads
// pieces from whichever swarm has availability. Handles piece-length
// mismatches between different torrents via file-relative byte ranges.

use anyhow::{Context, Result};
use log::{info, warn};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;

use crate::db::own::OwnDb;
use crate::storage::piece_reader::{LayoutFile, TorrentLayout};
use crate::storage::piece_writer::PieceWriter;
use crate::swarm::leeching_manager::{
    LeechingSwarmManager, SwarmCommand, SwarmEvent,
};
use crate::swarm::listener::SwarmRoutes;
use crate::swarm::piece_assembler::PieceAssembler;
use crate::torrent::piece_map::file_byte_range_to_pieces;
use crate::tracker::announce_list::AnnounceList;
use crate::tracker::http::TrackerClient;

const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

/// Describes a torrent source for a file download.
#[derive(Debug, Clone)]
pub struct DownloadSource {
    pub info_hash: [u8; 20],
    pub piece_length: i64,
    pub total_size: i64,
    pub file_index: i32,
    pub file_offset_in_torrent: i64,
    pub file_size: i64,
    pub tracker_url_tiers: Vec<Vec<String>>,
    pub piece_hashes: Vec<(i32, [u8; 20])>, // (piece_index, sha1_hash)
    pub layout: TorrentLayout,
    pub meta_version: crate::torrent::v2::TorrentVersion,
}

/// State of a source piece being downloaded.
#[derive(Debug, Clone, PartialEq)]
enum SourcePieceState {
    Pending,
    Downloading,
    Verified,
    Failed,
}

/// Key for a piece from a specific source.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SourcePieceKey {
    info_hash: [u8; 20],
    piece_index: u32,
}

pub struct MultiSourceDownload {
    download_id: i64,
    target_path: PathBuf,
    target_size: i64,
    db: OwnDb,
    piece_writer: PieceWriter,
    cancel: CancellationToken,
    sources: Vec<DownloadSource>,
    swarm_event_rx: mpsc::Receiver<SwarmEvent>,
    swarm_command_txs: HashMap<[u8; 20], mpsc::Sender<SwarmCommand>>,
    // Scheduling state
    source_pieces: HashMap<SourcePieceKey, SourcePieceState>,
    assemblers: HashMap<SourcePieceKey, PieceAssembler>,
    bytes_downloaded: i64,
    bytes_verified: i64,
}

impl MultiSourceDownload {
    /// Create a new multi-source download and spawn leeching swarm managers.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        download_id: i64,
        target_path: PathBuf,
        target_size: i64,
        db: OwnDb,
        piece_writer: PieceWriter,
        cancel: CancellationToken,
        sources: Vec<DownloadSource>,
        tracker_client: Arc<TrackerClient>,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        listen_port: u16,
    ) -> Self {
        let (swarm_event_tx, swarm_event_rx) = mpsc::channel(512);
        let mut swarm_command_txs = HashMap::new();
        let mut source_pieces = HashMap::new();

        for source in &sources {
            let (cmd_tx, cmd_rx) = mpsc::channel(256);
            swarm_command_txs.insert(source.info_hash, cmd_tx);

            // Compute which pieces of this torrent overlap with our target file
            let pieces = file_byte_range_to_pieces(
                source.piece_length,
                source.file_offset_in_torrent,
                0,
                source.file_size,
            );

            for (piece_idx, _, _) in &pieces {
                let key = SourcePieceKey {
                    info_hash: source.info_hash,
                    piece_index: *piece_idx,
                };
                source_pieces.insert(key, SourcePieceState::Pending);
            }

            // Spawn incoming peer channel
            let (incoming_tx, incoming_rx) = mpsc::channel(64);

            // Register route for incoming connections
            let routes_clone = routes.clone();
            let info_hash = source.info_hash;
            tokio::spawn(async move {
                let mut routes = routes_clone.write().await;
                routes.insert(info_hash, incoming_tx);
            });

            let piece_count = source.layout.total_pieces;
            let left = source.total_size as u64; // TODO: subtract verified

            let manager = LeechingSwarmManager::new(
                source.info_hash,
                peer_id,
                tracker_client.clone(),
                AnnounceList::from_tiers(source.tracker_url_tiers.clone()),
                db.clone(),
                listen_port,
                cancel.clone(),
                incoming_rx,
                piece_count,
                left,
                swarm_event_tx.clone(),
                cmd_rx,
                source.meta_version,
            );

            tokio::spawn(async move {
                manager.run().await;
            });
        }

        Self {
            download_id,
            target_path,
            target_size,
            db,
            piece_writer,
            cancel,
            sources,
            swarm_event_rx,
            swarm_command_txs,
            source_pieces,
            assemblers: HashMap::new(),
            bytes_downloaded: 0,
            bytes_verified: 0,
        }
    }

    /// Run the multi-source download loop.
    pub async fn run(mut self) -> Result<()> {
        info!(
            "starting multi-source download {} -> {:?} ({} bytes, {} sources)",
            self.download_id,
            self.target_path,
            self.target_size,
            self.sources.len()
        );

        // Allocate target file
        let target_layout = self.build_target_layout();
        PieceWriter::allocate_files(&target_layout)
            .await
            .context("allocate target file")?;

        self.db
            .update_download_state(self.download_id, "downloading")
            .await?;

        let mut progress_timer = interval(PROGRESS_INTERVAL);
        progress_timer.tick().await;

        // Initial scheduling: request pieces from all sources
        self.schedule_pieces().await;

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    info!("download {} cancelled", self.download_id);
                    self.db.update_download_state(self.download_id, "cancelled").await?;
                    self.shutdown_swarms().await;
                    return Ok(());
                }
                Some(event) = self.swarm_event_rx.recv() => {
                    match event {
                        SwarmEvent::BlockReceived { info_hash, piece_index, offset, data } => {
                            self.handle_block(info_hash, piece_index, offset, data).await?;
                        }
                        SwarmEvent::PieceAvailabilityChanged { .. } => {
                            // Could trigger re-scheduling, but for now just continue
                        }
                        SwarmEvent::PeerConnected { info_hash } => {
                            info!("download {}: peer connected on swarm {}",
                                self.download_id, hex::encode(info_hash));
                            self.schedule_pieces().await;
                        }
                        SwarmEvent::PeerDisconnected { info_hash } => {
                            info!("download {}: peer disconnected from swarm {}",
                                self.download_id, hex::encode(info_hash));
                        }
                    }

                    // Check if complete
                    if self.bytes_verified >= self.target_size {
                        info!("download {} complete!", self.download_id);
                        self.finalize().await?;
                        self.shutdown_swarms().await;
                        return Ok(());
                    }
                }
                _ = progress_timer.tick() => {
                    let verified_count = self.source_pieces.values()
                        .filter(|s| **s == SourcePieceState::Verified).count();
                    let downloading_count = self.source_pieces.values()
                        .filter(|s| **s == SourcePieceState::Downloading).count();
                    let pct = if self.target_size > 0 {
                        self.bytes_verified as f64 / self.target_size as f64 * 100.0
                    } else { 0.0 };
                    info!(
                        "download {}: {:.1}% ({}/{} pieces, {} downloaded, {} verified)",
                        self.download_id, pct,
                        verified_count, self.source_pieces.len(),
                        self.bytes_downloaded, self.bytes_verified,
                    );
                    if downloading_count > 0 && self.bytes_downloaded == 0 {
                        info!(
                            "download {}: {} pieces in Downloading state but 0 bytes received — check peer connections",
                            self.download_id, downloading_count
                        );
                    }
                    let _ = self.db.update_download_progress(
                        self.download_id,
                        self.bytes_downloaded,
                        self.bytes_verified,
                    ).await;
                }
            }
        }
    }

    async fn handle_block(
        &mut self,
        info_hash: [u8; 20],
        piece_index: u32,
        offset: u32,
        data: Vec<u8>,
    ) -> Result<()> {
        let key = SourcePieceKey {
            info_hash,
            piece_index,
        };

        self.bytes_downloaded += data.len() as i64;

        // Get or create assembler
        let source = self
            .sources
            .iter()
            .find(|s| s.info_hash == info_hash);

        let source = match source {
            Some(s) => s,
            None => return Ok(()),
        };

        let piece_length = if piece_index == source.layout.total_pieces - 1 {
            // Last piece may be shorter
            let remainder = source.total_size % source.piece_length;
            if remainder == 0 {
                source.piece_length as u32
            } else {
                remainder as u32
            }
        } else {
            source.piece_length as u32
        };

        let expected_hash = source
            .piece_hashes
            .iter()
            .find(|(idx, _)| *idx == piece_index as i32)
            .map(|(_, hash)| *hash)
            .unwrap_or([0u8; 20]);

        let assembler = self.assemblers.entry(key.clone()).or_insert_with(|| {
            PieceAssembler::new(piece_index, piece_length, expected_hash)
        });

        let complete = assembler.add_block(offset, data);

        if complete {
            if assembler.verify() {
                // Write the file bytes that belong to our target file
                let piece_data = assembler.assemble();
                self.write_piece_to_file(info_hash, piece_index, &piece_data)
                    .await?;

                // Mark as verified
                self.source_pieces
                    .insert(key.clone(), SourcePieceState::Verified);
                self.assemblers.remove(&key);

                // Update verified bytes (approximate — count the file overlap)
                let file_bytes = self.compute_file_bytes_in_piece(info_hash, piece_index);
                self.bytes_verified += file_bytes;

                // Mark piece as have in DB
                let _ = self
                    .db
                    .mark_pieces_have(&info_hash, &[piece_index as i32])
                    .await;

                let verified_count = self.source_pieces.values()
                    .filter(|s| **s == SourcePieceState::Verified).count();
                let total_count = self.source_pieces.len();
                info!(
                    "download {}: piece {} verified ({}/{} pieces, {} bytes verified)",
                    self.download_id,
                    piece_index,
                    verified_count,
                    total_count,
                    self.bytes_verified
                );

                // Schedule more pieces
                self.schedule_pieces().await;
            } else {
                warn!(
                    "download {}: piece {}:{} hash mismatch, re-requesting",
                    self.download_id,
                    hex::encode(info_hash),
                    piece_index
                );
                self.source_pieces
                    .insert(key.clone(), SourcePieceState::Failed);
                self.assemblers.remove(&key);
                // Will be re-scheduled from a different source
                self.schedule_pieces().await;
            }
        }

        Ok(())
    }

    /// Write the portion of a verified piece that belongs to our target file.
    async fn write_piece_to_file(
        &self,
        info_hash: [u8; 20],
        piece_index: u32,
        piece_data: &[u8],
    ) -> Result<()> {
        let source = self
            .sources
            .iter()
            .find(|s| s.info_hash == info_hash)
            .context("source not found")?;

        // Compute the absolute byte range of this piece in the torrent
        let piece_abs_start = piece_index as i64 * source.piece_length;
        let piece_abs_end = (piece_abs_start + piece_data.len() as i64).min(source.total_size);

        // The file's byte range in the torrent
        let file_abs_start = source.file_offset_in_torrent;
        let file_abs_end = source.file_offset_in_torrent + source.file_size;

        // Overlap between piece and file
        let overlap_start = piece_abs_start.max(file_abs_start);
        let overlap_end = piece_abs_end.min(file_abs_end);

        if overlap_start >= overlap_end {
            return Ok(()); // No overlap with target file
        }

        // Offset within the piece data
        let data_offset = (overlap_start - piece_abs_start) as usize;
        let data_len = (overlap_end - overlap_start) as usize;
        let slice = &piece_data[data_offset..data_offset + data_len];

        // Offset within the target file
        let file_write_offset = overlap_start - file_abs_start;

        let target_layout = self.build_target_layout();
        self.piece_writer
            .write_block(&target_layout, 0, file_write_offset as u32, slice)
            .await
            .context("write piece to target file")?;

        Ok(())
    }

    fn compute_file_bytes_in_piece(&self, info_hash: [u8; 20], piece_index: u32) -> i64 {
        let source = match self.sources.iter().find(|s| s.info_hash == info_hash) {
            Some(s) => s,
            None => return 0,
        };

        let piece_abs_start = piece_index as i64 * source.piece_length;
        let piece_length = if piece_index == source.layout.total_pieces - 1 {
            let remainder = source.total_size % source.piece_length;
            if remainder == 0 {
                source.piece_length
            } else {
                remainder
            }
        } else {
            source.piece_length
        };
        let piece_abs_end = piece_abs_start + piece_length;

        let file_abs_start = source.file_offset_in_torrent;
        let file_abs_end = source.file_offset_in_torrent + source.file_size;

        let overlap_start = piece_abs_start.max(file_abs_start);
        let overlap_end = piece_abs_end.min(file_abs_end);

        if overlap_start < overlap_end {
            overlap_end - overlap_start
        } else {
            0
        }
    }

    /// Schedule pending pieces across available swarms.
    async fn schedule_pieces(&mut self) {
        // Collect pieces that need scheduling
        let pending: Vec<SourcePieceKey> = self
            .source_pieces
            .iter()
            .filter(|(_, state)| **state == SourcePieceState::Pending || **state == SourcePieceState::Failed)
            .map(|(key, _)| key.clone())
            .collect();

        if !pending.is_empty() {
            let downloading = self.source_pieces.values()
                .filter(|s| **s == SourcePieceState::Downloading).count();
            let verified = self.source_pieces.values()
                .filter(|s| **s == SourcePieceState::Verified).count();
            info!(
                "download {}: scheduling {} pending pieces ({} downloading, {}/{} verified)",
                self.download_id, pending.len(), downloading, verified, self.source_pieces.len()
            );
        }

        for key in pending {
            // Skip if already downloading from another source for same byte range
            if self.assemblers.contains_key(&key) {
                continue;
            }

            let source = match self.sources.iter().find(|s| s.info_hash == key.info_hash) {
                Some(s) => s,
                None => continue,
            };

            // Get the piece length for this piece
            let piece_length = if key.piece_index == source.layout.total_pieces - 1 {
                let remainder = source.total_size % source.piece_length;
                if remainder == 0 {
                    source.piece_length as u32
                } else {
                    remainder as u32
                }
            } else {
                source.piece_length as u32
            };

            let expected_hash = source
                .piece_hashes
                .iter()
                .find(|(idx, _)| *idx == key.piece_index as i32)
                .map(|(_, hash)| *hash)
                .unwrap_or([0u8; 20]);

            // Create assembler and request all blocks
            let assembler = PieceAssembler::new(key.piece_index, piece_length, expected_hash);
            let blocks = assembler.all_blocks();

            if let Some(cmd_tx) = self.swarm_command_txs.get(&key.info_hash) {
                for (offset, length) in &blocks {
                    let _ = cmd_tx
                        .send(SwarmCommand::RequestBlock {
                            piece_index: key.piece_index,
                            offset: *offset,
                            length: *length,
                        })
                        .await;
                }
            }

            self.assemblers.insert(key.clone(), assembler);
            self.source_pieces
                .insert(key, SourcePieceState::Downloading);
        }
    }

    /// Finalize download: verify SHA-256, register as managed file, mark complete.
    async fn finalize(&mut self) -> Result<()> {
        // Compute SHA-256 of the target file
        let target_path = self.target_path.clone();
        let sha256 = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            use std::io::Read;
            let mut file = std::fs::File::open(&target_path)
                .with_context(|| format!("open {:?}", target_path))?;
            let mut hasher = Sha256::new();
            let mut buf = vec![0u8; 256 * 1024];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(hasher.finalize().to_vec())
        })
        .await
        .context("spawn_blocking join error")??;

        // Register as managed file
        let file_id = self
            .db
            .upsert_managed_file(&sha256, self.target_size)
            .await?;

        // Register file location so the downloaded file is tracked
        let target_path = self.target_path.clone();
        let (inode, device) = tokio::task::spawn_blocking(move || -> Result<(i64, i64)> {
            use std::os::unix::fs::MetadataExt;
            let meta = std::fs::metadata(&target_path)
                .with_context(|| format!("metadata for {:?}", target_path))?;
            Ok((meta.ino() as i64, meta.dev() as i64))
        })
        .await
        .context("spawn_blocking join error")??;

        self.db
            .upsert_file_location(
                file_id,
                self.target_path.to_str().unwrap_or_default(),
                inode,
                device,
            )
            .await?;

        // Complete the download
        self.db
            .complete_download(self.download_id, file_id)
            .await?;

        info!(
            "download {} finalized: file_id={}, sha256={}",
            self.download_id,
            file_id,
            hex::encode(&sha256)
        );

        Ok(())
    }

    async fn shutdown_swarms(&self) {
        for cmd_tx in self.swarm_command_txs.values() {
            let _ = cmd_tx.send(SwarmCommand::Shutdown).await;
        }
    }

    /// Build a simple layout for writing to the target file.
    fn build_target_layout(&self) -> TorrentLayout {
        TorrentLayout::new(
            [0u8; 20],
            self.target_size, // Single "piece" = entire file
            self.target_size,
            vec![LayoutFile {
                file_index: 0,
                disk_path: self.target_path.clone(),
                size: self.target_size,
                offset_in_torrent: 0,
                is_padding: false,
            }],
        )
    }
}
