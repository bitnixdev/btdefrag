// Top-level coordinator for all active downloads.
//
// Owns MultiSourceDownload instances and manages their lifecycle.

use anyhow::{Context, Result};
use log::info;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::db::own::OwnDb;
use crate::torrent::v2::TorrentVersion;
use crate::storage::piece_reader::{LayoutFile, TorrentLayout};
use crate::storage::piece_writer::PieceWriter;
use crate::swarm::listener::SwarmRoutes;
use crate::swarm::multi_source::{DownloadSource, MultiSourceDownload};
use crate::tracker::http::TrackerClient;

struct ActiveDownload {
    download_id: i64,
    cancel: CancellationToken,
    target_path: String,
    target_size: i64,
}

pub struct DownloadCoordinator {
    db: OwnDb,
    piece_writer: PieceWriter,
    tracker_client: Arc<TrackerClient>,
    peer_id: [u8; 20],
    listen_port: u16,
    routes: SwarmRoutes,
    active_downloads: HashMap<i64, ActiveDownload>,
}

/// Info about a download for listing.
pub struct DownloadStatus {
    pub download_id: i64,
    pub target_path: String,
    pub target_size: i64,
    pub state: String,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
    pub source_count: i32,
    pub peers_connected: i32,
}

/// Source membership info for starting a download.
pub struct SourceMembership {
    pub info_hash: [u8; 20],
    pub file_index: i32,
    pub torrent_path: String,
}

impl DownloadCoordinator {
    pub fn new(
        db: OwnDb,
        tracker_client: Arc<TrackerClient>,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        listen_port: u16,
    ) -> Self {
        Self {
            db,
            piece_writer: PieceWriter::new(),
            tracker_client,
            peer_id,
            listen_port,
            routes,
            active_downloads: HashMap::new(),
        }
    }

    /// Start a new file download from multiple sources.
    pub async fn start_download(
        &mut self,
        target_path: &str,
        target_size: i64,
        memberships: Vec<SourceMembership>,
    ) -> Result<i64> {
        // Create download record
        let download_id = self.db.create_download(target_path, target_size).await?;

        // Build sources from memberships
        let mut sources = Vec::new();
        for membership in &memberships {
            // Parse the torrent to get piece hashes and layout
            let torrent =
                lava_torrent::torrent::v1::Torrent::read_from_file(&membership.torrent_path)
                    .with_context(|| {
                        format!("read torrent: {}", membership.torrent_path)
                    })?;

            let piece_length = torrent.piece_length;
            let total_size: i64 = if let Some(ref files) = torrent.files {
                files.iter().map(|f| f.length).sum()
            } else {
                torrent.length
            };

            let piece_hashes: Vec<(i32, [u8; 20])> = torrent
                .pieces
                .iter()
                .enumerate()
                .map(|(i, p)| {
                    let mut h = [0u8; 20];
                    h.copy_from_slice(&p[..20]);
                    (i as i32, h)
                })
                .collect();

            // BEP 12: preserve tier structure for proper announce ordering
            let tracker_url_tiers: Vec<Vec<String>> = if let Some(ref announce_list) = torrent.announce_list {
                let tiers: Vec<Vec<String>> = announce_list
                    .iter()
                    .filter(|tier| !tier.is_empty())
                    .cloned()
                    .collect();
                if !tiers.is_empty() {
                    tiers
                } else if let Some(ref announce) = torrent.announce {
                    vec![vec![announce.clone()]]
                } else {
                    vec![]
                }
            } else if let Some(ref announce) = torrent.announce {
                vec![vec![announce.clone()]]
            } else {
                vec![]
            };

            // Build file layout
            let mut layout_files = Vec::new();
            let mut offset = 0i64;
            let mut file_offset_in_torrent = 0i64;
            let mut file_size = target_size;

            if let Some(ref files) = torrent.files {
                for (i, f) in files.iter().enumerate() {
                    if i as i32 == membership.file_index {
                        file_offset_in_torrent = offset;
                        file_size = f.length;
                    }
                    layout_files.push(LayoutFile {
                        file_index: i as i32,
                        disk_path: PathBuf::from(format!(
                            "/tmp/btdefrag-download-{}/{}",
                            download_id,
                            f.path.to_string_lossy()
                        )),
                        size: f.length,
                        offset_in_torrent: offset,
                        is_padding: false,
                    });
                    offset += f.length;
                }
            } else {
                file_offset_in_torrent = 0;
                file_size = torrent.length;
                layout_files.push(LayoutFile {
                    file_index: 0,
                    disk_path: PathBuf::from(target_path),
                    size: torrent.length,
                    offset_in_torrent: 0,
                    is_padding: false,
                });
            }

            let layout = TorrentLayout::new(
                membership.info_hash,
                piece_length,
                total_size,
                layout_files,
            );

            // Create download source record
            self.db
                .create_download_source(
                    download_id,
                    &membership.info_hash,
                    membership.file_index,
                    file_offset_in_torrent,
                )
                .await?;

            // BEP 9: extract raw info dict for metadata serving
            let raw_torrent_bytes = std::fs::read(&membership.torrent_path)
                .with_context(|| format!("failed to re-read torrent file: {}", membership.torrent_path))?;
            let info_dict_bytes = crate::torrent::info_dict::extract_raw_info_dict(&raw_torrent_bytes).ok();

            // Ensure torrent is in DB
            self.db
                .upsert_torrent(
                    &membership.info_hash,
                    &torrent.name,
                    piece_length,
                    total_size,
                    &tracker_url_tiers,
                    &self.peer_id,
                    self.listen_port as i32,
                    info_dict_bytes.as_deref(),
                    None,
                    TorrentVersion::V1Only,
                )
                .await?;

            // Update left_bytes
            self.db
                .update_torrent_left(&membership.info_hash, total_size)
                .await?;

            sources.push(DownloadSource {
                info_hash: membership.info_hash,
                piece_length,
                total_size,
                file_index: membership.file_index,
                file_offset_in_torrent,
                file_size,
                tracker_url_tiers,
                piece_hashes,
                layout,
                meta_version: TorrentVersion::V1Only,
            });
        }

        let source_count = sources.len();
        let cancel = CancellationToken::new();

        let download = MultiSourceDownload::new(
            download_id,
            PathBuf::from(target_path),
            target_size,
            self.db.clone(),
            self.piece_writer.clone(),
            cancel.clone(),
            sources,
            self.tracker_client.clone(),
            self.routes.clone(),
            self.peer_id,
            self.listen_port,
        );

        self.active_downloads.insert(
            download_id,
            ActiveDownload {
                download_id,
                cancel,
                target_path: target_path.to_string(),
                target_size,
            },
        );

        // Spawn the download task
        tokio::spawn(async move {
            if let Err(e) = download.run().await {
                log::error!("download {} failed: {e:#}", download_id);
            }
        });

        info!(
            "started download {} -> {} ({} sources)",
            download_id, target_path, source_count
        );

        Ok(download_id)
    }

    /// Start a file download using torrent metadata already stored in the database.
    pub async fn start_download_from_db(
        &mut self,
        info_hash: &[u8; 20],
        file_index: i32,
        target_path: &str,
    ) -> Result<i64> {
        let torrent = self
            .db
            .get_torrent_info(info_hash)
            .await?
            .context("torrent not found in DB")?;

        let piece_hashes = self.db.get_piece_hashes(info_hash).await?;
        let file_sizes = self.db.get_torrent_file_sizes(info_hash).await?;

        // Compute file offset and size from the file list
        let mut file_offset_in_torrent = 0i64;
        let mut target_file_size = 0i64;
        let mut layout_files = Vec::new();
        let mut offset = 0i64;

        for (idx, size) in &file_sizes {
            if *idx == file_index {
                file_offset_in_torrent = offset;
                target_file_size = *size;
            }
            layout_files.push(LayoutFile {
                file_index: *idx,
                disk_path: if *idx == file_index {
                    PathBuf::from(target_path)
                } else {
                    PathBuf::new()
                },
                size: *size,
                offset_in_torrent: offset,
                is_padding: false,
            });
            offset += size;
        }

        if target_file_size == 0 {
            anyhow::bail!("file_index {} not found in torrent", file_index);
        }

        let download_id = self.db.create_download(target_path, target_file_size).await?;

        let layout = TorrentLayout::new(
            *info_hash,
            torrent.piece_length,
            torrent.total_size,
            layout_files,
        );

        self.db
            .create_download_source(
                download_id,
                info_hash,
                file_index,
                file_offset_in_torrent,
            )
            .await?;

        let source = DownloadSource {
            info_hash: *info_hash,
            piece_length: torrent.piece_length,
            total_size: torrent.total_size,
            file_index,
            file_offset_in_torrent,
            file_size: target_file_size,
            tracker_url_tiers: torrent.tracker_url_tiers,
            piece_hashes,
            layout,
            meta_version: torrent.meta_version,
        };

        let sources = vec![source];
        let source_count = sources.len();
        let cancel = CancellationToken::new();

        let download = MultiSourceDownload::new(
            download_id,
            PathBuf::from(target_path),
            target_file_size,
            self.db.clone(),
            self.piece_writer.clone(),
            cancel.clone(),
            sources,
            self.tracker_client.clone(),
            self.routes.clone(),
            self.peer_id,
            self.listen_port,
        );

        self.active_downloads.insert(
            download_id,
            ActiveDownload {
                download_id,
                cancel,
                target_path: target_path.to_string(),
                target_size: target_file_size,
            },
        );

        tokio::spawn(async move {
            if let Err(e) = download.run().await {
                log::error!("download {} failed: {e:#}", download_id);
            }
        });

        info!(
            "started DB download {} -> {} ({} sources)",
            download_id, target_path, source_count
        );

        Ok(download_id)
    }

    /// Resume all downloads that are in "downloading" state.
    pub async fn resume_downloads(&mut self) -> Result<usize> {
        let rows = self.db.get_active_downloads().await?;
        let mut resumed = 0;

        for row in &rows {
            if row.state != "downloading" {
                continue;
            }
            if self.active_downloads.contains_key(&row.id) {
                continue;
            }

            let sources_rows = self.db.get_download_sources(row.id).await?;
            if sources_rows.is_empty() {
                info!("download {} has no sources, skipping resume", row.id);
                continue;
            }

            let mut sources = Vec::new();
            for sr in &sources_rows {
                let mut info_hash = [0u8; 20];
                if sr.info_hash.len() == 20 {
                    info_hash.copy_from_slice(&sr.info_hash);
                } else {
                    continue;
                }

                let torrent = match self.db.get_torrent_info(&info_hash).await? {
                    Some(t) => t,
                    None => {
                        info!("download {}: torrent {} not found, skipping source",
                            row.id, hex::encode(info_hash));
                        continue;
                    }
                };

                let piece_hashes = self.db.get_piece_hashes(&info_hash).await?;
                let file_sizes = self.db.get_torrent_file_sizes(&info_hash).await?;

                let mut layout_files = Vec::new();
                let mut offset = 0i64;
                let mut target_file_size = 0i64;
                let mut file_offset_in_torrent = 0i64;

                for (idx, size) in &file_sizes {
                    if *idx == sr.file_index {
                        file_offset_in_torrent = offset;
                        target_file_size = *size;
                    }
                    layout_files.push(LayoutFile {
                        file_index: *idx,
                        disk_path: if *idx == sr.file_index {
                            PathBuf::from(&row.target_path)
                        } else {
                            PathBuf::new()
                        },
                        size: *size,
                        offset_in_torrent: offset,
                        is_padding: false,
                    });
                    offset += size;
                }

                let layout = TorrentLayout::new(
                    info_hash,
                    torrent.piece_length,
                    torrent.total_size,
                    layout_files,
                );

                sources.push(DownloadSource {
                    info_hash,
                    piece_length: torrent.piece_length,
                    total_size: torrent.total_size,
                    file_index: sr.file_index,
                    file_offset_in_torrent,
                    file_size: target_file_size,
                    tracker_url_tiers: torrent.tracker_url_tiers,
                    piece_hashes,
                    layout,
                    meta_version: torrent.meta_version,
                });
            }

            if sources.is_empty() {
                info!("download {} has no valid sources, skipping resume", row.id);
                continue;
            }

            let source_count = sources.len();
            let cancel = CancellationToken::new();
            let download_id = row.id;

            let download = MultiSourceDownload::new(
                download_id,
                PathBuf::from(&row.target_path),
                row.target_size,
                self.db.clone(),
                self.piece_writer.clone(),
                cancel.clone(),
                sources,
                self.tracker_client.clone(),
                self.routes.clone(),
                self.peer_id,
                self.listen_port,
            );

            self.active_downloads.insert(
                download_id,
                ActiveDownload {
                    download_id,
                    cancel,
                    target_path: row.target_path.clone(),
                    target_size: row.target_size,
                },
            );

            tokio::spawn(async move {
                if let Err(e) = download.run().await {
                    log::error!("download {} failed: {e:#}", download_id);
                }
            });

            info!(
                "resumed download {} -> {} ({} sources)",
                download_id, row.target_path, source_count
            );
            resumed += 1;
        }

        Ok(resumed)
    }

    /// List all downloads with status.
    pub async fn list_downloads(&self) -> Result<Vec<DownloadStatus>> {
        let rows = self.db.get_active_downloads().await?;
        let mut result = Vec::new();

        for row in rows {
            let sources = self.db.get_download_sources(row.id).await?;
            result.push(DownloadStatus {
                download_id: row.id,
                target_path: row.target_path,
                target_size: row.target_size,
                state: row.state,
                bytes_downloaded: row.bytes_downloaded,
                bytes_verified: row.bytes_verified,
                source_count: sources.len() as i32,
                peers_connected: 0, // Would require querying swarm managers
            });
        }

        Ok(result)
    }

    /// Cancel an active download.
    pub async fn cancel_download(&mut self, download_id: i64) -> Result<bool> {
        if let Some(active) = self.active_downloads.remove(&download_id) {
            active.cancel.cancel();
            self.db
                .update_download_state(download_id, "cancelled")
                .await?;
            info!("cancelled download {}", download_id);
            Ok(true)
        } else {
            // Maybe it's in the DB but not active
            self.db
                .update_download_state(download_id, "cancelled")
                .await?;
            Ok(false)
        }
    }
}
