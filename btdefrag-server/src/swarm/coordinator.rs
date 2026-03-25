// Seeding coordinator: owns global seeding state, spawns swarm managers.

use anyhow::{Context, Result, bail};
use log::{info, warn};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use btdefrag_proto::btdefrag::AddTorrentProgress;

use crate::db::own::{OwnDb, TorrentFileInsert};
use crate::storage::piece_reader::{LayoutFile, PieceReader, TorrentLayout};

impl From<crate::db::own::TorrentFileLayout> for LayoutFile {
    fn from(f: crate::db::own::TorrentFileLayout) -> Self {
        Self {
            file_index: f.file_index,
            disk_path: f.disk_path,
            size: f.size,
            offset_in_torrent: f.offset_in_torrent,
        }
    }
}
use crate::swarm::listener::SwarmRoutes;
use crate::swarm::manager::{IncomingPeer, SwarmManager};
use crate::tracker::http::TrackerClient;

struct ActiveSwarm {
    cancel: CancellationToken,
    incoming_tx: mpsc::Sender<IncomingPeer>,
}

pub struct SeedingCoordinator {
    db: OwnDb,
    piece_reader: PieceReader,
    tracker_client: Arc<TrackerClient>,
    routes: SwarmRoutes,
    peer_id: [u8; 20],
    listen_port: u16,
    active_swarms: HashMap<[u8; 20], ActiveSwarm>,
}

impl SeedingCoordinator {
    pub fn new(
        db: OwnDb,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        listen_port: u16,
    ) -> Self {
        Self {
            db,
            piece_reader: PieceReader::new(),
            tracker_client: Arc::new(TrackerClient::new()),
            routes,
            peer_id,
            listen_port,
            active_swarms: HashMap::new(),
        }
    }

    /// Resume seeding torrents that were in 'seeding' state when the server last shut down.
    pub async fn resume_seeding(&mut self) -> Result<()> {
        let torrents = self.db.get_seeding_torrents().await?;
        info!("resuming {} seeding torrents", torrents.len());

        for t in torrents {
            let info_hash: [u8; 20] = t
                .info_hash
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;

            match self.start_swarm(info_hash, &t.name, t.piece_length, t.total_size, t.tracker_urls).await {
                Ok(()) => info!("resumed seeding: {} ({})", t.name, hex::encode(info_hash)),
                Err(e) => warn!("failed to resume {}: {e}", t.name),
            }
        }
        Ok(())
    }

    /// Add a torrent for seeding. Parses the .torrent, verifies local files, starts seeding.
    /// Sends progress updates to `progress_tx` during verification.
    pub async fn add_torrent(
        &mut self,
        torrent_path: &str,
        data_directory: &str,
        progress_tx: mpsc::Sender<AddTorrentProgress>,
    ) -> Result<AddTorrentResult> {
        let _ = progress_tx.send(AddTorrentProgress {
            phase: "parsing".into(),
            ..Default::default()
        }).await;

        let torrent = lava_torrent::torrent::v1::Torrent::read_from_file(torrent_path)
            .with_context(|| format!("failed to read torrent: {torrent_path}"))?;

        let info_hash_hex = torrent.info_hash();
        let info_hash_bytes = hex::decode(&info_hash_hex).context("invalid info_hash")?;
        let info_hash: [u8; 20] = info_hash_bytes
            .try_into()
            .map_err(|_| anyhow::anyhow!("info_hash not 20 bytes"))?;

        if self.active_swarms.contains_key(&info_hash) {
            bail!("torrent already seeding");
        }

        let name = torrent.name.clone();
        let piece_length = torrent.piece_length;
        let all_pieces: Vec<[u8; 20]> = torrent
            .pieces
            .iter()
            .map(|p| {
                let mut h = [0u8; 20];
                h.copy_from_slice(&p[..20]);
                h
            })
            .collect();
        let total_pieces = all_pieces.len() as u32;

        // Build file list with resolved disk paths
        let data_dir = PathBuf::from(data_directory);
        let torrent_files: Vec<TorrentFileInsert> = if let Some(ref files) = torrent.files {
            files
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    let rel_path = f.path.to_string_lossy().into_owned();
                    let disk_path = data_dir.join(&name).join(&rel_path);
                    TorrentFileInsert {
                        file_index: i as i32,
                        path: rel_path,
                        size: f.length,
                        disk_path: disk_path.to_string_lossy().into_owned(),
                    }
                })
                .collect()
        } else {
            let disk_path = data_dir.join(&torrent.name);
            vec![TorrentFileInsert {
                file_index: 0,
                path: torrent.name.clone(),
                size: torrent.length,
                disk_path: disk_path.to_string_lossy().into_owned(),
            }]
        };

        let total_size: i64 = torrent_files.iter().map(|f| f.size).sum();

        let tracker_urls: Vec<String> = {
            let mut urls = Vec::new();
            if let Some(ref announce) = torrent.announce {
                urls.push(announce.clone());
            }
            if let Some(ref announce_list) = torrent.announce_list {
                for tier in announce_list {
                    for url in tier {
                        if !urls.contains(url) {
                            urls.push(url.clone());
                        }
                    }
                }
            }
            urls
        };

        let _ = progress_tx.send(AddTorrentProgress {
            phase: "inserting".into(),
            pieces_total: total_pieces,
            info_hash: info_hash_hex.clone(),
            name: name.clone(),
            ..Default::default()
        }).await;

        // Insert torrent into DB
        self.db
            .upsert_torrent(
                &info_hash,
                &name,
                piece_length,
                total_size,
                &tracker_urls,
                &self.peer_id,
                self.listen_port as i32,
            )
            .await?;

        // Insert torrent files
        self.db
            .insert_torrent_files(&info_hash, &torrent_files)
            .await?;

        // Insert torrent pieces
        self.db
            .insert_torrent_pieces(&info_hash, &all_pieces)
            .await?;

        // Update state to verifying
        self.db
            .update_torrent_state(&info_hash, "verifying")
            .await?;

        // Build layout from resolved disk paths
        let mut layout_files = Vec::new();
        let mut offset = 0i64;

        for f in &torrent_files {
            layout_files.push(LayoutFile {
                file_index: f.file_index,
                disk_path: PathBuf::from(&f.disk_path),
                size: f.size,
                offset_in_torrent: offset,
            });
            offset += f.size;
        }

        // Check all files exist
        for lf in &layout_files {
            if !lf.disk_path.exists() {
                self.db
                    .update_torrent_state(&info_hash, "stopped")
                    .await?;
                bail!("missing file: {:?}", lf.disk_path);
            }
        }

        let layout = TorrentLayout::new(info_hash, piece_length, total_size, layout_files.clone());

        // Verify pieces via SHA-1
        let pieces_have = self
            .verify_pieces(&layout, &all_pieces, &progress_tx)
            .await
            .context("piece verification failed")?;

        if pieces_have < total_pieces {
            self.db
                .update_torrent_state(&info_hash, "stopped")
                .await?;
            bail!(
                "incomplete: have {pieces_have}/{total_pieces} pieces"
            );
        }

        // All pieces verified — start seeding
        self.db
            .update_torrent_state(&info_hash, "seeding")
            .await?;

        self.start_swarm(info_hash, &name, piece_length, total_size, tracker_urls.clone())
            .await?;

        Ok(AddTorrentResult {
            info_hash: info_hash_hex,
            name,
            pieces_total: total_pieces,
            pieces_have,
            state: "seeding".to_string(),
        })
    }

    async fn verify_pieces(
        &self,
        layout: &TorrentLayout,
        expected_hashes: &[[u8; 20]],
        progress_tx: &mpsc::Sender<AddTorrentProgress>,
    ) -> Result<u32> {
        let mut have = 0u32;
        let total = expected_hashes.len() as u32;
        let mut verified_indices: Vec<i32> = Vec::new();

        for piece_idx in 0..total {
            let data = self
                .piece_reader
                .read_piece(layout, piece_idx)
                .await
                .with_context(|| format!("failed to read piece {piece_idx}"))?;

            let mut hasher = Sha1::new();
            hasher.update(&data);
            let hash: [u8; 20] = hasher.finalize().into();

            if hash == expected_hashes[piece_idx as usize] {
                have += 1;
                verified_indices.push(piece_idx as i32);
            } else {
                warn!(
                    "piece {piece_idx} hash mismatch for {}",
                    hex::encode(layout.info_hash)
                );
            }

            // Send progress every 500 pieces (or on the last one)
            if (piece_idx + 1) % 500 == 0 || piece_idx + 1 == total {
                let _ = progress_tx.send(AddTorrentProgress {
                    phase: "verifying".into(),
                    pieces_done: piece_idx + 1,
                    pieces_have: have,
                    pieces_total: total,
                    info_hash: hex::encode(layout.info_hash),
                    name: String::new(),
                    ..Default::default()
                }).await;
            }
        }

        // Batch update all verified pieces
        self.db
            .mark_pieces_have(&layout.info_hash, &verified_indices)
            .await?;

        info!(
            "verified {have}/{total} pieces for {}",
            hex::encode(layout.info_hash)
        );
        Ok(have)
    }

    async fn start_swarm(
        &mut self,
        info_hash: [u8; 20],
        _name: &str,
        piece_length: i64,
        total_size: i64,
        tracker_urls: Vec<String>,
    ) -> Result<()> {
        // Build layout from DB
        let db_files = self.db.get_torrent_layout(&info_hash).await?;
        let layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let layout = TorrentLayout::new(info_hash, piece_length, total_size, layout_files);

        let cancel = CancellationToken::new();
        let (incoming_tx, incoming_rx) = mpsc::channel(64);

        let manager = SwarmManager::new(
            info_hash,
            self.peer_id,
            layout,
            self.piece_reader.clone(),
            self.tracker_client.clone(),
            tracker_urls,
            self.db.clone(),
            self.listen_port,
            cancel.clone(),
            incoming_rx,
        );

        // Register route for incoming connections
        {
            let mut routes = self.routes.write().await;
            routes.insert(info_hash, incoming_tx.clone());
        }

        self.active_swarms.insert(
            info_hash,
            ActiveSwarm {
                cancel: cancel.clone(),
                incoming_tx,
            },
        );

        // Spawn the swarm manager
        tokio::spawn(async move {
            manager.run().await;
        });

        Ok(())
    }

    /// Stop seeding a torrent.
    pub async fn stop_torrent(&mut self, info_hash: &[u8; 20]) -> Result<()> {
        if let Some(swarm) = self.active_swarms.remove(info_hash) {
            swarm.cancel.cancel();
            // Remove route
            let mut routes = self.routes.write().await;
            routes.remove(info_hash);
            self.db.update_torrent_state(info_hash, "stopped").await?;
            info!("stopped seeding {}", hex::encode(info_hash));
        } else {
            bail!("torrent not actively seeding");
        }
        Ok(())
    }

    /// Stop seeding all torrents that contain a file at the given disk path.
    /// Returns the list of info_hashes that were stopped.
    pub async fn stop_file(&mut self, disk_path: &str) -> Result<Vec<String>> {
        let info_hashes = self.db.find_torrents_by_disk_path(disk_path).await?;
        if info_hashes.is_empty() {
            bail!("no torrents found containing file: {disk_path}");
        }

        let mut stopped = Vec::new();
        for ih_bytes in &info_hashes {
            let ih: [u8; 20] = ih_bytes
                .clone()
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;
            match self.stop_torrent(&ih).await {
                Ok(()) => stopped.push(hex::encode(&ih)),
                Err(e) => warn!("failed to stop {}: {e}", hex::encode(&ih)),
            }
        }

        Ok(stopped)
    }

    /// Remove all torrents containing a file — stops active swarms, deletes from DB.
    /// Returns the list of info_hashes that were removed.
    pub async fn remove_file(&mut self, disk_path: &str) -> Result<Vec<String>> {
        let info_hashes = self.db.find_torrents_by_disk_path(disk_path).await?;
        if info_hashes.is_empty() {
            bail!("no torrents found containing file: {disk_path}");
        }

        let mut removed = Vec::new();
        for ih_bytes in &info_hashes {
            let ih: [u8; 20] = ih_bytes
                .clone()
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;

            // Stop if actively seeding (ignore error if already stopped)
            if self.active_swarms.contains_key(&ih) {
                let _ = self.stop_torrent(&ih).await;
            }

            // Delete from DB (CASCADE removes torrent_files, torrent_pieces)
            self.db.delete_torrent(&ih).await?;
            info!("removed torrent {}", hex::encode(&ih));
            removed.push(hex::encode(&ih));
        }

        Ok(removed)
    }

    /// List all tracked torrents with stats.
    pub async fn list_torrents(&self) -> Result<Vec<TorrentStatus>> {
        let rows = self.db.get_all_torrents().await?;
        let mut result = Vec::new();

        for row in rows {
            let ih: [u8; 20] = row.info_hash.clone().try_into().unwrap_or([0u8; 20]);
            let (have, total) = self.db.count_have_pieces(&row.info_hash).await?;
            let peers_connected = self
                .active_swarms
                .get(&ih)
                .map(|_| 0u32) // We can't easily get count from here without more plumbing
                .unwrap_or(0);

            result.push(TorrentStatus {
                info_hash: hex::encode(&row.info_hash),
                name: row.name,
                state: row.state,
                pieces_total: total,
                pieces_have: have,
                uploaded: row.uploaded as u64,
                peers_connected,
                tracker_urls: row.tracker_urls,
            });
        }

        Ok(result)
    }
}

pub struct AddTorrentResult {
    pub info_hash: String,
    pub name: String,
    pub pieces_total: u32,
    pub pieces_have: u32,
    pub state: String,
}

pub struct TorrentStatus {
    pub info_hash: String,
    pub name: String,
    pub state: String,
    pub pieces_total: u32,
    pub pieces_have: u32,
    pub uploaded: u64,
    pub peers_connected: u32,
    pub tracker_urls: Vec<String>,
}
