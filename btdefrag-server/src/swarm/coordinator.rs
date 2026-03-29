// Seeding coordinator: owns global seeding state, spawns swarm managers.

use anyhow::{Context, Result, bail};
use log::{debug, info, warn};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use btdefrag_proto::btdefrag::{AddTorrentProgress, ScanProgress};

use crate::db::own::{OwnDb, TorrentFileInsert};
use crate::storage::file_store::FileStore;
use crate::storage::piece_reader::{LayoutFile, PieceReader, TorrentLayout};
use crate::torrent::file_attributes::FileAttributes;
use crate::torrent::v2::TorrentVersion;
use crate::storage::scanner::Scanner;

impl From<crate::db::own::TorrentFileLayout> for LayoutFile {
    fn from(f: crate::db::own::TorrentFileLayout) -> Self {
        Self {
            file_index: f.file_index,
            disk_path: f.disk_path,
            size: f.size,
            offset_in_torrent: f.offset_in_torrent,
            is_padding: f.is_padding,
        }
    }
}
use crate::swarm::listener::SwarmRoutes;
use crate::protocol::peer::make_bitfield;
use crate::swarm::manager::{IncomingPeer, SwarmManager};
use crate::tracker::announce_list::AnnounceList;
use crate::tracker::http::TrackerClient;

struct ActiveSwarm {
    cancel: CancellationToken,
    incoming_tx: mpsc::Sender<IncomingPeer>,
}

struct TorrentFileMetaInternal {
    file_index: i32,
    path: String,
    size: i64,
    is_padding: bool,
}

struct TorrentMetaInternal {
    info_hash: [u8; 20],
    info_hash_hex: String,
    name: String,
    piece_length: i64,
    total_size: i64,
    file_metas: Vec<TorrentFileMetaInternal>,
    tracker_url_tiers: Vec<Vec<String>>,
    info_dict_bytes: Vec<u8>,
    v1_pieces: Option<Vec<[u8; 20]>>,
    v2_info: Option<crate::torrent::v2::V2TorrentInfo>,
    version: TorrentVersion,
}

pub struct SeedingCoordinator {
    db: OwnDb,
    file_store: FileStore,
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
        let file_store = FileStore::new(db.clone());
        Self {
            db,
            file_store,
            piece_reader: PieceReader::new(),
            tracker_client: Arc::new(TrackerClient::new()),
            routes,
            peer_id,
            listen_port,
            active_swarms: HashMap::new(),
        }
    }

    /// Access the database handle (for command processor delegation).
    pub fn db(&self) -> &OwnDb {
        &self.db
    }

    /// Access the file store (for command processor delegation).
    pub fn file_store(&self) -> &FileStore {
        &self.file_store
    }

    /// Resume seeding torrents that were in 'seeding' state when the server last shut down.
    /// Also checks 'registered' torrents for newly available files.
    pub async fn resume_seeding(&mut self) -> Result<()> {
        // Reset any torrents left in 'verifying' from a previous interrupted run
        self.db.reset_verifying_torrents().await?;

        // Reconcile memberships so files ↔ torrents are linked before we resume
        match self.reconcile_memberships().await {
            Ok(n) if n > 0 => info!("startup reconciliation: created {n} membership(s)"),
            Ok(_) => {}
            Err(e) => warn!("startup membership reconciliation failed: {e}"),
        }

        let torrents = self.db.get_seeding_torrents().await?;
        info!("resuming {} seeding torrents", torrents.len());

        for t in torrents {
            let info_hash: [u8; 20] = t
                .info_hash
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;

            let piece_layers = self.load_piece_layers_for_torrent(&info_hash).await;
            match self.start_swarm(info_hash, &t.name, t.piece_length, t.total_size, t.tracker_url_tiers, t.info_dict, t.meta_version, piece_layers).await {
                Ok(()) => info!("resumed seeding: {} ({})", t.name, hex::encode(info_hash)),
                Err(e) => warn!("failed to resume {}: {e}", t.name),
            }
        }

        // Check registered torrents for newly available files
        self.check_inactive_torrents().await?;

        Ok(())
    }

    /// Re-check inactive torrents (registered, stopped, etc.) for newly available files.
    /// Resolves files via managed_files, verifies pieces, promotes to seeding if data found.
    pub async fn check_inactive_torrents(&mut self) -> Result<()> {
        let torrents = self.db.get_inactive_torrents().await?;
        if torrents.is_empty() {
            return Ok(());
        }
        info!("checking {} inactive torrents for available files", torrents.len());

        for t in torrents {
            let info_hash: [u8; 20] = t
                .info_hash
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;

            if self.active_swarms.contains_key(&info_hash) {
                continue;
            }

            match self.try_resolve_and_seed(info_hash, &t.name, t.piece_length, t.total_size, t.tracker_url_tiers, t.info_dict, t.meta_version).await {
                Ok(true) => info!("promoted registered → seeding: {} ({})", t.name, hex::encode(info_hash)),
                Ok(false) => debug!("still no files for: {} ({})", t.name, hex::encode(info_hash)),
                Err(e) => warn!("failed to check {}: {e}", t.name),
            }
        }
        Ok(())
    }

    /// Reconcile memberships for all torrents:
    /// 1. Bulk-create memberships where disk_path already matches a file_location.
    /// 2. For remaining unresolved torrent files, verify candidates by reading a piece
    ///    from disk and comparing its SHA-1 against the stored piece hash.
    pub async fn reconcile_memberships(&self) -> Result<u64> {
        // Fast path: bulk insert for torrent_files with a known disk_path
        let mut created = self.db.reconcile_memberships_by_disk_path().await?;

        // Slow path: verify unresolved files by piece hash
        let unresolved = self.db.find_unresolved_torrent_files().await?;
        if unresolved.is_empty() {
            return Ok(created);
        }

        info!("verifying {} unresolved torrent file candidate(s) by piece hash", unresolved.len());

        for u in &unresolved {
            // V2/Hybrid: skip SHA-1 slow-path verification — stored hashes are placeholders.
            // These files will be verified during the full piece verification pass instead.
            if u.meta_version.has_v2() {
                continue;
            }

            // Find the first piece index that falls entirely within this file
            let first_full_piece = if u.file_offset % u.piece_length == 0 {
                // File starts on a piece boundary
                (u.file_offset / u.piece_length) as u32
            } else {
                // First full piece starts at next boundary
                ((u.file_offset / u.piece_length) + 1) as u32
            };

            // Check that this piece falls entirely within the file
            let piece_start = first_full_piece as i64 * u.piece_length;
            let piece_end = piece_start + u.piece_length;
            let file_abs_end = u.file_offset + {
                // Get file size from torrent_files
                match self.db.get_torrent_file_sizes(&u.info_hash).await {
                    Ok(sizes) => sizes.iter()
                        .find(|(idx, _)| *idx == u.file_index)
                        .map(|(_, s)| *s)
                        .unwrap_or(0),
                    Err(_) => continue,
                }
            };

            if piece_end > file_abs_end {
                // File too small for even one full piece — skip, can't verify
                // For small files, fall back to reading whatever we can
                continue;
            }

            // Get the expected hash for this piece
            let piece_hashes = match self.db.get_piece_hashes(&u.info_hash).await {
                Ok(h) => h,
                Err(_) => continue,
            };
            let expected = piece_hashes.iter()
                .find(|(idx, _)| *idx == first_full_piece as i32)
                .map(|(_, h)| *h);
            let Some(expected_hash) = expected else { continue };

            // Read the piece data from the candidate file
            let read_offset = piece_start - u.file_offset; // offset within the file
            let read_len = u.piece_length as usize;
            let disk_path = u.disk_path.clone();

            let hash_result = tokio::task::spawn_blocking(move || {
                use sha1::{Sha1, Digest};
                use std::io::{Read, Seek, SeekFrom};

                let mut f = std::fs::File::open(&disk_path)?;
                f.seek(SeekFrom::Start(read_offset as u64))?;
                let mut buf = vec![0u8; read_len];
                f.read_exact(&mut buf)?;

                let mut hasher = Sha1::new();
                hasher.update(&buf);
                let hash: [u8; 20] = hasher.finalize().into();
                Ok::<[u8; 20], std::io::Error>(hash)
            })
            .await;

            let actual_hash = match hash_result {
                Ok(Ok(h)) => h,
                _ => continue,
            };

            if actual_hash == expected_hash {
                // Verified — create membership and update disk_path
                self.db
                    .update_torrent_file_disk_path(
                        &u.info_hash,
                        u.file_index,
                        &u.disk_path,
                    )
                    .await?;
                self.db
                    .insert_torrent_membership(
                        u.file_id,
                        &u.info_hash,
                        u.file_index,
                        &u.path_in_torrent,
                    )
                    .await?;
                created += 1;
                debug!(
                    "verified and linked file_id={} to torrent file {}:{}",
                    u.file_id,
                    hex::encode(&u.info_hash),
                    u.file_index
                );
            } else {
                debug!(
                    "piece hash mismatch for file_id={} candidate for {}:{}",
                    u.file_id,
                    hex::encode(&u.info_hash),
                    u.file_index
                );
            }
        }

        if created > 0 {
            info!("reconciled {created} total membership(s)");
        }
        Ok(created)
    }

    /// Try to resolve files for a registered torrent and start seeding if any pieces verify.
    /// Returns true if the torrent was promoted to seeding.
    async fn try_resolve_and_seed(
        &mut self,
        info_hash: [u8; 20],
        name: &str,
        piece_length: i64,
        total_size: i64,
        tracker_url_tiers: Vec<Vec<String>>,
        info_dict: Option<Vec<u8>>,
        meta_version: TorrentVersion,
    ) -> Result<bool> {
        // Get torrent file list from DB
        let db_file_layout = self.db.get_torrent_layout(&info_hash, meta_version, piece_length).await?;

        // Try to resolve unresolved files via managed_files
        let mut any_resolved = false;
        for f in &db_file_layout {
            // Skip files that already have a valid disk path
            if !f.disk_path.as_os_str().is_empty() && f.disk_path.exists() {
                any_resolved = true;
                continue;
            }

            // Try content-based resolution
            let candidates = self.db.find_managed_files_by_size(f.size).await?;
            if let Some((file_id, disk_path)) = candidates.first() {
                info!(
                    "resolved torrent file index {} (size={}) → {} (file_id={})",
                    f.file_index, f.size, disk_path, file_id
                );
                // Update the cached disk_path in torrent_files
                self.db
                    .update_torrent_file_disk_path(&info_hash, f.file_index, disk_path)
                    .await?;
                // Create membership
                // We need the path_in_torrent from torrent_files
                let path_in_torrent = self.db.get_torrent_file_path(&info_hash, f.file_index).await?;
                self.db
                    .insert_torrent_membership(*file_id, &info_hash, f.file_index, &path_in_torrent)
                    .await?;
                any_resolved = true;
            }
        }

        if !any_resolved {
            return Ok(false);
        }

        // Re-read layout with updated paths, verify pieces
        let db_files = self.db.get_torrent_layout(&info_hash, meta_version, piece_length).await?;
        let layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let layout_total_size = layout_files.last()
            .map(|f| f.offset_in_torrent + f.size)
            .unwrap_or(0);
        let layout = TorrentLayout::new(info_hash, piece_length, layout_total_size, layout_files);

        // Use a dummy progress channel (no client listening) — drop receiver immediately
        // so sends fail fast instead of blocking on a full buffer.
        let (progress_tx, _) = mpsc::channel(1);

        self.db.update_torrent_state(&info_hash, "verifying").await?;

        let pieces_have = if meta_version.has_v2() {
            let v2_info = self.load_v2_verify_info(&info_hash, piece_length).await?;
            self.verify_pieces_v2(&layout, &v2_info, &progress_tx)
                .await
                .context("v2 piece verification failed")?
        } else {
            let piece_hashes = self.db.get_piece_hashes(&info_hash).await?;
            let expected: Vec<[u8; 20]> = piece_hashes.into_iter().map(|(_, h)| h).collect();
            if expected.is_empty() {
                self.db.update_torrent_state(&info_hash, "registered").await?;
                return Ok(false);
            }
            self.verify_pieces(&layout, &expected, &progress_tx)
                .await
                .context("piece verification failed")?
        };

        if pieces_have > 0 {
            self.db.update_torrent_state(&info_hash, "seeding").await?;
            let piece_layers = self.load_piece_layers_for_torrent(&info_hash).await;
            self.start_swarm(info_hash, name, piece_length, total_size, tracker_url_tiers, info_dict, meta_version, piece_layers).await?;
            Ok(true)
        } else {
            // Back to registered
            self.db.update_torrent_state(&info_hash, "registered").await?;
            Ok(false)
        }
    }

    /// Attach file/directory paths to a torrent.
    /// Scans the paths into managed_files, resolves matches, verifies pieces,
    /// and promotes to seeding if data is found.
    pub async fn attach_paths(
        &mut self,
        info_hash: &[u8; 20],
        paths: &[String],
    ) -> Result<AttachResult> {
        // Get torrent info
        let torrent_info = self.db.get_torrent_info(info_hash).await?
            .ok_or_else(|| anyhow::anyhow!("torrent not found"))?;

        // Scan the provided paths into managed_files (dummy progress channel for attach)
        let scanner = Scanner::new(self.file_store.clone());
        let (dummy_tx, _) = mpsc::channel::<ScanProgress>(1);
        let scan_result = scanner.scan_directories(paths, false, &dummy_tx).await?;
        info!(
            "attach scan: {} found, {} registered, {} skipped",
            scan_result.files_found, scan_result.files_registered, scan_result.files_skipped
        );

        // Stop the active swarm if running (we'll restart with updated bitfield)
        if self.active_swarms.contains_key(info_hash) {
            let _ = self.stop_torrent(info_hash).await;
        }

        // Reset piece verification — we'll re-verify everything
        self.db.reset_pieces_have(info_hash).await?;

        // Re-resolve all torrent files via managed_files
        let db_file_layout = self.db.get_torrent_layout(info_hash, torrent_info.meta_version, torrent_info.piece_length).await?;
        let mut files_resolved = 0u32;

        for f in &db_file_layout {
            let candidates = self.db.find_managed_files_by_size(f.size).await?;
            if let Some((file_id, disk_path)) = candidates.first() {
                self.db.update_torrent_file_disk_path(info_hash, f.file_index, disk_path).await?;
                let path_in_torrent = self.db.get_torrent_file_path(info_hash, f.file_index).await?;
                self.db.insert_torrent_membership(*file_id, info_hash, f.file_index, &path_in_torrent).await?;
                files_resolved += 1;
            }
        }

        // Re-verify pieces
        let db_files = self.db.get_torrent_layout(info_hash, torrent_info.meta_version, torrent_info.piece_length).await?;
        let layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let layout_total_size = layout_files.last()
            .map(|f| f.offset_in_torrent + f.size)
            .unwrap_or(0);
        let layout = TorrentLayout::new(*info_hash, torrent_info.piece_length, layout_total_size, layout_files);

        let (progress_tx, _) = mpsc::channel(1);
        self.db.update_torrent_state(info_hash, "verifying").await?;

        let (pieces_have, total_pieces) = if files_resolved == 0 {
            (0u32, 0u32)
        } else if torrent_info.meta_version.has_v2() {
            let v2_info = self.load_v2_verify_info(info_hash, torrent_info.piece_length).await?;
            let tp = v2_info.files.iter()
                .filter(|f| f.length > 0)
                .map(|f| ((f.length as u64 + v2_info.piece_length - 1) / v2_info.piece_length) as u32)
                .sum();
            let ph = self.verify_pieces_v2(&layout, &v2_info, &progress_tx).await
                .context("v2 piece verification failed")?;
            (ph, tp)
        } else {
            let piece_hashes = self.db.get_piece_hashes(info_hash).await?;
            let expected: Vec<[u8; 20]> = piece_hashes.into_iter().map(|(_, h)| h).collect();
            let tp = expected.len() as u32;
            let ph = if !expected.is_empty() {
                self.verify_pieces(&layout, &expected, &progress_tx).await
                    .context("piece verification failed")?
            } else { 0 };
            (ph, tp)
        };

        let state = if pieces_have > 0 {
            self.db.update_torrent_state(info_hash, "seeding").await?;
            let piece_layers = self.load_piece_layers_for_torrent(info_hash).await;
            self.start_swarm(
                *info_hash,
                &torrent_info.name,
                torrent_info.piece_length,
                torrent_info.total_size,
                torrent_info.tracker_url_tiers,
                torrent_info.info_dict,
                torrent_info.meta_version,
                piece_layers,
            ).await?;
            "seeding"
        } else {
            self.db.update_torrent_state(info_hash, "registered").await?;
            "registered"
        };

        Ok(AttachResult {
            files_resolved,
            pieces_have,
            pieces_total: total_pieces,
            state: state.to_string(),
        })
    }

    /// Detach file/directory paths from a torrent.
    /// Removes memberships, clears disk paths, invalidates only the pieces
    /// that overlap the detached files (no full re-verify needed).
    pub async fn detach_paths(
        &mut self,
        info_hash: &[u8; 20],
        paths: &[String],
    ) -> Result<DetachResult> {
        let torrent_info = self.db.get_torrent_info(info_hash).await?
            .ok_or_else(|| anyhow::anyhow!("torrent not found"))?;

        // Find all file_locations paths matching the input (exact files or directory trees)
        let matching_paths = self.db.find_file_paths_matching(paths).await?;

        if matching_paths.is_empty() {
            bail!("no managed files found matching the given paths");
        }

        let piece_length = torrent_info.piece_length;

        // Try to reroute torrent_files to alternative locations before removing anything
        let rerouted = self.db.reroute_torrent_file_paths(info_hash, &matching_paths).await?;
        if rerouted > 0 {
            info!("rerouted {} torrent file(s) to alternative locations", rerouted);
        }

        // Remove memberships only for files with no remaining locations outside detached set
        let files_detached = self.db.remove_memberships_by_paths(info_hash, &matching_paths).await?;
        // Clear disk_paths that weren't rerouted
        self.db.clear_torrent_file_disk_paths(info_hash, &matching_paths).await?;

        // Remove orphaned file_locations and managed_files before layout lookup
        self.db.remove_file_locations_by_paths(&matching_paths).await?;

        // Re-read layout AFTER rerouting to see which files actually lost their disk_path
        let layout_after = self.db.get_torrent_layout(info_hash, torrent_info.meta_version, piece_length).await?;
        let layout_total_size = layout_after.last()
            .map(|f| f.offset_in_torrent + f.size)
            .unwrap_or(0);
        let total_pieces = ((layout_total_size + piece_length - 1) / piece_length) as u32;
        let mut invalidated_pieces: Vec<i32> = Vec::new();

        for f in &layout_after {
            info!(
                "detach: file_index={} disk_path={:?} exists={}",
                f.file_index,
                f.disk_path,
                f.disk_path.exists()
            );
            // Only invalidate pieces for files that have no disk_path (not rerouted)
            if !f.disk_path.as_os_str().is_empty() && f.disk_path.exists() {
                continue;
            }
            let file_start = f.offset_in_torrent;
            let file_end = file_start + f.size;
            let first_piece = (file_start / piece_length) as i32;
            let last_piece = (((file_end - 1).max(0)) / piece_length) as i32;
            for p in first_piece..=last_piece.min(total_pieces as i32 - 1) {
                if !invalidated_pieces.contains(&p) {
                    invalidated_pieces.push(p);
                }
            }
        }

        // Only invalidate pieces for files that actually lost their data
        if !invalidated_pieces.is_empty() {
            self.db.mark_pieces_not_have(info_hash, &invalidated_pieces).await?;
        }

        info!(
            "detach: rerouted={}, files_detached={}, invalidated={} matching_paths={:?}",
            rerouted, files_detached, invalidated_pieces.len(), matching_paths
        );

        // Query updated have count
        let (pieces_have, pieces_total_db) = self.db.count_have_pieces(info_hash).await?;
        info!("detach: pieces_have={}, pieces_total={}", pieces_have, pieces_total_db);

        let state = if pieces_have == 0 {
            // All pieces lost — stop seeding entirely
            if self.active_swarms.contains_key(info_hash) {
                let _ = self.stop_torrent(info_hash).await;
            }
            self.db.update_torrent_state(info_hash, "registered").await?;
            "registered"
        } else if !invalidated_pieces.is_empty() {
            // Bitfield changed — restart swarm with updated bitfield
            if self.active_swarms.contains_key(info_hash) {
                let _ = self.stop_torrent(info_hash).await;
            }
            self.db.update_torrent_state(info_hash, "seeding").await?;
            info!("starting seeding {} ({})", torrent_info.name, hex::encode(info_hash));
            let piece_layers = self.load_piece_layers_for_torrent(info_hash).await;
            self.start_swarm(
                *info_hash,
                &torrent_info.name,
                torrent_info.piece_length,
                torrent_info.total_size,
                torrent_info.tracker_url_tiers,
                torrent_info.info_dict,
                torrent_info.meta_version,
                piece_layers,
            ).await?;
            "seeding"
        } else {
            // No pieces invalidated — swarm can keep running as-is
            info!("detach: no pieces invalidated, seeding continues for {}", hex::encode(info_hash));
            "seeding"
        };

        info!(
            "detached {} files, invalidated {} pieces for {}",
            files_detached, invalidated_pieces.len(), hex::encode(info_hash)
        );

        Ok(DetachResult {
            files_detached: files_detached as u32,
            pieces_have,
            pieces_total: pieces_total_db,
            state: state.to_string(),
        })
    }

    /// Add a torrent for seeding. Parses the .torrent, resolves files by content
    /// hash via managed_files, verifies local pieces, starts seeding.
    /// `data_directory` is an optional hint — primary resolution is content-based.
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

        // Read raw bytes first — needed for version detection and info dict extraction.
        let raw_torrent_bytes = std::fs::read(torrent_path)
            .with_context(|| format!("failed to read torrent file: {torrent_path}"))?;

        let version = crate::torrent::v2::detect_version(&raw_torrent_bytes)
            .context("failed to detect torrent version")?;

        // Extract metadata based on version
        let meta = match version {
            TorrentVersion::V1Only => {
                Self::extract_v1_metadata(&raw_torrent_bytes, torrent_path)?
            }
            TorrentVersion::V2Only => {
                let v2 = crate::torrent::v2::parse_v2_torrent(&raw_torrent_bytes)
                    .context("failed to parse v2 torrent")?;
                crate::torrent::v2::validate_piece_layers(&v2)
                    .context("v2 piece layer validation failed")?;

                let info_hash = v2.info_hash_v2_truncated;
                let info_hash_hex = hex::encode(info_hash);
                let total_size: i64 = v2.files.iter().map(|f| f.length as i64).sum();

                let file_metas: Vec<TorrentFileMetaInternal> = v2.files.iter().enumerate().map(|(i, f)| {
                    TorrentFileMetaInternal {
                        file_index: i as i32,
                        path: f.path.join(std::path::MAIN_SEPARATOR_STR),
                        size: f.length as i64,
                        is_padding: f.attributes.is_padding(),
                    }
                }).collect();

                // V2 torrents don't have announce_list in the same place;
                // check the outer dict for announce/announce-list.
                let tracker_url_tiers = Self::extract_tracker_tiers_from_raw(&raw_torrent_bytes);

                TorrentMetaInternal {
                    info_hash,
                    info_hash_hex,
                    name: v2.name.clone(),
                    piece_length: v2.piece_length as i64,
                    total_size,
                    file_metas,
                    tracker_url_tiers,
                    info_dict_bytes: v2.info_dict_bytes.clone(),
                    v1_pieces: None,
                    v2_info: Some(v2),
                    version: TorrentVersion::V2Only,
                }
            }
            TorrentVersion::Hybrid => {
                let v2 = crate::torrent::v2::parse_v2_torrent(&raw_torrent_bytes)
                    .context("failed to parse hybrid torrent v2 data")?;
                crate::torrent::v2::validate_piece_layers(&v2)
                    .context("hybrid torrent v2 piece layer validation failed")?;

                // Use v1 info hash as primary (wire identity stays v1 for compat)
                let v1_meta = Self::extract_v1_metadata(&raw_torrent_bytes, torrent_path)?;

                TorrentMetaInternal {
                    info_hash: v1_meta.info_hash,
                    info_hash_hex: v1_meta.info_hash_hex,
                    name: v1_meta.name,
                    piece_length: v1_meta.piece_length,
                    total_size: v1_meta.total_size,
                    file_metas: v1_meta.file_metas,
                    tracker_url_tiers: v1_meta.tracker_url_tiers,
                    info_dict_bytes: v1_meta.info_dict_bytes,
                    v1_pieces: v1_meta.v1_pieces,
                    v2_info: Some(v2),
                    version: TorrentVersion::Hybrid,
                }
            }
        };

        if self.active_swarms.contains_key(&meta.info_hash) {
            bail!("torrent already seeding");
        }

        let total_pieces = if let Some(ref v2) = meta.v2_info {
            // V2/Hybrid: total pieces = sum of ceil(file_size / piece_length) for non-empty files
            v2.files.iter()
                .filter(|f| f.length > 0)
                .map(|f| ((f.length as u64 + v2.piece_length - 1) / v2.piece_length) as u32)
                .sum()
        } else if let Some(ref v1p) = meta.v1_pieces {
            v1p.len() as u32
        } else {
            0
        };

        let _ = progress_tx.send(AddTorrentProgress {
            phase: "resolving".into(),
            pieces_total: total_pieces,
            info_hash: meta.info_hash_hex.clone(),
            name: meta.name.clone(),
            ..Default::default()
        }).await;

        // Resolve each torrent file to a disk path via content-addressed lookup.
        let data_dir = if data_directory.is_empty() {
            None
        } else {
            Some(PathBuf::from(data_directory))
        };

        let mut torrent_files = Vec::new();
        let mut memberships: Vec<(i32, i64, String)> = Vec::new();

        for fm in &meta.file_metas {
            if fm.is_padding {
                debug!("padding file {:?} (size={}) — skipping resolution", fm.path, fm.size);
                torrent_files.push(TorrentFileInsert {
                    file_index: fm.file_index,
                    path: fm.path.clone(),
                    size: fm.size,
                    disk_path: String::new(),
                    is_padding: true,
                });
                continue;
            }

            let candidates = self.db.find_managed_files_by_size(fm.size).await?;

            let resolved_path = if let Some((file_id, disk_path)) = candidates.first() {
                info!(
                    "resolved torrent file {:?} (size={}) → {} (file_id={})",
                    fm.path, fm.size, disk_path, file_id
                );
                memberships.push((fm.file_index, *file_id, fm.path.clone()));
                disk_path.clone()
            } else if let Some(ref dd) = data_dir {
                let fallback_nested = dd.join(&meta.name).join(&fm.path);
                let fallback_flat = dd.join(&fm.path);
                let fallback = if fallback_nested.exists() {
                    fallback_nested
                } else {
                    fallback_flat
                };
                if fallback.exists() {
                    let fallback_path = fallback.to_string_lossy().into_owned();
                    info!(
                        "resolved torrent file {:?} via data_directory fallback → {:?}",
                        fm.path, fallback
                    );
                    match self.file_store.register_file(&fallback).await {
                        Ok(_) => {
                            let candidates = self.db.find_managed_files_by_size(fm.size).await?;
                            if let Some((file_id, _)) = candidates.first() {
                                memberships.push((fm.file_index, *file_id, fm.path.clone()));
                            }
                        }
                        Err(e) => warn!("failed to register fallback file {:?}: {e}", fallback),
                    }
                    fallback_path
                } else {
                    warn!(
                        "unresolved torrent file {:?} (size={}) — no matching managed file, fallback {:?} not found",
                        fm.path, fm.size, fallback
                    );
                    String::new()
                }
            } else {
                warn!(
                    "unresolved torrent file {:?} (size={}) — no matching managed file",
                    fm.path, fm.size
                );
                String::new()
            };

            torrent_files.push(TorrentFileInsert {
                file_index: fm.file_index,
                path: fm.path.clone(),
                size: fm.size,
                disk_path: resolved_path,
                is_padding: false,
            });
        }

        let _ = progress_tx.send(AddTorrentProgress {
            phase: "inserting".into(),
            pieces_total: total_pieces,
            info_hash: meta.info_hash_hex.clone(),
            name: meta.name.clone(),
            ..Default::default()
        }).await;

        // Insert torrent into DB
        let info_hash_v2_ref = meta.v2_info.as_ref().map(|v2| v2.info_hash_v2.as_slice());
        self.db
            .upsert_torrent(
                &meta.info_hash,
                &meta.name,
                meta.piece_length,
                meta.total_size,
                &meta.tracker_url_tiers,
                &self.peer_id,
                self.listen_port as i32,
                Some(&meta.info_dict_bytes),
                info_hash_v2_ref,
                meta.version,
            )
            .await?;

        // Insert torrent files
        self.db
            .insert_torrent_files(&meta.info_hash, &torrent_files)
            .await?;

        // Insert piece hashes / placeholders
        if meta.version.has_v2() {
            // V2/Hybrid: insert v2 piece layers and pieces_root
            let v2 = meta.v2_info.as_ref().unwrap();
            for (file_idx, file_entry) in v2.files.iter().enumerate() {
                if let Some(pieces_root) = file_entry.pieces_root {
                    self.db
                        .update_torrent_file_pieces_root(&meta.info_hash, file_idx as i32, &pieces_root)
                        .await?;
                    if let Some(layer_hashes) = v2.piece_layers.get(&pieces_root) {
                        let layer_bytes: Vec<u8> = layer_hashes.iter().flat_map(|h| h.to_vec()).collect();
                        self.db
                            .insert_piece_layers(&meta.info_hash, file_idx as i32, &pieces_root, &layer_bytes)
                            .await?;
                    }
                }
            }

            // Insert placeholder piece records so the have-bitfield works.
            // V2 pieces don't use SHA-1, but we need piece records for have tracking.
            let placeholder_hashes: Vec<[u8; 20]> = (0..total_pieces).map(|_| [0u8; 20]).collect();
            self.db
                .insert_torrent_pieces(&meta.info_hash, &placeholder_hashes)
                .await?;
        } else if let Some(ref v1_pieces) = meta.v1_pieces {
            // V1-only: insert SHA-1 piece hashes
            self.db
                .insert_torrent_pieces(&meta.info_hash, v1_pieces)
                .await?;
        }

        // Create torrent memberships for content-resolved files
        for (file_index, file_id, path_in_torrent) in &memberships {
            self.db
                .insert_torrent_membership(*file_id, &meta.info_hash, *file_index, path_in_torrent)
                .await?;
        }

        // Update state to verifying
        self.db
            .update_torrent_state(&meta.info_hash, "verifying")
            .await?;

        // Build layout from resolved disk paths
        let layout = if meta.version.has_v2() {
            // V2 or Hybrid: piece-aligned layout with padding gaps between files
            Self::build_v2_layout(meta.info_hash, meta.piece_length, &meta.file_metas, &torrent_files)
        } else {
            // V1-only: contiguous layout (v1 pieces span files)
            let mut layout_files = Vec::new();
            let mut offset = 0i64;
            for f in &torrent_files {
                layout_files.push(LayoutFile {
                    file_index: f.file_index,
                    disk_path: PathBuf::from(&f.disk_path),
                    size: f.size,
                    offset_in_torrent: offset,
                    is_padding: f.is_padding,
                });
                offset += f.size;
            }
            TorrentLayout::new(meta.info_hash, meta.piece_length, meta.total_size, layout_files)
        };

        // Warn about files that have a disk_path set but the file is missing on disk
        for tf in &torrent_files {
            if tf.is_padding || tf.disk_path.is_empty() {
                continue;
            }
            if !std::path::Path::new(&tf.disk_path).exists() {
                warn!("disk path missing for [{}] {:?}: {:?}", tf.file_index, tf.path, tf.disk_path);
            }
        }

        // Check if any files were resolved — skip verification if nothing to verify
        let has_any_files = torrent_files.iter().any(|f| !f.disk_path.is_empty());

        let pieces_have = if has_any_files {
            if let Some(ref v2) = meta.v2_info {
                self.verify_pieces_v2(&layout, v2, &progress_tx)
                    .await
                    .context("v2 piece verification failed")?
            } else if let Some(ref v1_pieces) = meta.v1_pieces {
                self.verify_pieces(&layout, v1_pieces, &progress_tx)
                    .await
                    .context("piece verification failed")?
            } else {
                0
            }
        } else {
            info!(
                "no files resolved for {} — registered metadata only",
                hex::encode(meta.info_hash)
            );
            0
        };

        let state = if pieces_have > 0 {
            self.db
                .update_torrent_state(&meta.info_hash, "seeding")
                .await?;

            let piece_layers = meta.v2_info.as_ref().map(|v2| v2.piece_layers.clone()).unwrap_or_default();
            self.start_swarm(meta.info_hash, &meta.name, meta.piece_length, meta.total_size, meta.tracker_url_tiers.clone(), Some(meta.info_dict_bytes.clone()), meta.version, piece_layers)
                .await?;

            "seeding"
        } else {
            self.db
                .update_torrent_state(&meta.info_hash, "registered")
                .await?;

            "registered"
        };

        Ok(AddTorrentResult {
            info_hash: meta.info_hash_hex,
            name: meta.name,
            pieces_total: total_pieces,
            pieces_have,
            state: state.to_string(),
        })
    }

    /// Extract v1 metadata from raw torrent bytes using lava_torrent.
    fn extract_v1_metadata(raw_torrent_bytes: &[u8], torrent_path: &str) -> Result<TorrentMetaInternal> {
        let torrent = lava_torrent::torrent::v1::Torrent::read_from_file(torrent_path)
            .with_context(|| format!("failed to read torrent: {torrent_path}"))?;

        let info_hash_hex = torrent.info_hash();
        let info_hash_bytes = hex::decode(&info_hash_hex).context("invalid info_hash")?;
        let info_hash: [u8; 20] = info_hash_bytes
            .try_into()
            .map_err(|_| anyhow::anyhow!("info_hash not 20 bytes"))?;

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

        let file_metas: Vec<TorrentFileMetaInternal> = if let Some(ref files) = torrent.files {
            files
                .iter()
                .enumerate()
                .map(|(i, f)| TorrentFileMetaInternal {
                    file_index: i as i32,
                    path: f.path.to_string_lossy().into_owned(),
                    size: f.length,
                    is_padding: FileAttributes::from_lava_file(f).is_padding(),
                })
                .collect()
        } else {
            vec![TorrentFileMetaInternal {
                file_index: 0,
                path: torrent.name.clone(),
                size: torrent.length,
                is_padding: false,
            }]
        };

        let total_size: i64 = file_metas.iter().map(|f| f.size).sum();

        let tracker_url_tiers = if let Some(ref announce_list) = torrent.announce_list {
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

        let info_dict_bytes = crate::torrent::info_dict::extract_raw_info_dict(raw_torrent_bytes)
            .context("failed to extract info dict from torrent")?;

        Ok(TorrentMetaInternal {
            info_hash,
            info_hash_hex,
            name,
            piece_length,
            total_size,
            file_metas,
            tracker_url_tiers,
            info_dict_bytes,
            v1_pieces: Some(all_pieces),
            v2_info: None,
            version: TorrentVersion::V1Only,
        })
    }

    /// Extract tracker URL tiers from raw bencode (for v2 torrents without lava_torrent).
    fn extract_tracker_tiers_from_raw(raw_bytes: &[u8]) -> Vec<Vec<String>> {
        let value: serde_bencode::value::Value = match serde_bencode::from_bytes(raw_bytes) {
            Ok(v) => v,
            Err(_) => return vec![],
        };
        let dict = match value {
            serde_bencode::value::Value::Dict(d) => d,
            _ => return vec![],
        };

        // Check announce-list first (BEP 12)
        if let Some(serde_bencode::value::Value::List(tiers)) = dict.get(&b"announce-list"[..].to_vec()) {
            let parsed_tiers: Vec<Vec<String>> = tiers
                .iter()
                .filter_map(|tier| {
                    if let serde_bencode::value::Value::List(urls) = tier {
                        let tier_urls: Vec<String> = urls
                            .iter()
                            .filter_map(|u| {
                                if let serde_bencode::value::Value::Bytes(b) = u {
                                    Some(String::from_utf8_lossy(b).into_owned())
                                } else {
                                    None
                                }
                            })
                            .collect();
                        if tier_urls.is_empty() { None } else { Some(tier_urls) }
                    } else {
                        None
                    }
                })
                .collect();
            if !parsed_tiers.is_empty() {
                return parsed_tiers;
            }
        }

        // Fallback to single announce
        if let Some(serde_bencode::value::Value::Bytes(announce)) = dict.get(&b"announce"[..].to_vec()) {
            let url = String::from_utf8_lossy(announce).into_owned();
            if !url.is_empty() {
                return vec![vec![url]];
            }
        }

        vec![]
    }

    /// Build a v2 piece-aligned layout with synthetic padding between files.
    fn build_v2_layout(
        info_hash: [u8; 20],
        piece_length: i64,
        file_metas: &[TorrentFileMetaInternal],
        torrent_files: &[TorrentFileInsert],
    ) -> TorrentLayout {
        let mut layout_files = Vec::new();
        let mut offset: i64 = 0;

        for fm in file_metas {
            if fm.size == 0 {
                continue;
            }

            let disk_path = torrent_files
                .iter()
                .find(|tf| tf.file_index == fm.file_index)
                .map(|tf| tf.disk_path.clone())
                .unwrap_or_default();

            layout_files.push(LayoutFile {
                file_index: fm.file_index,
                disk_path: PathBuf::from(&disk_path),
                size: fm.size,
                offset_in_torrent: offset,
                is_padding: fm.is_padding,
            });

            let file_end = offset + fm.size;
            let aligned_end = ((file_end + piece_length - 1) / piece_length) * piece_length;
            let gap = aligned_end - file_end;
            if gap > 0 {
                layout_files.push(LayoutFile {
                    file_index: -1,
                    disk_path: PathBuf::new(),
                    size: gap,
                    offset_in_torrent: file_end,
                    is_padding: true,
                });
            }
            offset = aligned_end;
        }

        TorrentLayout::new(info_hash, piece_length, offset, layout_files)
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
            let data = match self.piece_reader.read_piece(layout, piece_idx).await {
                Ok(data) => data,
                Err(e) => {
                    debug!(
                        "piece {piece_idx} unreadable (missing file?): {e} for {}",
                        hex::encode(layout.info_hash)
                    );
                    // Skip — mark as not-have (default)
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
                    continue;
                }
            };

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

    /// Verify pieces for a v2 torrent using merkle tree verification.
    async fn verify_pieces_v2(
        &self,
        layout: &TorrentLayout,
        v2_info: &crate::torrent::v2::V2TorrentInfo,
        progress_tx: &mpsc::Sender<AddTorrentProgress>,
    ) -> Result<u32> {
        use crate::torrent::merkle::{self, MerkleVerifier, MerkleVerifyAction, MerkleVerifyEvent};

        let mut have = 0u32;
        let mut verified_indices: Vec<i32> = Vec::new();
        let mut global_piece_offset: u32 = 0;
        let mut total_pieces: u32 = 0;

        // Compute total pieces across all files
        for file_entry in &v2_info.files {
            if file_entry.length == 0 { continue; }
            total_pieces += ((file_entry.length as u64 + v2_info.piece_length - 1) / v2_info.piece_length) as u32;
        }

        for file_entry in &v2_info.files {
            if file_entry.length == 0 {
                continue;
            }

            let Some(pieces_root) = file_entry.pieces_root else {
                continue;
            };

            let file_pieces = ((file_entry.length as u64 + v2_info.piece_length - 1) / v2_info.piece_length) as u32;

            let mut verifier = MerkleVerifier::new(pieces_root, v2_info.piece_length, file_entry.length as u64);

            // Feed piece layer hashes if available
            if let Some(layer_hashes) = v2_info.piece_layers.get(&pieces_root) {
                verifier.apply(MerkleVerifyEvent::PieceLayerReceived {
                    hashes: layer_hashes.clone(),
                });
            } else if file_pieces == 1 {
                // Single-piece file: the pieces_root IS the piece hash (no separate layer)
                verifier.apply(MerkleVerifyEvent::PieceLayerReceived {
                    hashes: vec![pieces_root],
                });
            }

            if !verifier.has_piece_hashes() {
                debug!(
                    "no piece hashes for file {:?} — skipping verification",
                    file_entry.path
                );
                global_piece_offset += file_pieces;
                continue;
            }

            // Verify each piece for this file
            for file_local_idx in 0..file_pieces {
                let global_idx = global_piece_offset + file_local_idx;
                let data = match self.piece_reader.read_piece(layout, global_idx).await {
                    Ok(data) => data,
                    Err(e) => {
                        debug!(
                            "piece {global_idx} (file {:?}, local {file_local_idx}) unreadable: {e}",
                            file_entry.path
                        );
                        if (global_idx + 1) % 500 == 0 || global_idx + 1 == total_pieces {
                            let _ = progress_tx.send(AddTorrentProgress {
                                phase: "verifying".into(),
                                pieces_done: global_idx + 1,
                                pieces_have: have,
                                pieces_total: total_pieces,
                                info_hash: hex::encode(layout.info_hash),
                                name: String::new(),
                                ..Default::default()
                            }).await;
                        }
                        continue;
                    }
                };

                // Hash each 16 KiB block within this piece
                let leaf_hashes: Vec<merkle::Hash256> = data
                    .chunks(merkle::BLOCK_SIZE)
                    .map(|block| merkle::hash_leaf(block))
                    .collect();

                let actions = verifier.apply(MerkleVerifyEvent::PieceDataHashed {
                    piece_index: file_local_idx,
                    leaf_hashes,
                });

                for action in actions {
                    match action {
                        MerkleVerifyAction::PieceVerified { .. } => {
                            have += 1;
                            verified_indices.push(global_idx as i32);
                        }
                        MerkleVerifyAction::PieceRejected { .. } => {
                            warn!(
                                "piece {global_idx} (file {:?}, local {file_local_idx}) merkle verification failed",
                                file_entry.path
                            );
                        }
                        _ => {}
                    }
                }

                if (global_idx + 1) % 500 == 0 || global_idx + 1 == total_pieces {
                    let _ = progress_tx.send(AddTorrentProgress {
                        phase: "verifying".into(),
                        pieces_done: global_idx + 1,
                        pieces_have: have,
                        pieces_total: total_pieces,
                        info_hash: hex::encode(layout.info_hash),
                        name: String::new(),
                        ..Default::default()
                    }).await;
                }
            }

            global_piece_offset += file_pieces;
        }

        // Batch update all verified pieces
        self.db
            .mark_pieces_have(&layout.info_hash, &verified_indices)
            .await?;

        info!(
            "verified {have}/{total_pieces} v2 pieces for {}",
            hex::encode(layout.info_hash)
        );
        Ok(have)
    }

    /// Reconstruct a V2TorrentInfo from DB data sufficient for verify_pieces_v2.
    async fn load_v2_verify_info(
        &self,
        info_hash: &[u8],
        piece_length: i64,
    ) -> Result<crate::torrent::v2::V2TorrentInfo> {
        use crate::torrent::v2::{V2FileEntry, V2TorrentInfo};
        use crate::torrent::file_attributes::FileAttributes;
        use crate::torrent::merkle::Hash256;

        let file_rows = self.db.get_torrent_files_with_pieces_root(info_hash).await?;
        let piece_layer_rows = self.db.get_all_piece_layers(info_hash).await?;

        let mut piece_layers: HashMap<Hash256, Vec<Hash256>> = HashMap::new();
        for (root_bytes, layer_bytes) in piece_layer_rows {
            if root_bytes.len() == 32 {
                let mut root = [0u8; 32];
                root.copy_from_slice(&root_bytes);
                let hashes: Vec<Hash256> = layer_bytes
                    .chunks(32)
                    .filter_map(|chunk| {
                        if chunk.len() == 32 {
                            let mut h = [0u8; 32];
                            h.copy_from_slice(chunk);
                            Some(h)
                        } else {
                            None
                        }
                    })
                    .collect();
                piece_layers.insert(root, hashes);
            }
        }

        let files: Vec<V2FileEntry> = file_rows
            .into_iter()
            .map(|(_file_index, size, pieces_root_opt)| {
                let pieces_root = pieces_root_opt.and_then(|b| {
                    if b.len() == 32 {
                        let mut h = [0u8; 32];
                        h.copy_from_slice(&b);
                        Some(h)
                    } else {
                        None
                    }
                });
                V2FileEntry {
                    path: vec![],
                    length: size as u64,
                    pieces_root,
                    attributes: FileAttributes::empty(),
                }
            })
            .collect();

        Ok(V2TorrentInfo {
            version: TorrentVersion::V2Only, // doesn't matter for verification
            name: String::new(),
            piece_length: piece_length as u64,
            files,
            piece_layers,
            info_dict_bytes: vec![],
            info_hash_v2: [0u8; 32],
            info_hash_v2_truncated: [0u8; 20],
            info_hash_v1: None,
            v1_pieces: None,
        })
    }

    /// Load piece layers from the DB for a v2/hybrid torrent.
    /// Returns an empty map for v1-only torrents or on error.
    async fn load_piece_layers_for_torrent(
        &self,
        info_hash: &[u8],
    ) -> HashMap<crate::torrent::merkle::Hash256, Vec<crate::torrent::merkle::Hash256>> {
        let mut result = HashMap::new();
        let rows = match self.db.get_all_piece_layers(info_hash).await {
            Ok(rows) => rows,
            Err(_) => return result,
        };
        for (pieces_root_bytes, layer_bytes) in rows {
            if pieces_root_bytes.len() == 32 {
                let mut root = [0u8; 32];
                root.copy_from_slice(&pieces_root_bytes);
                let hashes: Vec<[u8; 32]> = layer_bytes
                    .chunks(32)
                    .filter_map(|chunk| {
                        if chunk.len() == 32 {
                            let mut h = [0u8; 32];
                            h.copy_from_slice(chunk);
                            Some(h)
                        } else {
                            None
                        }
                    })
                    .collect();
                result.insert(root, hashes);
            }
        }
        result
    }

    async fn start_swarm(
        &mut self,
        info_hash: [u8; 20],
        name: &str,
        piece_length: i64,
        total_size: i64,
        tracker_url_tiers: Vec<Vec<String>>,
        info_dict: Option<Vec<u8>>,
        meta_version: TorrentVersion,
        piece_layers: HashMap<crate::torrent::merkle::Hash256, Vec<crate::torrent::merkle::Hash256>>,
    ) -> Result<()> {
        info!("seeding enabled: {} ({})", name, hex::encode(info_hash));
        // Build layout from DB
        let db_files = self.db.get_torrent_layout(&info_hash, meta_version, piece_length).await?;
        let layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let layout_total_size = layout_files.last()
            .map(|f| f.offset_in_torrent + f.size)
            .unwrap_or(0);
        let layout = TorrentLayout::new(info_hash, piece_length, layout_total_size, layout_files);

        // Build have-bitfield from DB
        let have_indices = self.db.get_have_piece_indices(&info_hash).await?;
        let total_pieces = ((layout_total_size + piece_length - 1) / piece_length) as u32;
        let have_bitfield = make_bitfield(total_pieces, &have_indices);

        // Compute `left` bytes for tracker announces
        let have_count = have_indices.len() as u64;
        let left = if have_count >= total_pieces as u64 {
            0
        } else {
            let missing = total_pieces as u64 - have_count;
            // Approximate: all missing pieces are full-size except possibly the last
            let last_piece_size = total_size - (piece_length * (total_pieces as i64 - 1));
            let last_piece_idx = (total_pieces - 1) as i32;
            let last_piece_missing = !have_indices.contains(&last_piece_idx);
            let full_missing = if last_piece_missing { missing - 1 } else { missing };
            let left = full_missing * piece_length as u64;
            if last_piece_missing {
                left + last_piece_size as u64
            } else {
                left
            }
        };

        let cancel = CancellationToken::new();
        let (incoming_tx, incoming_rx) = mpsc::channel(64);

        let info_metadata = info_dict.map(|v| Arc::new(v));

        let manager = SwarmManager::new(
            info_hash,
            self.peer_id,
            layout,
            self.piece_reader.clone(),
            self.tracker_client.clone(),
            AnnounceList::from_tiers(tracker_url_tiers),
            self.db.clone(),
            self.listen_port,
            cancel.clone(),
            incoming_rx,
            have_bitfield,
            left,
            info_metadata,
            meta_version,
            piece_layers,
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

    /// Start (or resume) seeding a torrent that is stopped or registered.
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

    /// Fill a partial file from a seeding torrent's verified source.
    /// Copies missing piece data from the source layout into the target file.
    pub async fn fill_file(
        &self,
        target_path: &str,
        source_info_hash: &[u8; 20],
        source_file_index: i32,
    ) -> Result<FillFileResult> {
        // 1. Validate source torrent exists and is seeding
        let torrent_info = self.db.get_torrent_info(source_info_hash).await?
            .ok_or_else(|| anyhow::anyhow!("source torrent not found"))?;

        if torrent_info.state != "seeding" {
            bail!("source torrent is not seeding (state: {})", torrent_info.state);
        }

        // 2. Get source layout and find the target file entry
        let db_files = self.db.get_torrent_layout(source_info_hash, torrent_info.meta_version, torrent_info.piece_length).await?;
        let source_file = db_files.iter()
            .find(|f| f.file_index == source_file_index)
            .ok_or_else(|| anyhow::anyhow!("file_index {} not found in torrent", source_file_index))?;

        let expected_size = source_file.size;

        // Validate target file exists and has correct size
        let target = PathBuf::from(target_path);
        let target_meta = std::fs::metadata(&target)
            .with_context(|| format!("cannot stat target file: {target_path}"))?;

        if target_meta.len() as i64 != expected_size {
            bail!(
                "target file size mismatch: expected {} but got {}",
                expected_size,
                target_meta.len()
            );
        }

        // 3. Build source layout (uses complete copy's disk_paths)
        let source_layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let source_layout = TorrentLayout::new(
            *source_info_hash,
            torrent_info.piece_length,
            torrent_info.total_size,
            source_layout_files,
        );

        // 4. Build target layout: clone source, replace disk_path for target file_index
        let target_layout_files: Vec<LayoutFile> = source_layout.files.iter().map(|f| {
            if f.file_index == source_file_index {
                LayoutFile {
                    file_index: f.file_index,
                    disk_path: target.clone(),
                    size: f.size,
                    offset_in_torrent: f.offset_in_torrent,
                    is_padding: f.is_padding,
                }
            } else {
                f.clone()
            }
        }).collect();
        let target_layout = TorrentLayout::new(
            *source_info_hash,
            torrent_info.piece_length,
            torrent_info.total_size,
            target_layout_files,
        );

        // 5. Compute piece range overlapping the target file
        let file_abs_start = source_layout.files.iter()
            .find(|f| f.file_index == source_file_index)
            .unwrap()
            .offset_in_torrent;
        let file_abs_end = file_abs_start + expected_size;
        let piece_length = torrent_info.piece_length;
        let first_piece = (file_abs_start / piece_length) as u32;
        let last_piece = (((file_abs_end - 1).max(0)) / piece_length) as u32;

        // Get piece hashes
        let piece_hashes = self.db.get_piece_hashes(source_info_hash).await?;
        let expected_hashes: Vec<[u8; 20]> = piece_hashes.into_iter().map(|(_, h)| h).collect();

        // 6. PRE-CHECK: verify pieces from target, track nonzero and verified counts
        let mut pieces_nonzero = 0u32;
        let mut pieces_verified = 0u32;
        let mut failed_pieces: Vec<u32> = Vec::new();

        for piece_idx in first_piece..=last_piece {
            let data = match self.piece_reader.read_piece(&target_layout, piece_idx).await {
                Ok(data) => data,
                Err(_) => {
                    failed_pieces.push(piece_idx);
                    continue;
                }
            };

            // Check if data is all zeros
            let is_zero = data.iter().all(|&b| b == 0);
            if !is_zero {
                pieces_nonzero += 1;
            }

            // SHA-1 verify
            let mut hasher = Sha1::new();
            hasher.update(&data);
            let hash: [u8; 20] = hasher.finalize().into();

            if hash == expected_hashes[piece_idx as usize] {
                pieces_verified += 1;
            } else {
                failed_pieces.push(piece_idx);
            }
        }

        let pieces_checked = last_piece - first_piece + 1;

        // Safety check: if file has non-zero data but insufficient piece overlap, reject
        if pieces_nonzero > 0 {
            let threshold = ((pieces_nonzero as f64) * 0.01).ceil() as u32;
            if pieces_verified < threshold {
                bail!(
                    "target file has data ({} non-zero pieces) but insufficient piece overlap \
                     ({} verified, need at least {})",
                    pieces_nonzero, pieces_verified, threshold
                );
            }
        }

        // 7. FILL: for each piece that failed verification, copy from source
        let mut pieces_filled = 0u32;
        let mut pieces_failed = 0u32;

        for &piece_idx in &failed_pieces {
            // Read full piece from source layout
            let source_data = match self.piece_reader.read_piece(&source_layout, piece_idx).await {
                Ok(data) => data,
                Err(e) => {
                    warn!("fill: cannot read source piece {}: {e}", piece_idx);
                    pieces_failed += 1;
                    continue;
                }
            };

            // Verify source piece hash
            let mut hasher = Sha1::new();
            hasher.update(&source_data);
            let source_hash: [u8; 20] = hasher.finalize().into();

            if source_hash != expected_hashes[piece_idx as usize] {
                warn!("fill: source piece {} hash mismatch, skipping", piece_idx);
                pieces_failed += 1;
                continue;
            }

            // Write ONLY the bytes overlapping the target file
            let piece_abs_start = piece_idx as i64 * piece_length;
            let tp = target.clone();
            let sd = source_data;
            let fas = file_abs_start;
            let fs = expected_size;

            let write_result = tokio::task::spawn_blocking(move || {
                write_piece_to_file(&tp, &sd, piece_abs_start, fas, fs)
            }).await.context("spawn_blocking join error")?;

            match write_result {
                Ok(()) => pieces_filled += 1,
                Err(e) => {
                    warn!("fill: write piece {} failed: {e}", piece_idx);
                    pieces_failed += 1;
                }
            }
        }

        // 8. RE-VERIFY: read each filled piece from target_layout, confirm hash
        let mut all_verified = true;
        for piece_idx in first_piece..=last_piece {
            let data = match self.piece_reader.read_piece(&target_layout, piece_idx).await {
                Ok(data) => data,
                Err(e) => {
                    warn!("fill: re-verify piece {} unreadable: {e}", piece_idx);
                    all_verified = false;
                    continue;
                }
            };

            let mut hasher = Sha1::new();
            hasher.update(&data);
            let hash: [u8; 20] = hasher.finalize().into();

            if hash != expected_hashes[piece_idx as usize] {
                warn!("fill: re-verify piece {} hash mismatch", piece_idx);
                all_verified = false;
            }
        }

        // 9. REGISTER: if all pieces pass, register target file
        let mut file_registered = false;
        let mut file_id = 0i64;

        if all_verified {
            match self.file_store.register_file(&target).await {
                Ok(result) => {
                    file_registered = true;
                    file_id = match result {
                        crate::storage::file_store::RegisterResult::Registered(id) => id,
                        crate::storage::file_store::RegisterResult::AlreadyKnown(id) => id,
                    };
                    info!(
                        "fill_file: registered {} (file_id={})",
                        target_path, file_id
                    );
                }
                Err(e) => {
                    warn!("fill_file: failed to register {}: {e}", target_path);
                }
            }
        }

        info!(
            "fill_file: checked={}, filled={}, already_ok={}, failed={}, registered={}",
            pieces_checked, pieces_filled, pieces_verified, pieces_failed, file_registered
        );

        Ok(FillFileResult {
            pieces_checked,
            pieces_filled,
            pieces_already_ok: pieces_verified,
            pieces_failed,
            file_registered,
            file_id,
        })
    }
}

#[derive(Debug)]
pub struct FillFileResult {
    pub pieces_checked: u32,
    pub pieces_filled: u32,
    pub pieces_already_ok: u32,
    pub pieces_failed: u32,
    pub file_registered: bool,
    pub file_id: i64,
}

pub struct AddTorrentResult {
    pub info_hash: String,
    pub name: String,
    pub pieces_total: u32,
    pub pieces_have: u32,
    pub state: String,
}

pub struct AttachResult {
    pub files_resolved: u32,
    pub pieces_have: u32,
    pub pieces_total: u32,
    pub state: String,
}

pub struct DetachResult {
    pub files_detached: u32,
    pub pieces_have: u32,
    pub pieces_total: u32,
    pub state: String,
}

/// Write only the bytes of a piece that overlap a specific file.
/// `piece_data` is the full piece content.
/// `piece_abs_start` is the piece's byte offset within the torrent.
/// `file_abs_start` / `file_size` define the file's position within the torrent.
fn write_piece_to_file(
    target_path: &std::path::Path,
    piece_data: &[u8],
    piece_abs_start: i64,
    file_abs_start: i64,
    file_size: i64,
) -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let piece_abs_end = piece_abs_start + piece_data.len() as i64;
    let file_abs_end = file_abs_start + file_size;

    let overlap_start = piece_abs_start.max(file_abs_start);
    let overlap_end = piece_abs_end.min(file_abs_end);

    if overlap_start >= overlap_end {
        return Ok(()); // no overlap
    }

    // Offset within piece_data where the overlap begins
    let data_offset = (overlap_start - piece_abs_start) as usize;
    let data_len = (overlap_end - overlap_start) as usize;

    // Offset within the target file where we write
    let file_write_offset = overlap_start - file_abs_start;

    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .open(target_path)
        .with_context(|| format!("open {:?} for writing", target_path))?;
    f.seek(SeekFrom::Start(file_write_offset as u64))?;
    f.write_all(&piece_data[data_offset..data_offset + data_len])?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::own::TorrentFileInsert;
    use sha1::{Digest, Sha1};
    use std::io::Write;
    use tempfile::TempDir;

    /// Build a SeedingCoordinator backed by an in-memory DB (no real networking).
    async fn test_coordinator() -> SeedingCoordinator {
        let db = OwnDb::connect_in_memory().await.unwrap();
        let routes: SwarmRoutes = Arc::new(tokio::sync::RwLock::new(HashMap::new()));
        SeedingCoordinator::new(db, routes, [0u8; 20], 0)
    }

    /// Helper: compute SHA-1 of a chunk.
    fn sha1_hash(data: &[u8]) -> [u8; 20] {
        let mut h = Sha1::new();
        h.update(data);
        h.finalize().into()
    }

    #[tokio::test]
    async fn fill_file_copies_missing_pieces() {
        let coord = test_coordinator().await;
        let db = coord.db();
        let tmp = TempDir::new().unwrap();

        // Parameters
        let piece_length: i64 = 1024;
        let file_size: i64 = 4096; // 4 pieces exactly
        let num_pieces = 4usize;

        // Create source file with deterministic content
        let source_path = tmp.path().join("source.bin");
        let mut source_data = vec![0u8; file_size as usize];
        for i in 0..file_size as usize {
            source_data[i] = ((i % 251) + 1) as u8; // non-zero pattern
        }
        std::fs::write(&source_path, &source_data).unwrap();

        // Compute piece hashes from source
        let piece_hashes: Vec<[u8; 20]> = (0..num_pieces)
            .map(|i| {
                let start = i * piece_length as usize;
                let end = ((i + 1) * piece_length as usize).min(file_size as usize);
                sha1_hash(&source_data[start..end])
            })
            .collect();

        // Set up torrent in DB
        let info_hash: [u8; 20] = [0xDD; 20];
        db.upsert_torrent(
            &info_hash,
            "test-fill",
            piece_length,
            file_size,
            &[],
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        ).await.unwrap();

        db.insert_torrent_files(
            &info_hash,
            &[TorrentFileInsert {
                file_index: 0,
                path: "source.bin".to_string(),
                size: file_size,
                disk_path: source_path.to_string_lossy().into_owned(),
                is_padding: false,
            }],
        ).await.unwrap();

        db.insert_torrent_pieces(&info_hash, &piece_hashes).await.unwrap();
        let all_indices: Vec<i32> = (0..num_pieces as i32).collect();
        db.mark_pieces_have(&info_hash, &all_indices).await.unwrap();
        db.update_torrent_state(&info_hash, "seeding").await.unwrap();

        // Register source file so it gets a managed_file entry
        let sha256 = {
            use sha2::{Sha256, Digest as _};
            let mut h = Sha256::new();
            h.update(&source_data);
            let r: [u8; 32] = h.finalize().into();
            r
        };
        let file_id = db.upsert_managed_file(&sha256, file_size).await.unwrap();
        db.upsert_file_location(
            file_id,
            &source_path.to_string_lossy(),
            1,
            1,
        ).await.unwrap();
        db.insert_torrent_membership(file_id, &info_hash, 0, "source.bin")
            .await
            .unwrap();

        // Create partial target file: pieces 0 and 1 are correct, pieces 2 and 3 are zeroed
        let target_path = tmp.path().join("target.bin");
        let mut target_data = vec![0u8; file_size as usize];
        // Copy first two pieces from source
        target_data[..2048].copy_from_slice(&source_data[..2048]);
        {
            let mut f = std::fs::File::create(&target_path).unwrap();
            f.write_all(&target_data).unwrap();
        }

        // Call fill_file
        let result = coord
            .fill_file(
                &target_path.to_string_lossy(),
                &info_hash,
                0,
            )
            .await
            .unwrap();

        assert_eq!(result.pieces_checked, 4);
        assert_eq!(result.pieces_already_ok, 2, "pieces 0 and 1 should already match");
        assert_eq!(result.pieces_filled, 2, "pieces 2 and 3 should be filled");
        assert_eq!(result.pieces_failed, 0);
        assert!(result.file_registered, "completed file should be registered");
        assert!(result.file_id > 0);

        // Verify the target file now matches the source
        let final_data = std::fs::read(&target_path).unwrap();
        assert_eq!(final_data, source_data, "target should match source after fill");
    }

    #[tokio::test]
    async fn fill_file_rejects_unrelated_file() {
        let coord = test_coordinator().await;
        let db = coord.db();
        let tmp = TempDir::new().unwrap();

        let piece_length: i64 = 1024;
        let file_size: i64 = 4096;
        let num_pieces = 4usize;

        // Create source file
        let source_path = tmp.path().join("source.bin");
        let source_data: Vec<u8> = (0..file_size as usize).map(|i| ((i % 251) + 1) as u8).collect();
        std::fs::write(&source_path, &source_data).unwrap();

        let piece_hashes: Vec<[u8; 20]> = (0..num_pieces)
            .map(|i| {
                let start = i * piece_length as usize;
                let end = ((i + 1) * piece_length as usize).min(file_size as usize);
                sha1_hash(&source_data[start..end])
            })
            .collect();

        let info_hash: [u8; 20] = [0xEE; 20];
        db.upsert_torrent(&info_hash, "test-reject", piece_length, file_size, &[], &[0u8; 20], 6881, None, None, TorrentVersion::V1Only)
            .await.unwrap();
        db.insert_torrent_files(&info_hash, &[TorrentFileInsert {
            file_index: 0,
            path: "source.bin".to_string(),
            size: file_size,
            disk_path: source_path.to_string_lossy().into_owned(),
            is_padding: false,
        }]).await.unwrap();
        db.insert_torrent_pieces(&info_hash, &piece_hashes).await.unwrap();
        let all_indices: Vec<i32> = (0..num_pieces as i32).collect();
        db.mark_pieces_have(&info_hash, &all_indices).await.unwrap();
        db.update_torrent_state(&info_hash, "seeding").await.unwrap();

        // Create target with completely different (non-zero) content — no pieces match
        let target_path = tmp.path().join("unrelated.bin");
        let unrelated_data: Vec<u8> = (0..file_size as usize).map(|i| ((i % 97) + 100) as u8).collect();
        std::fs::write(&target_path, &unrelated_data).unwrap();

        let result = coord.fill_file(&target_path.to_string_lossy(), &info_hash, 0).await;
        assert!(result.is_err(), "should reject unrelated file");
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("insufficient piece overlap"),
            "error should mention insufficient overlap, got: {err_msg}"
        );
    }

    #[test]
    fn write_piece_to_file_handles_boundary() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("test.bin");

        // Create a 100-byte file filled with zeros
        std::fs::write(&path, vec![0u8; 100]).unwrap();

        // Simulate writing a piece that starts 10 bytes before the file
        // piece_abs_start = 90 (in torrent), file_abs_start = 100, file_size = 100
        // So the overlap is [100, 110) → first 10 bytes of the file
        let piece_data: Vec<u8> = (0..20).collect();
        write_piece_to_file(&path, &piece_data, 90, 100, 100).unwrap();

        let result = std::fs::read(&path).unwrap();
        // Bytes [100..110) of torrent = piece_data[10..20] written to file offset 0..10
        assert_eq!(&result[0..10], &(10..20u8).collect::<Vec<u8>>());
        // Rest should still be zeros
        assert!(result[10..].iter().all(|&b| b == 0));
    }
}

