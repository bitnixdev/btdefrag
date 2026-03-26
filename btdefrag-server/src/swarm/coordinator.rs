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

use lava_torrent::bencode::BencodeElem;

use crate::db::own::{OwnDb, TorrentFileInsert};
use crate::storage::file_store::FileStore;
use crate::storage::piece_reader::{LayoutFile, PieceReader, TorrentLayout};

/// Check if a torrent file is a BEP 47 padding file.
/// Padding files have an `attr` field containing `"p"` in their extra_fields.
fn is_padding_file(file: &lava_torrent::torrent::v1::File) -> bool {
    file.extra_fields.as_ref().is_some_and(|ef| {
        match ef.get("attr") {
            Some(BencodeElem::String(s)) => s.contains('p'),
            Some(BencodeElem::Bytes(b)) => b.contains(&b'p'),
            _ => false,
        }
    })
}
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
use crate::tracker::http::TrackerClient;

struct ActiveSwarm {
    cancel: CancellationToken,
    incoming_tx: mpsc::Sender<IncomingPeer>,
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

            match self.start_swarm(info_hash, &t.name, t.piece_length, t.total_size, t.tracker_urls).await {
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

            match self.try_resolve_and_seed(info_hash, &t.name, t.piece_length, t.total_size, t.tracker_urls).await {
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
        tracker_urls: Vec<String>,
    ) -> Result<bool> {
        // Get torrent file list from DB
        let db_file_layout = self.db.get_torrent_layout(&info_hash).await?;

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
        let db_files = self.db.get_torrent_layout(&info_hash).await?;
        let layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let layout = TorrentLayout::new(info_hash, piece_length, total_size, layout_files);

        // Get piece hashes from DB
        let piece_hashes = self.db.get_piece_hashes(&info_hash).await?;
        let expected: Vec<[u8; 20]> = piece_hashes.into_iter().map(|(_, h)| h).collect();

        if expected.is_empty() {
            return Ok(false);
        }

        // Use a dummy progress channel (no client listening) — drop receiver immediately
        // so sends fail fast instead of blocking on a full buffer.
        let (progress_tx, _) = mpsc::channel(1);

        self.db.update_torrent_state(&info_hash, "verifying").await?;

        let pieces_have = self
            .verify_pieces(&layout, &expected, &progress_tx)
            .await
            .context("piece verification failed")?;

        if pieces_have > 0 {
            self.db.update_torrent_state(&info_hash, "seeding").await?;
            self.start_swarm(info_hash, name, piece_length, total_size, tracker_urls).await?;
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
        let db_file_layout = self.db.get_torrent_layout(info_hash).await?;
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
        let db_files = self.db.get_torrent_layout(info_hash).await?;
        let layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let layout = TorrentLayout::new(*info_hash, torrent_info.piece_length, torrent_info.total_size, layout_files);

        let piece_hashes = self.db.get_piece_hashes(info_hash).await?;
        let expected: Vec<[u8; 20]> = piece_hashes.into_iter().map(|(_, h)| h).collect();
        let total_pieces = expected.len() as u32;

        let (progress_tx, _) = mpsc::channel(1);
        self.db.update_torrent_state(info_hash, "verifying").await?;

        let pieces_have = if !expected.is_empty() && files_resolved > 0 {
            self.verify_pieces(&layout, &expected, &progress_tx).await
                .context("piece verification failed")?
        } else {
            0
        };

        let state = if pieces_have > 0 {
            self.db.update_torrent_state(info_hash, "seeding").await?;
            self.start_swarm(
                *info_hash,
                &torrent_info.name,
                torrent_info.piece_length,
                torrent_info.total_size,
                torrent_info.tracker_urls,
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
        let layout_after = self.db.get_torrent_layout(info_hash).await?;
        let total_pieces = ((torrent_info.total_size + piece_length - 1) / piece_length) as u32;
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
            self.start_swarm(
                *info_hash,
                &torrent_info.name,
                torrent_info.piece_length,
                torrent_info.total_size,
                torrent_info.tracker_urls,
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

        // Build torrent file list (metadata only — no disk paths yet)
        struct TorrentFileMeta {
            file_index: i32,
            path: String,
            size: i64,
            is_padding: bool,
        }
        let file_metas: Vec<TorrentFileMeta> = if let Some(ref files) = torrent.files {
            files
                .iter()
                .enumerate()
                .map(|(i, f)| TorrentFileMeta {
                    file_index: i as i32,
                    path: f.path.to_string_lossy().into_owned(),
                    size: f.length,
                    is_padding: is_padding_file(f),
                })
                .collect()
        } else {
            vec![TorrentFileMeta {
                file_index: 0,
                path: torrent.name.clone(),
                size: torrent.length,
                is_padding: false,
            }]
        };

        let total_size: i64 = file_metas.iter().map(|f| f.size).sum();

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
            phase: "resolving".into(),
            pieces_total: total_pieces,
            info_hash: info_hash_hex.clone(),
            name: name.clone(),
            ..Default::default()
        }).await;

        // Resolve each torrent file to a disk path via content-addressed lookup.
        // Primary: match by file size in managed_files → file_locations.
        // Fallback: data_directory hint (filename-based, if provided).
        let data_dir = if data_directory.is_empty() {
            None
        } else {
            Some(PathBuf::from(data_directory))
        };

        let mut torrent_files = Vec::new();
        let mut memberships: Vec<(i32, i64, String)> = Vec::new(); // (file_index, file_id, path_in_torrent)

        for fm in &file_metas {
            // Padding files are synthetic zero-content files (BEP 47) — skip resolution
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

            // Try content-based resolution first
            let candidates = self.db.find_managed_files_by_size(fm.size).await?;

            let resolved_path = if let Some((file_id, disk_path)) = candidates.first() {
                info!(
                    "resolved torrent file {:?} (size={}) → {} (file_id={})",
                    fm.path, fm.size, disk_path, file_id
                );
                memberships.push((fm.file_index, *file_id, fm.path.clone()));
                disk_path.clone()
            } else if let Some(ref dd) = data_dir {
                // Fallback: try data_directory + torrent_name + path (multi-file),
                // then data_directory + path (single-file where name == path).
                let fallback_nested = dd.join(&name).join(&fm.path);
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
                    // Register the file so we create a membership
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

        // Insert torrent files (with resolved disk paths as cache)
        self.db
            .insert_torrent_files(&info_hash, &torrent_files)
            .await?;

        // Insert torrent pieces
        self.db
            .insert_torrent_pieces(&info_hash, &all_pieces)
            .await?;

        // Create torrent memberships for content-resolved files
        for (file_index, file_id, path_in_torrent) in &memberships {
            self.db
                .insert_torrent_membership(*file_id, &info_hash, *file_index, path_in_torrent)
                .await?;
        }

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
                is_padding: f.is_padding,
            });
            offset += f.size;
        }

        // Log missing/unresolved files (skip padding files — they have no disk content)
        for lf in &layout_files {
            if lf.is_padding {
                continue;
            }
            if lf.disk_path.as_os_str().is_empty() || !lf.disk_path.exists() {
                warn!("missing file (will skip overlapping pieces): {:?}", lf.disk_path);
            }
        }

        let layout = TorrentLayout::new(info_hash, piece_length, total_size, layout_files.clone());

        // Check if any files were resolved — skip verification if nothing to verify
        let has_any_files = torrent_files.iter().any(|f| !f.disk_path.is_empty());

        let pieces_have = if has_any_files {
            // Verify pieces via SHA-1 (missing files → pieces marked not-have)
            self.verify_pieces(&layout, &all_pieces, &progress_tx)
                .await
                .context("piece verification failed")?
        } else {
            info!(
                "no files resolved for {} — registered metadata only",
                hex::encode(info_hash)
            );
            0
        };

        let state = if pieces_have > 0 {
            // Start seeding whatever pieces we have
            self.db
                .update_torrent_state(&info_hash, "seeding")
                .await?;

            self.start_swarm(info_hash, &name, piece_length, total_size, tracker_urls.clone())
                .await?;

            "seeding"
        } else {
            // No data yet — park as registered, ready for files to be attached later
            self.db
                .update_torrent_state(&info_hash, "registered")
                .await?;

            "registered"
        };

        Ok(AddTorrentResult {
            info_hash: info_hash_hex,
            name,
            pieces_total: total_pieces,
            pieces_have,
            state: state.to_string(),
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

    async fn start_swarm(
        &mut self,
        info_hash: [u8; 20],
        name: &str,
        piece_length: i64,
        total_size: i64,
        tracker_urls: Vec<String>,
    ) -> Result<()> {
        info!("seeding enabled: {} ({})", name, hex::encode(info_hash));
        // Build layout from DB
        let db_files = self.db.get_torrent_layout(&info_hash).await?;
        let layout_files: Vec<LayoutFile> = db_files.into_iter().map(Into::into).collect();
        let layout = TorrentLayout::new(info_hash, piece_length, total_size, layout_files);

        // Build have-bitfield from DB
        let have_indices = self.db.get_have_piece_indices(&info_hash).await?;
        let total_pieces = ((total_size + piece_length - 1) / piece_length) as u32;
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
            have_bitfield,
            left,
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

