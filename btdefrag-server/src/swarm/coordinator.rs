// Seeding coordinator: owns global seeding state, spawns swarms.

use anyhow::{Context, Result, bail};
use log::{debug, info, warn};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use btdefrag_proto::btdefrag::{AddTorrentProgress, ScanProgress};

use crate::bep::{
    bep_0003::{bitfield::Bitfield, piece::PieceHash},
    bep_0012::AnnounceList,
    bep_0052::{layers::PieceLayers, layout::VerificationPlan, metainfo::TorrentVersion},
};
use crate::db::own::OwnDb;
use crate::storage::file_store::FileStore;
use crate::storage::layout::{TorrentFile, TorrentLayout};
use crate::storage::scan::DirectoryScan;
use crate::swarm::inbound::{IncomingPeer, SwarmRoutes};
use crate::swarm::network::SwarmIdentity;
use crate::swarm::seeding::{SeedView, SeedingSwarm};
use crate::torrent::{Metainfo, Verification};
use crate::tracker::TrackerClient;

mod merkle;

struct ActiveSwarm {
    contents: tokio::sync::watch::Sender<Arc<SeedView>>,
    cancel: CancellationToken,
    incoming_tx: mpsc::Sender<IncomingPeer>,
}

pub struct SeedingCoordinator {
    http_seed: bool,
    super_seed: bool,
    db: OwnDb,
    file_store: FileStore,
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
        tracker_client: Arc<TrackerClient>,
    ) -> Self {
        let file_store = FileStore::new(db.clone());
        Self {
            db,
            file_store,
            tracker_client,
            routes,
            peer_id,
            listen_port,
            active_swarms: HashMap::new(),
            super_seed: false,
            http_seed: false,
        }
    }

    pub fn http_seeding(self, enabled: bool) -> Self {
        Self {
            http_seed: enabled,
            ..self
        }
    }

    /// Apply initial distribution only to complete seeds started here.
    pub fn superseeding(self, super_seed: bool) -> Self {
        Self { super_seed, ..self }
    }

    /// Access the database handle (for seeding loop delegation).
    pub fn db(&self) -> &OwnDb {
        &self.db
    }

    /// Access the file store (for seeding loop delegation).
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

            if t.meta_version == TorrentVersion::Merkle {
                let layout = self
                    .db
                    .get_torrent_layout(&info_hash, t.meta_version, t.piece_length)
                    .await?;
                match self
                    .verify_merkle(&layout, t.info_dict.as_deref(), t.piece_length)
                    .await
                {
                    Ok(0) => {
                        self.db
                            .update_torrent_state(&info_hash, "registered")
                            .await?;
                        continue;
                    }
                    Err(error) => {
                        warn!("cannot authenticate restored Merkle seed: {error}");
                        continue;
                    }
                    Ok(_) => {}
                }
            }
            let version = if t.meta_version == TorrentVersion::Hybrid {
                match self
                    .resume_hybrid(
                        info_hash,
                        t.info_dict.as_deref(),
                        t.info_hash_v2.as_deref(),
                        t.piece_length,
                    )
                    .await
                {
                    Ok(Some(version)) => version,
                    Ok(None) => {
                        self.db
                            .update_torrent_state(&info_hash, "registered")
                            .await?;
                        continue;
                    }
                    Err(error) => {
                        warn!(
                            "failed to authenticate restored hybrid {}: {error}",
                            hex::encode(info_hash)
                        );
                        continue;
                    }
                }
            } else {
                t.meta_version
            };
            let piece_layers = if version.has_v2() {
                self.load_piece_layers_for_torrent(&info_hash, t.piece_length)
                    .await
            } else {
                PieceLayers::default()
            };
            match self
                .start_swarm(
                    info_hash,
                    &t.name,
                    t.piece_length,
                    t.tracker_url_tiers,
                    t.info_dict,
                    version,
                    piece_layers,
                )
                .await
            {
                Ok(()) => info!("resumed seeding: {} ({})", t.name, hex::encode(info_hash)),
                Err(e) => warn!("failed to resume {}: {e}", t.name),
            }
        }

        // Check registered torrents for newly available files
        self.check_inactive_torrents().await?;

        Ok(())
    }

    /// Older have bits may reflect SHA-1 alone, even when v2 roots were
    /// persisted. Reconstruct the original file tree before advertising v2.
    async fn resume_hybrid(
        &self,
        hash: [u8; 20],
        info: Option<&[u8]>,
        full_hash: Option<&[u8]>,
        length: i64,
    ) -> Result<Option<TorrentVersion>> {
        let bytes = info.context("missing hybrid info dictionary")?;
        let records = self.db.get_torrent_files_with_pieces_root(&hash).await?;
        if full_hash.is_none() || !records.iter().any(|(_, _, root)| root.is_some()) {
            return Ok(Some(TorrentVersion::V1Only));
        }
        let meta = Metainfo::restore(
            bytes,
            self.db.get_all_piece_layers(&hash).await?,
            Vec::new(),
        )?;
        let Verification::Hybrid { hashes, v2 } = &meta.verification else {
            bail!("expected hybrid metainfo")
        };
        let layout = self
            .db
            .get_torrent_layout(&hash, TorrentVersion::Hybrid, length)
            .await?;
        anyhow::ensure!(
            meta.info_hash == hash
                && Some(v2.identity_bytes()) == full_hash
                && meta.piece_length == length
                && meta.file_metas.len() == layout.files.len()
                && meta
                    .file_metas
                    .iter()
                    .zip(layout.files.iter())
                    .all(|(a, b)| a.file_index == b.file_index
                        && a.size == b.size
                        && a.is_padding() == b.is_padding)
                && meta.rooted_files().all(|(i, root, _)| records
                    .get(i as usize)
                    .and_then(|(_, _, r)| r.as_deref())
                    == Some(root.as_slice())),
            "inconsistent restored hybrid metadata"
        );
        let (progress, _) = mpsc::channel(1);
        let verified = self
            .verify_pieces_v2(
                &layout,
                &VerificationPlan::from_metainfo(v2),
                Some(hashes),
                &progress,
            )
            .await?;
        Ok((verified != 0).then_some(TorrentVersion::Hybrid))
    }

    /// Re-check inactive torrents (registered, stopped, etc.) for newly available files.
    /// Resolves files via managed_files, verifies pieces, promotes to seeding if data found.
    pub async fn check_inactive_torrents(&mut self) -> Result<()> {
        let torrents = self.db.get_inactive_torrents().await?;
        if torrents.is_empty() {
            return Ok(());
        }
        info!(
            "checking {} inactive torrents for available files",
            torrents.len()
        );

        for t in torrents {
            let info_hash: [u8; 20] = t
                .info_hash
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;

            if self.active_swarms.contains_key(&info_hash) {
                continue;
            }

            match self
                .try_resolve_and_seed(
                    info_hash,
                    &t.name,
                    t.piece_length,
                    t.tracker_url_tiers,
                    t.info_dict,
                    t.meta_version,
                )
                .await
            {
                Ok(true) => info!(
                    "promoted registered → seeding: {} ({})",
                    t.name,
                    hex::encode(info_hash)
                ),
                Ok(false) => debug!(
                    "still no files for: {} ({})",
                    t.name,
                    hex::encode(info_hash)
                ),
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

        info!(
            "verifying {} unresolved torrent file candidate(s) by piece hash",
            unresolved.len()
        );

        for u in &unresolved {
            // Pure v2 and legacy hybrid rows may contain placeholder SHA-1 hashes.
            // These files will be verified during the full piece verification pass instead.
            if u.meta_version.has_v2() || u.meta_version == TorrentVersion::Merkle {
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
                    Ok(sizes) => sizes
                        .iter()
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
            let expected = piece_hashes
                .iter()
                .find(|(idx, _)| *idx == first_full_piece as i32)
                .map(|(_, h)| *h);
            let Some(expected_hash) = expected else {
                continue;
            };

            // Read the piece data from the candidate file
            let read_offset = piece_start - u.file_offset; // offset within the file
            let read_len = u.piece_length as usize;
            let disk_path = u.disk_path.clone();

            let hash_result = tokio::task::spawn_blocking(move || {
                use std::io::{Read, Seek, SeekFrom};

                let mut f = std::fs::File::open(&disk_path)?;
                f.seek(SeekFrom::Start(read_offset as u64))?;
                let mut buf = vec![0u8; read_len];
                f.read_exact(&mut buf)?;

                Ok::<_, std::io::Error>(PieceHash::from(expected_hash).matches(&buf))
            })
            .await;
            if matches!(hash_result, Ok(Ok(true))) {
                // Verified — create membership and update disk_path
                self.db
                    .update_torrent_file_disk_path(&u.info_hash, u.file_index, &u.disk_path)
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
        tracker_url_tiers: Vec<Vec<String>>,
        info_dict: Option<Vec<u8>>,
        meta_version: TorrentVersion,
    ) -> Result<bool> {
        // Get torrent file list from DB
        let db_file_layout = self
            .db
            .get_torrent_layout(&info_hash, meta_version, piece_length)
            .await?;

        // Try to resolve unresolved files via managed_files
        let mut any_resolved = false;
        for f in db_file_layout.files.iter() {
            // Skip files that already have a valid disk path
            if !f.disk_path.as_os_str().is_empty() && tokio::fs::try_exists(&f.disk_path).await? {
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
                let path_in_torrent = self
                    .db
                    .get_torrent_file_path(&info_hash, f.file_index)
                    .await?;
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
        let layout = self
            .db
            .get_torrent_layout(&info_hash, meta_version, piece_length)
            .await?;

        // Use a dummy progress channel (no client listening) — drop receiver immediately
        // so sends fail fast instead of blocking on a full buffer.
        let (progress_tx, _) = mpsc::channel(1);

        self.db
            .update_torrent_state(&info_hash, "verifying")
            .await?;

        let pieces_have = if meta_version == TorrentVersion::Merkle {
            self.verify_merkle(&layout, info_dict.as_deref(), piece_length)
                .await?
        } else if meta_version == TorrentVersion::V2Only {
            let v2_info = self.load_v2_verify_info(&info_hash, piece_length).await?;
            self.verify_pieces_v2(&layout, &v2_info, None, &progress_tx)
                .await
                .context("v2 piece verification failed")?
        } else {
            let expected = self
                .db
                .wire_hashes(&info_hash, meta_version, info_dict.as_deref())
                .await?
                .into_hashes();
            if expected.is_empty() {
                self.db
                    .update_torrent_state(&info_hash, "registered")
                    .await?;
                return Ok(false);
            }
            self.verify_stored_pieces(&layout, piece_length, meta_version, &expected, &progress_tx)
                .await
                .context("piece verification failed")?
        };

        if pieces_have > 0 {
            self.db.update_torrent_state(&info_hash, "seeding").await?;
            let piece_layers = self
                .load_piece_layers_for_torrent(&info_hash, piece_length)
                .await;
            self.start_swarm(
                info_hash,
                name,
                piece_length,
                tracker_url_tiers,
                info_dict,
                meta_version,
                piece_layers,
            )
            .await?;
            Ok(true)
        } else {
            // Back to registered
            self.db
                .update_torrent_state(&info_hash, "registered")
                .await?;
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
        let torrent_info = self
            .db
            .get_torrent_info(info_hash)
            .await?
            .ok_or_else(|| anyhow::anyhow!("torrent not found"))?;

        // Scan the provided paths into managed_files (dummy progress channel for attach)
        let scan = DirectoryScan::new(self.file_store.clone());
        let (dummy_tx, _) = mpsc::channel::<ScanProgress>(1);
        let scan_result = scan.scan_directories(paths, false, &dummy_tx).await?;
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
        let db_file_layout = self
            .db
            .get_torrent_layout(
                info_hash,
                torrent_info.meta_version,
                torrent_info.piece_length,
            )
            .await?;
        let mut files_resolved = 0u32;

        for f in db_file_layout.files.iter() {
            let candidates = self.db.find_managed_files_by_size(f.size).await?;
            if let Some((file_id, disk_path)) = candidates.first() {
                self.db
                    .update_torrent_file_disk_path(info_hash, f.file_index, disk_path)
                    .await?;
                let path_in_torrent = self
                    .db
                    .get_torrent_file_path(info_hash, f.file_index)
                    .await?;
                self.db
                    .insert_torrent_membership(*file_id, info_hash, f.file_index, &path_in_torrent)
                    .await?;
                files_resolved += 1;
            }
        }

        // Re-verify pieces
        let layout = self
            .db
            .get_torrent_layout(
                info_hash,
                torrent_info.meta_version,
                torrent_info.piece_length,
            )
            .await?;

        let (progress_tx, _) = mpsc::channel(1);
        self.db.update_torrent_state(info_hash, "verifying").await?;

        let (pieces_have, total_pieces) = if files_resolved == 0 {
            (0u32, 0u32)
        } else if torrent_info.meta_version == TorrentVersion::Merkle {
            (
                self.verify_merkle(
                    &layout,
                    torrent_info.info_dict.as_deref(),
                    torrent_info.piece_length,
                )
                .await?,
                layout.total_pieces,
            )
        } else if torrent_info.meta_version == TorrentVersion::V2Only {
            let v2_info = self
                .load_v2_verify_info(info_hash, torrent_info.piece_length)
                .await?;
            let tp = v2_info.piece_count();
            let ph = self
                .verify_pieces_v2(&layout, &v2_info, None, &progress_tx)
                .await
                .context("v2 piece verification failed")?;
            (ph, tp)
        } else {
            let expected = self
                .db
                .wire_hashes(
                    info_hash,
                    torrent_info.meta_version,
                    torrent_info.info_dict.as_deref(),
                )
                .await?
                .into_hashes();
            let tp = expected.len() as u32;
            let ph = if !expected.is_empty() {
                self.verify_stored_pieces(
                    &layout,
                    torrent_info.piece_length,
                    torrent_info.meta_version,
                    &expected,
                    &progress_tx,
                )
                .await
                .context("piece verification failed")?
            } else {
                0
            };
            (ph, tp)
        };

        let state = if pieces_have > 0 {
            self.db.update_torrent_state(info_hash, "seeding").await?;
            let piece_layers = self
                .load_piece_layers_for_torrent(info_hash, torrent_info.piece_length)
                .await;
            self.start_swarm(
                *info_hash,
                &torrent_info.name,
                torrent_info.piece_length,
                torrent_info.tracker_url_tiers,
                torrent_info.info_dict,
                torrent_info.meta_version,
                piece_layers,
            )
            .await?;
            "seeding"
        } else {
            self.db
                .update_torrent_state(info_hash, "registered")
                .await?;
            "registered"
        };

        Ok(AttachResult {
            files_resolved,
            pieces_have,
            pieces_total: total_pieces,
            state: state.to_string(),
        })
    }

    pub async fn detach_paths(
        &mut self,
        info_hash: &[u8; 20],
        paths: &[String],
    ) -> Result<DetachResult> {
        self.detach(Some(info_hash), paths).await
    }

    pub(super) async fn detach_all(&mut self, paths: &[String]) -> Result<DetachResult> {
        self.detach(None, paths).await
    }

    async fn detach(&mut self, topic: Option<&[u8; 20]>, paths: &[String]) -> Result<DetachResult> {
        let changes = self
            .db
            .detach_and_prepare(topic, paths, |files_detached, layout, indices, state| {
                let pieces_total = layout.total_pieces;
                let available = Bitfield::from_indices(pieces_total, &indices);
                let pieces_have = available.count_ones();
                let view = Arc::new(SeedView::new(layout, available)?);
                Ok((
                    view,
                    DetachResult {
                        files_detached,
                        pieces_have,
                        pieces_total,
                        state,
                    },
                ))
            })
            .await?;
        let mut summary = DetachResult {
            files_detached: changes.unassigned,
            pieces_have: 0,
            pieces_total: 0,
            state: format!("detached from {} torrent(s)", changes.torrents.len()),
        };
        // Publish every committed change before yielding to route cleanup.
        // A stopped torrent stays stopped if it retains pieces.
        let mut closed = Vec::new();
        for (hash, (view, result)) in changes.torrents {
            if let Some(swarm) = self.active_swarms.get(&hash) {
                swarm.contents.send_replace(view);
            }
            if result.pieces_have == 0
                && let Some(swarm) = self.active_swarms.remove(&hash)
            {
                swarm.cancel.cancel();
                closed.push(swarm.incoming_tx);
            }
            if topic.is_some() {
                summary = result;
            } else {
                summary.files_detached += result.files_detached;
            }
        }
        for route in closed {
            self.routes.unregister(&route).await;
        }
        Ok(summary)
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
        let _ = progress_tx
            .send(AddTorrentProgress {
                phase: "parsing".into(),
                ..Default::default()
            })
            .await;

        // Read raw bytes first — needed for version detection and info dict extraction.
        let raw_torrent_bytes = std::fs::read(torrent_path)
            .with_context(|| format!("failed to read torrent file: {torrent_path}"))?;

        let meta = Metainfo::parse(&raw_torrent_bytes)
            .with_context(|| format!("failed to parse torrent: {torrent_path}"))?;
        let version = meta.version();
        let total_size = meta.total_size();
        let info_hash_hex = hex::encode(meta.info_hash);
        if self.active_swarms.contains_key(&meta.info_hash) {
            bail!("torrent already seeding");
        }

        let discovery = crate::bep::bep_0027::Discovery::try_from(meta.info_dict_bytes.as_slice())?;
        self.routes.bootstrap(&raw_torrent_bytes, discovery).await?;
        let total_pieces = meta.piece_count();
        let _ = progress_tx
            .send(AddTorrentProgress {
                phase: "resolving".into(),
                pieces_total: total_pieces,
                info_hash: info_hash_hex.clone(),
                name: meta.name.clone(),
                ..Default::default()
            })
            .await;

        // Insert torrent into DB
        let info_hash_v2_ref = meta.v2().map(|v2| v2.identity_bytes());
        self.db
            .upsert_torrent(
                &meta.info_hash,
                &meta.name,
                meta.piece_length,
                total_size,
                &meta.tracker_url_tiers,
                &self.peer_id,
                self.listen_port as i32,
                Some(&meta.info_dict_bytes),
                info_hash_v2_ref,
                version,
            )
            .await?;

        self.db.remember_web_seeds(&meta).await?;
        let hints = crate::bep::bep_0038::FileHints::default()
            .including(&meta.info_dict_bytes)
            .including(&raw_torrent_bytes);
        self.db.record_hints(&meta.info_hash, &hints).await?;
        let hinted = self.db.seed_candidates(&meta.info_hash).await?;

        // Resolve each torrent file to a disk path via content-addressed lookup.
        let data_dir = if data_directory.is_empty() {
            None
        } else {
            Some(PathBuf::from(data_directory))
        };

        let mut torrent_files = Vec::new();
        let mut memberships: Vec<(i32, i64, String)> = Vec::new();

        for fm in &meta.file_metas {
            if fm.is_padding() || fm.is_symlink() {
                debug!(
                    "synthetic entry {:?} (size={}) — skipping resolution",
                    fm.path, fm.size
                );
                torrent_files.push(TorrentFile {
                    file_index: fm.file_index,
                    path: fm.path.clone(),
                    size: fm.size,
                    disk_path: String::new(),
                    is_padding: fm.is_padding(),
                });
                continue;
            }

            let candidates = self.db.find_managed_files_by_size(fm.size).await?;

            let resolved_path = if let Some((file_id, disk_path)) =
                hinted.preferred(&fm.path, &candidates)
            {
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
                // Registration stores canonical locations. Detach needs that
                // same path to reroute or revoke this piece even through an alias.
                if let Ok(fallback) = tokio::fs::canonicalize(&fallback).await {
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

            torrent_files.push(TorrentFile {
                file_index: fm.file_index,
                path: fm.path.clone(),
                size: fm.size,
                disk_path: resolved_path,
                is_padding: false,
            });
        }

        let _ = progress_tx
            .send(AddTorrentProgress {
                phase: "inserting".into(),
                pieces_total: total_pieces,
                info_hash: info_hash_hex.clone(),
                name: meta.name.clone(),
                ..Default::default()
            })
            .await;

        // Insert torrent files
        self.db
            .insert_torrent_files(&meta.info_hash, &torrent_files)
            .await?;

        for (index, root, layer) in meta.rooted_files() {
            self.db
                .update_torrent_file_pieces_root(&meta.info_hash, index, &root)
                .await?;
            if let Some(bytes) = layer {
                self.db
                    .insert_piece_layers(&meta.info_hash, index, &root, bytes)
                    .await?;
            }
        }
        match &meta.verification {
            Verification::V2(_) | Verification::Merkle(_) => {
                // Insert placeholder piece records so the have-bitfield works.
                // V2 pieces don't use SHA-1, but we need piece records for have tracking.
                let placeholder_hashes: Vec<[u8; 20]> =
                    (0..total_pieces).map(|_| [0u8; 20]).collect();
                self.db
                    .insert_torrent_pieces(&meta.info_hash, &placeholder_hashes)
                    .await?;
            }
            Verification::V1(v1_pieces)
            | Verification::Hybrid {
                hashes: v1_pieces, ..
            } => {
                // The v1 swarm verifies the concatenated stream, including explicit padding.
                self.db
                    .insert_torrent_pieces(&meta.info_hash, v1_pieces)
                    .await?;
            }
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

        // Warn about files that have a disk_path set but the file is missing on disk
        for tf in &torrent_files {
            if tf.is_padding || tf.disk_path.is_empty() {
                continue;
            }
            if !std::path::Path::new(&tf.disk_path).exists() {
                warn!(
                    "disk path missing for [{}] {:?}: {:?}",
                    tf.file_index, tf.path, tf.disk_path
                );
            }
        }

        // Check if any files were resolved — skip verification if nothing to verify
        let has_any_files = torrent_files.iter().any(|f| !f.disk_path.is_empty());

        let pieces_have = if has_any_files {
            let layout = TorrentLayout::from_resolved(
                meta.info_hash,
                meta.piece_length,
                version,
                torrent_files,
            );
            match &meta.verification {
                Verification::V2(v2) => self
                    .verify_pieces_v2(
                        &layout,
                        &VerificationPlan::from_metainfo(v2),
                        None,
                        &progress_tx,
                    )
                    .await
                    .context("v2 piece verification failed")?,
                Verification::Hybrid { hashes, v2 } => self
                    .verify_pieces_v2(
                        &layout,
                        &VerificationPlan::from_metainfo(v2),
                        Some(hashes),
                        &progress_tx,
                    )
                    .await
                    .context("hybrid piece verification failed")?,
                Verification::Merkle(_) => {
                    self.verify_merkle(&layout, Some(&meta.info_dict_bytes), meta.piece_length)
                        .await?
                }
                Verification::V1(v1_pieces) => self
                    .verify_pieces(&layout, v1_pieces, &progress_tx)
                    .await
                    .context("piece verification failed")?,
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

            let piece_layers = meta.v2().map(PieceLayers::from).unwrap_or_default();
            self.start_swarm(
                meta.info_hash,
                &meta.name,
                meta.piece_length,
                meta.tracker_url_tiers,
                Some(meta.info_dict_bytes),
                version,
                piece_layers,
            )
            .await?;

            "seeding"
        } else {
            self.db
                .update_torrent_state(&meta.info_hash, "registered")
                .await?;

            "registered"
        };

        Ok(AddTorrentResult {
            info_hash: info_hash_hex,
            name: meta.name,
            pieces_total: total_pieces,
            pieces_have,
            state: state.to_string(),
        })
    }

    async fn verify_stored_pieces(
        &self,
        layout: &TorrentLayout,
        piece_length: i64,
        version: TorrentVersion,
        hashes: &[[u8; 20]],
        progress_tx: &mpsc::Sender<AddTorrentProgress>,
    ) -> Result<u32> {
        if version == TorrentVersion::Hybrid {
            let rows = self
                .db
                .get_torrent_files_with_pieces_root(&layout.info_hash)
                .await?;
            anyhow::ensure!(
                rows.len() == layout.files.len(),
                "hybrid file count mismatch"
            );
            let files: Vec<_> = rows
                .into_iter()
                .zip(layout.files.iter())
                .filter_map(|(row, file)| (!file.is_padding).then_some(row))
                .collect();
            // Pre-v2 registrations can restore only the original v1 swarm.
            if files
                .iter()
                .all(|(_, bytes, root)| *bytes == 0 || root.is_some())
            {
                let layers = PieceLayers::from_rows(
                    piece_length as u64,
                    self.db.get_all_piece_layers(&layout.info_hash).await?,
                );
                let plan = VerificationPlan::from_rows(piece_length as u64, files, layers);
                return self
                    .verify_pieces_v2(layout, &plan, Some(hashes), progress_tx)
                    .await;
            }
        }
        self.verify_pieces(layout, hashes, progress_tx).await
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
            let data = match layout.read_piece(piece_idx).await {
                Ok(data) => data,
                Err(e) => {
                    debug!(
                        "piece {piece_idx} unreadable (missing file?): {e} for {}",
                        hex::encode(layout.info_hash)
                    );
                    // Skip — mark as not-have (default)
                    if (piece_idx + 1) % 500 == 0 || piece_idx + 1 == total {
                        let _ = progress_tx
                            .send(AddTorrentProgress {
                                phase: "verifying".into(),
                                pieces_done: piece_idx + 1,
                                pieces_have: have,
                                pieces_total: total,
                                info_hash: hex::encode(layout.info_hash),
                                name: String::new(),
                                ..Default::default()
                            })
                            .await;
                    }
                    continue;
                }
            };

            if PieceHash::from(expected_hashes[piece_idx as usize]).matches(&data) {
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
                let _ = progress_tx
                    .send(AddTorrentProgress {
                        phase: "verifying".into(),
                        pieces_done: piece_idx + 1,
                        pieces_have: have,
                        pieces_total: total,
                        info_hash: hex::encode(layout.info_hash),
                        name: String::new(),
                        ..Default::default()
                    })
                    .await;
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
        plan: &VerificationPlan<'_>,
        hybrid: Option<&[[u8; 20]]>,
        progress_tx: &mpsc::Sender<AddTorrentProgress>,
    ) -> Result<u32> {
        let mut have = 0u32;
        let mut verified_indices = Vec::new();
        let total_pieces = plan.piece_count();
        anyhow::ensure!(
            total_pieces == layout.total_pieces
                && hybrid.is_none_or(|hashes| hashes.len() == total_pieces as usize),
            "v2 piece layout mismatch"
        );
        for (file_index, global_piece_offset, verification) in plan.files() {
            if !verification.has_piece_hashes() {
                debug!("no piece hashes for file {file_index} — skipping verification");
                continue;
            }
            for file_local_idx in 0..verification.num_pieces() {
                let global_idx = global_piece_offset + file_local_idx;
                let data = match layout.read_piece(global_idx).await {
                    Ok(data) => data,
                    Err(e) => {
                        debug!(
                            "piece {global_idx} (file {:?}, local {file_local_idx}) unreadable: {e}",
                            file_index
                        );
                        if (global_idx + 1) % 500 == 0 || global_idx + 1 == total_pieces {
                            let _ = progress_tx
                                .send(AddTorrentProgress {
                                    phase: "verifying".into(),
                                    pieces_done: global_idx + 1,
                                    pieces_have: have,
                                    pieces_total: total_pieces,
                                    info_hash: hex::encode(layout.info_hash),
                                    name: String::new(),
                                    ..Default::default()
                                })
                                .await;
                        }
                        continue;
                    }
                };

                let valid = match hybrid {
                    Some(hashes) => verification.verify_hybrid_piece(
                        file_local_idx,
                        &data,
                        hashes[global_idx as usize],
                    ),
                    None => verification.verify_piece(file_local_idx, &data),
                };
                if valid {
                    have += 1;
                    verified_indices.push(global_idx as i32);
                } else {
                    warn!(
                        "piece {global_idx} (file {file_index}, local {file_local_idx}) merkle verification failed"
                    );
                }

                if (global_idx + 1) % 500 == 0 || global_idx + 1 == total_pieces {
                    let _ = progress_tx
                        .send(AddTorrentProgress {
                            phase: "verifying".into(),
                            pieces_done: global_idx + 1,
                            pieces_have: have,
                            pieces_total: total_pieces,
                            info_hash: hex::encode(layout.info_hash),
                            name: String::new(),
                            ..Default::default()
                        })
                        .await;
                }
            }
        }

        // A v1-only verification from an older registration is insufficient
        // evidence for a new v2 advertisement.
        self.db.reset_pieces_have(&layout.info_hash).await?;
        self.db
            .mark_pieces_have(&layout.info_hash, &verified_indices)
            .await?;

        info!(
            "verified {have}/{total_pieces} v2 pieces for {}",
            hex::encode(layout.info_hash)
        );
        Ok(have)
    }

    async fn load_v2_verify_info(
        &self,
        info_hash: &[u8],
        piece_length: i64,
    ) -> Result<VerificationPlan<'static>> {
        let files = self
            .db
            .get_torrent_files_with_pieces_root(info_hash)
            .await?;
        let layers = PieceLayers::from_rows(
            piece_length as u64,
            self.db.get_all_piece_layers(info_hash).await?,
        );
        Ok(VerificationPlan::from_rows(
            piece_length as u64,
            files,
            layers,
        ))
    }

    async fn load_piece_layers_for_torrent(
        &self,
        info_hash: &[u8],
        piece_length: i64,
    ) -> PieceLayers {
        PieceLayers::from_rows(
            piece_length as u64,
            self.db
                .get_all_piece_layers(info_hash)
                .await
                .unwrap_or_default(),
        )
    }

    async fn start_swarm(
        &mut self,
        info_hash: [u8; 20],
        name: &str,
        piece_length: i64,
        tracker_url_tiers: Vec<Vec<String>>,
        info_dict: Option<Vec<u8>>,
        meta_version: TorrentVersion,
        piece_layers: PieceLayers,
    ) -> Result<()> {
        info!("seeding enabled: {} ({})", name, hex::encode(info_hash));
        // Build layout from DB
        let layout = self
            .db
            .get_torrent_layout(&info_hash, meta_version, piece_length)
            .await?;

        // Build have-bitfield from DB
        let have_indices = self.db.get_have_piece_indices(&info_hash).await?;
        let total_pieces = layout.total_pieces;
        let have_bitfield = Bitfield::from_indices(total_pieces, &have_indices);

        let cancel = CancellationToken::new();
        let (incoming_tx, incoming_rx) = mpsc::channel(64);

        let roots = if meta_version.has_v2() {
            self.db
                .get_torrent_files_with_pieces_root(&info_hash)
                .await?
        } else {
            Vec::new()
        };
        let hashes = crate::bep::bep_0052::hashes::HashSource::new(
            piece_length as u64,
            piece_layers,
            &layout,
            roots,
        );
        let version = hashes.seeding_version(meta_version);
        let checks = crate::storage::verification::PieceChecks::for_seed(
            &self.db,
            info_hash,
            version,
            info_dict.as_deref(),
        )
        .await?;
        let network = self.routes.network(SwarmIdentity::from_info(
            info_hash,
            version,
            info_dict.as_deref(),
        )?);
        let network = if meta_version == TorrentVersion::Merkle {
            let tree = self
                .db
                .merkle_tree(&layout, info_dict.as_deref(), piece_length)
                .await?;
            anyhow::ensure!(
                have_indices.iter().all(|&i| tree.knows(i as u32)),
                "Merkle availability without proofs"
            );
            network.with_merkle(Some(tree))
        } else {
            network
        };
        let info_metadata = info_dict.map(Arc::new);

        let (contents, updates) =
            tokio::sync::watch::channel(Arc::new(SeedView::new(layout, have_bitfield)?));
        let http = if self.http_seed {
            crate::bep::bep_0017::Publication::for_swarm(
                &network,
                info_metadata.as_ref(),
                checks.clone(),
                self.super_seed,
                &contents,
                &cancel,
            )
        } else {
            None
        };
        let network = network.for_seed(checks)?;
        let swarm = SeedingSwarm::new(
            info_hash,
            self.peer_id,
            updates,
            self.tracker_client.clone(),
            AnnounceList::from_tiers(tracker_url_tiers),
            self.db.clone(),
            self.listen_port,
            cancel.clone(),
            incoming_rx,
            info_metadata,
            hashes,
            network.clone(),
        )
        .superseeding(self.super_seed);

        self.routes
            .register_route(&network, &incoming_tx, true, http)
            .await;

        self.active_swarms.insert(
            info_hash,
            ActiveSwarm {
                contents,
                cancel: cancel.clone(),
                incoming_tx,
            },
        );

        // Spawn the swarm
        tokio::spawn(async move {
            swarm.run().await;
        });

        Ok(())
    }

    /// Start (or resume) seeding a torrent that is stopped or registered.
    /// Stop seeding a torrent.
    pub async fn stop_torrent(&mut self, info_hash: &[u8; 20]) -> Result<()> {
        if let Some(swarm) = self.active_swarms.remove(info_hash) {
            swarm.cancel.cancel();
            // Remove route
            self.routes.unregister(&swarm.incoming_tx).await;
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
        // Require a seeding source torrent.
        let torrent_info = self
            .db
            .get_torrent_info(source_info_hash)
            .await?
            .ok_or_else(|| anyhow::anyhow!("source torrent not found"))?;

        if torrent_info.state != "seeding" {
            bail!(
                "source torrent is not seeding (state: {})",
                torrent_info.state
            );
        }

        // Find the target file in the seeding layout.
        let source_layout = self
            .db
            .get_torrent_layout(
                source_info_hash,
                torrent_info.meta_version,
                torrent_info.piece_length,
            )
            .await?;
        let source_file = source_layout
            .files
            .iter()
            .find(|f| f.file_index == source_file_index)
            .ok_or_else(|| {
                anyhow::anyhow!("file_index {} not found in torrent", source_file_index)
            })?;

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

        let target_layout = source_layout.with_disk_path(source_file_index, target.clone())?;
        let file_abs_start = source_file.offset_in_torrent;
        let file_abs_end = file_abs_start + expected_size;
        let piece_length = torrent_info.piece_length;
        let first_piece = (file_abs_start / piece_length) as u32;
        let last_piece = (((file_abs_end - 1).max(0)) / piece_length) as u32;

        let evidence = self.fill_evidence(&source_layout, &torrent_info).await?;

        // Check how much existing target data matches the source.
        let mut pieces_nonzero = 0u32;
        let mut pieces_verified = 0u32;
        let mut failed_pieces: Vec<u32> = Vec::new();

        for piece_idx in first_piece..=last_piece {
            let data = match target_layout.read_piece(piece_idx).await {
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
            if evidence.matches(piece_idx, &data) {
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
                    pieces_nonzero,
                    pieces_verified,
                    threshold
                );
            }
        }

        // Copy only the pieces that failed verification.
        let mut pieces_filled = 0u32;
        let mut pieces_failed = 0u32;

        for &piece_idx in &failed_pieces {
            // Read full piece from source layout
            let source_data = match source_layout.read_piece(piece_idx).await {
                Ok(data) => data,
                Err(e) => {
                    warn!("fill: cannot read source piece {}: {e}", piece_idx);
                    pieces_failed += 1;
                    continue;
                }
            };

            // Verify source piece hash
            if !evidence.matches(piece_idx, &source_data) {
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
            })
            .await
            .context("spawn_blocking join error")?;

            match write_result {
                Ok(()) => pieces_filled += 1,
                Err(e) => {
                    warn!("fill: write piece {} failed: {e}", piece_idx);
                    pieces_failed += 1;
                }
            }
        }

        // Check the resulting bytes against the original piece hashes.
        let mut all_verified = true;
        for piece_idx in first_piece..=last_piece {
            let data = match target_layout.read_piece(piece_idx).await {
                Ok(data) => data,
                Err(e) => {
                    warn!("fill: re-verify piece {} unreadable: {e}", piece_idx);
                    all_verified = false;
                    continue;
                }
            };

            if !evidence.matches(piece_idx, &data) {
                warn!("fill: re-verify piece {} hash mismatch", piece_idx);
                all_verified = false;
            }
        }

        // Register the target once every piece verifies.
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
    mod upload;
    use super::*;
    use sha1::{Digest, Sha1};
    use std::io::Write;
    use tempfile::TempDir;

    /// Build a SeedingCoordinator backed by an in-memory DB (no real networking).
    async fn test_coordinator() -> SeedingCoordinator {
        let db = OwnDb::connect_in_memory().await.unwrap();
        let routes = SwarmRoutes::default();
        SeedingCoordinator::new(db, routes, [0u8; 20], 0, Arc::new(TrackerClient::new()))
    }

    /// Helper: compute SHA-1 of a chunk.
    fn sha1_hash(data: &[u8]) -> [u8; 20] {
        let mut h = Sha1::new();
        h.update(data);
        h.finalize().into()
    }

    #[tokio::test]
    async fn detach_reroutes_or_revokes_on_the_same_live_connection() -> Result<()> {
        use crate::bep::{
            bep_0003::{
                handshake::Handshake,
                messages::{PeerCodec, PeerMessage},
            },
            bep_0004::Capabilities,
            bep_0010::PeerExtensionMap,
            bep_0054::DontHave,
        };
        use futures::{SinkExt, StreamExt};
        use serde_bencode::value::Value::{Bytes, Dict, Int};
        use tokio::net::{TcpListener, TcpStream};
        use tokio_util::codec::Framed;

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let tmp = TempDir::new()?;
            let a = b"withdrawn";
            let b = b"still available";
            let info = Dict(
                [
                    (b"name".to_vec(), Bytes(b"asset".to_vec())),
                    (b"meta version".to_vec(), Int(2)),
                    (b"piece length".to_vec(), Int(16384)),
                    (
                        b"file tree".to_vec(),
                        Dict([(vec![b'a'], v2_leaf(a)), (vec![b'b'], v2_leaf(b))].into()),
                    ),
                ]
                .into(),
            );
            let bytes = serde_bencode::to_bytes(&Dict(
                [
                    (b"info".to_vec(), info),
                    (b"piece layers".to_vec(), Dict(HashMap::new())),
                ]
                .into(),
            ))?;
            let hash = Metainfo::parse(&bytes)?.info_hash;
            let directory = tmp.path().canonicalize()?;
            let path = |name: &str| directory.join(name).to_string_lossy().into_owned();
            std::fs::write(path("bundle.torrent"), bytes)?;
            std::fs::write(path("a"), a)?;
            std::fs::write(path("b"), b)?;
            let mut coord = test_coordinator().await;
            let (tx, _progress) = mpsc::channel(32);
            let alias = directory.join("nested");
            std::fs::create_dir(&alias)?;
            let source = alias.join("..");
            let added = coord
                .add_torrent(&path("bundle.torrent"), source.to_str().unwrap(), tx)
                .await?;
            assert_eq!(added.pieces_have, 2);
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let remote = TcpStream::connect(listener.local_addr()?).await?;
            let (socket, addr) = listener.accept().await?;
            let incoming = IncomingPeer::new(
                crate::swarm::transport::PeerStream::Left(socket),
                addr,
                [7; 20],
                crate::bep::bep_0004::PeerProtocol::negotiated(Capabilities::BASE, false),
                Handshake::new(hash, [8; 20]),
            );
            coord.active_swarms[&hash]
                .incoming_tx
                .send(incoming)
                .await?;
            let mut peer = Framed::new(remote, PeerCodec::default());
            assert_eq!(peer.next().await.unwrap()?, PeerMessage::HaveAll);
            let PeerMessage::Extended { ext_id: 0, payload } = peer.next().await.unwrap()? else {
                anyhow::bail!("missing extension handshake")
            };
            let offered = PeerExtensionMap::default().negotiated(&payload)?;
            assert!(offered.supports::<DontHave>());
            peer.send(PeerMessage::HaveNone).await?;
            peer.send(PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:md11:lt_donthavei73eee".to_vec(),
            })
            .await?;
            for _ in 0..2 {
                assert!(matches!(
                    peer.next().await.unwrap()?,
                    PeerMessage::AllowedFast { .. }
                ));
            }
            let request = |index, length| PeerMessage::Request {
                index,
                begin: 0,
                length,
            };
            // Receipt of this piece proves the remote handshake was processed.
            peer.send(request(0, a.len() as u32)).await?;
            assert_eq!(
                peer.next().await.unwrap()?,
                PeerMessage::Piece {
                    index: 0,
                    begin: 0,
                    data: a.to_vec()
                }
            );
            std::fs::write(path("alternate"), b)?;
            coord
                .file_store
                .register_file(&tmp.path().join("alternate"))
                .await?;
            let rerouted = coord.detach_paths(&hash, &[path("b")]).await?;
            assert_eq!(rerouted.pieces_have, 2);
            std::fs::write(path("b"), vec![0; b.len()])?;
            peer.send(request(1, b.len() as u32)).await?;
            assert_eq!(
                peer.next().await.unwrap()?,
                PeerMessage::Piece {
                    index: 1,
                    begin: 0,
                    data: b.to_vec()
                }
            );

            let partial = coord.detach_paths(&hash, &[path("a")]).await?;
            assert_eq!(
                (partial.pieces_have, partial.state.as_str()),
                (1, "seeding")
            );
            let withdrawn = |index: u32| PeerMessage::Extended {
                ext_id: 73,
                payload: index.to_be_bytes().to_vec(),
            };
            assert_eq!(peer.next().await.unwrap()?, withdrawn(0));
            let PeerMessage::Extended { ext_id: 0, payload } = peer.next().await.unwrap()? else {
                anyhow::bail!("missing partial-seed transition")
            };
            assert!(offered.negotiated(&payload)?.upload_only());
            peer.send(request(0, a.len() as u32)).await?;
            assert_eq!(
                peer.next().await.unwrap()?,
                PeerMessage::RejectRequest {
                    index: 0,
                    begin: 0,
                    length: a.len() as u32
                }
            );
            peer.send(request(1, b.len() as u32)).await?;
            assert_eq!(
                peer.next().await.unwrap()?,
                PeerMessage::Piece {
                    index: 1,
                    begin: 0,
                    data: b.to_vec()
                }
            );
            let lost = coord.detach_paths(&hash, &[path("alternate")]).await?;
            assert_eq!((lost.pieces_have, lost.state.as_str()), (0, "registered"));
            assert_eq!(peer.next().await.unwrap()?, withdrawn(1));
            assert!(peer.next().await.is_none());
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0054_detach() -> Result<()> {
        use crate::swarm::{command_loop::SeedingLoop, commands::Command};
        use serde_bencode::value::Value::{Bytes, Dict, Int};
        use serde_json::json;

        for (global, spare, rescan, fail) in [
            (true, true, true, false),
            (true, false, true, false),
            (false, false, false, true),
            (true, false, false, true),
            (false, true, false, false),
            (true, true, false, false),
            (true, false, false, false),
            (false, false, false, false),
        ] {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let path = |name: &str| root.join(name).to_string_lossy().into_owned();
            let original = b"shared file";
            let other = b"keep seeding";
            std::fs::write(path("a"), original)?;
            std::fs::write(path("b"), other)?;
            let mut coord = test_coordinator().await;
            let db = coord.db().clone();
            let mut topics = Vec::new();
            let mut views = Vec::new();
            for name in ["left", "right"] {
                let info = Dict(
                    [
                        (b"name".to_vec(), Bytes(name.as_bytes().to_vec())),
                        (b"meta version".to_vec(), Int(2)),
                        (b"piece length".to_vec(), Int(16384)),
                        (
                            b"file tree".to_vec(),
                            Dict(
                                [
                                    (vec![b'a'], v2_leaf(original)),
                                    (vec![b'b'], v2_leaf(other)),
                                ]
                                .into(),
                            ),
                        ),
                    ]
                    .into(),
                );
                let torrent = serde_bencode::to_bytes(&Dict(
                    [
                        (b"info".to_vec(), info),
                        (b"piece layers".to_vec(), Dict(HashMap::new())),
                    ]
                    .into(),
                ))?;
                let hash = Metainfo::parse(&torrent)?.info_hash;
                std::fs::write(path("seed.torrent"), torrent)?;
                let (progress, _updates) = mpsc::channel(16);
                coord
                    .add_torrent(&path("seed.torrent"), root.to_str().unwrap(), progress)
                    .await?;
                views.push(coord.active_swarms[&hash].contents.subscribe());
                topics.push(hash);
            }
            if !spare && !rescan {
                std::fs::write(path("modified"), original)?;
                coord
                    .file_store
                    .register_file(&root.join("modified"))
                    .await?;
                std::fs::write(path("modified"), vec![b'!'; original.len()])?;
            }
            if spare {
                for name in ["preferred", "surviving"] {
                    std::fs::write(path(name), original)?;
                    coord.file_store.register_file(&root.join(name)).await?;
                }
                // Remove the preferred copy without refreshing the catalog.
                let stale = db
                    .find_managed_files_by_size(original.len() as i64)
                    .await?
                    .into_iter()
                    .find(|(_, p)| *p != path("a"))
                    .unwrap()
                    .1;
                std::fs::remove_file(stale)?;
            }
            let (_tx, rx) = mpsc::channel(1);
            let (events, mut subscriber) = tokio::sync::broadcast::channel(1);
            let store = coord.file_store.clone();
            let survey = async |notified: bool, aborted: bool| {
                let mut persisted = 0;
                for hash in &topics {
                    persisted += usize::from(db.get_have_piece_indices(hash).await?.contains(&0));
                }
                let mut readable = 0;
                for view in &views {
                    let view = view.borrow().clone();
                    readable += usize::from(view.reads(0, original).await);
                }
                let live = |index| views.iter().filter(|rx| rx.borrow().serves(index)).count();
                Ok::<_, anyhow::Error>(
                    json!({"live":readable,"persisted":persisted,"notified":notified,"aborted":aborted,"unaffected":live(1),"registered":!db.find_file_paths_matching(&[path("a")]).await?.is_empty()}),
                )
            };
            let before = survey(false, false).await?;
            if rescan {
                std::fs::rename(path("a"), path("previous"))?;
                for name in ["a", "wrong-copy"] {
                    std::fs::write(path(name), vec![b'!'; original.len()])?;
                    store.register_file(&root.join(name)).await?;
                }
            }
            if rescan {
                coord.reconcile_memberships().await?;
            }
            let mut actor = SeedingLoop::new(coord, rx, events);
            if fail {
                db.abort_piece_invalidation().await?;
            }
            let (reply, result) = tokio::sync::oneshot::channel();
            actor
                .handle_command(Command::DetachPaths {
                    info_hash: (!global).then_some(topics[0]),
                    paths: vec![path("a")],
                    reply,
                })
                .await;
            let aborted = result.await?.is_err();
            let notified = subscriber.try_recv().is_ok();
            crate::bep::conformance::trace_model(
                "bep_0054_detach",
                54,
                [
                    json!({"state":before}),
                    json!({"action":"detach","args":[global,spare,rescan,fail],"state":survey(notified,aborted).await?}),
                ],
            );
        }
        Ok(())
    }

    fn v2_leaf(data: &[u8]) -> serde_bencode::value::Value {
        use crate::bep::bep_0052::merkle::merkle_root;
        use serde_bencode::value::Value::{Bytes, Dict, Int};
        let file = Dict(
            [
                (b"length".to_vec(), Int(data.len() as i64)),
                (b"pieces root".to_vec(), Bytes(merkle_root(data).to_vec())),
            ]
            .into(),
        );
        Dict([(vec![], file)].into())
    }

    #[tokio::test]
    async fn v2_registration_and_restore_verify_each_short_file_without_gap_bytes() -> Result<()> {
        use serde_bencode::value::Value::{Bytes, Dict, Int};
        let tmp = TempDir::new()?;
        let a = b"first";
        let b = vec![42; 8193];
        let info = Dict(
            [
                (b"name".to_vec(), Bytes(b"bundle".to_vec())),
                (b"meta version".to_vec(), Int(2)),
                (b"piece length".to_vec(), Int(16384)),
                (
                    b"file tree".to_vec(),
                    Dict([(vec![b'a'], v2_leaf(a)), (vec![b'b'], v2_leaf(&b))].into()),
                ),
            ]
            .into(),
        );
        let bytes = serde_bencode::to_bytes(&Dict(
            [
                (b"info".to_vec(), info),
                (b"piece layers".to_vec(), Dict(HashMap::new())),
            ]
            .into(),
        ))?;
        let hash = Metainfo::parse(&bytes)?.info_hash;
        let path = tmp.path().join("v2.torrent");
        std::fs::write(&path, bytes)?;
        std::fs::write(tmp.path().join("a"), a)?;
        std::fs::write(tmp.path().join("b"), &b)?;

        let mut coord = test_coordinator().await;
        let (tx, _rx) = mpsc::channel(32);
        let added = coord
            .add_torrent(path.to_str().unwrap(), tmp.path().to_str().unwrap(), tx)
            .await?;
        assert_eq!((added.pieces_have, added.pieces_total), (2, 2));
        coord.stop_torrent(&hash).await?;
        let restored = coord
            .db
            .get_torrent_layout(&hash, TorrentVersion::V2Only, 16384)
            .await?;
        assert_eq!(restored.read_piece(0).await?, a);
        assert_eq!(restored.read_piece(1).await?, b);
        assert!(restored.read_block(0, 4, 2).await.is_err());
        assert!(restored.read_block(1, 8192, 2).await.is_err());
        assert_eq!(
            restored.bytes_left(&Bitfield::from_indices(2, &[0]))?,
            b.len() as u64
        );
        assert_eq!(
            restored.bytes_left(&Bitfield::from_indices(2, &[1]))?,
            a.len() as u64
        );
        coord.db.reset_pieces_have(&hash).await?;
        coord.check_inactive_torrents().await?;
        assert_eq!(coord.db.get_have_piece_indices(&hash).await?, [0, 1]);
        coord.stop_torrent(&hash).await?;
        Ok(())
    }

    #[tokio::test]
    async fn legacy_v1_have_bits_cannot_authorize_inconsistent_hybrid_content() -> Result<()> {
        use serde_bencode::value::Value::{Bytes, Dict, Int};
        use sha2::{Digest, Sha256};
        let tmp = TempDir::new()?;
        let data = b"hybrid bytes";
        let path = tmp.path().join("sample");
        std::fs::write(&path, data)?;
        for expected in [data.as_slice(), b"different v2"] {
            let mut coord = test_coordinator().await;
            let size = data.len() as i64;
            let info = serde_bencode::to_bytes(&Dict(
                [
                    (b"name".to_vec(), Bytes(b"sample".to_vec())),
                    (b"meta version".to_vec(), Int(2)),
                    (b"length".to_vec(), Int(size)),
                    (b"piece length".to_vec(), Int(16384)),
                    (b"pieces".to_vec(), Bytes(sha1_hash(data).to_vec())),
                    (
                        b"file tree".to_vec(),
                        Dict([(b"sample".to_vec(), v2_leaf(expected))].into()),
                    ),
                ]
                .into(),
            ))?;
            let hash = sha1_hash(&info);
            let db = coord.db.clone();
            db.upsert_torrent(
                &hash,
                "sample",
                16384,
                size,
                &[],
                &[0; 20],
                0,
                Some(&info),
                Some(&Sha256::digest(&info)),
                TorrentVersion::Hybrid,
            )
            .await?;
            db.insert_torrent_files(
                &hash,
                &[TorrentFile {
                    file_index: 0,
                    path: "sample".into(),
                    size,
                    disk_path: path.to_string_lossy().into_owned(),
                    is_padding: false,
                }],
            )
            .await?;
            db.update_torrent_file_pieces_root(&hash, 0, &Sha256::digest(expected))
                .await?;
            db.insert_torrent_pieces(&hash, &[sha1_hash(data)]).await?;
            db.mark_pieces_have(&hash, &[0]).await?;
            db.update_torrent_state(&hash, "seeding").await?;
            coord.resume_seeding().await?;
            assert_eq!(coord.active_swarms.contains_key(&hash), expected == data);
            assert_eq!(
                db.get_have_piece_indices(&hash).await? == [0],
                expected == data
            );
            if expected == data {
                coord.stop_torrent(&hash).await?;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn legacy_hybrid_rechecks_against_info_despite_placeholder_hashes() -> Result<()> {
        use serde_bencode::value::Value::{Bytes, Dict, Int};
        let tmp = TempDir::new()?;
        let data = b"legacy hybrid";
        let path = tmp.path().join("sample");
        std::fs::write(&path, data)?;
        let size = data.len() as i64;
        let expected = sha1_hash(data);
        let info = serde_bencode::to_bytes(&Dict(
            [
                (b"name".to_vec(), Bytes(b"sample".to_vec())),
                (b"meta version".to_vec(), Int(2)),
                (b"length".to_vec(), Int(size)),
                (b"piece length".to_vec(), Int(16384)),
                (b"pieces".to_vec(), Bytes(expected.to_vec())),
                (
                    b"file tree".to_vec(),
                    Dict([(b"sample".to_vec(), v2_leaf(data))].into()),
                ),
            ]
            .into(),
        ))?;
        let hash = sha1_hash(&info);
        let mut coord = test_coordinator().await;
        let db = &coord.db;
        db.upsert_torrent(
            &hash,
            "sample",
            16384,
            size,
            &[],
            &[0; 20],
            0,
            Some(&info),
            None,
            TorrentVersion::Hybrid,
        )
        .await?;
        db.insert_torrent_files(
            &hash,
            &[TorrentFile {
                file_index: 0,
                path: "sample".to_string(),
                size,
                disk_path: path.to_string_lossy().into_owned(),
                is_padding: false,
            }],
        )
        .await?;
        db.insert_torrent_pieces(&hash, &[[0; 20]]).await?;
        assert_eq!(db.get_piece_hashes(&hash).await?, [(0, [0; 20])]);
        assert_eq!(
            db.wire_hashes(&hash, TorrentVersion::Hybrid, Some(&info))
                .await?
                .into_hashes(),
            [expected]
        );
        coord.check_inactive_torrents().await?;
        assert_eq!(coord.db.get_have_piece_indices(&hash).await?, [0]);
        coord.stop_torrent(&hash).await?;
        Ok(())
    }

    #[tokio::test]
    async fn hybrid_registration_preserves_v1_padding_and_v2_hash_exchange() -> Result<()> {
        use crate::bep::bep_0052::{
            hashes::{HashRequest, HashResponse},
            merkle::merkle_root,
        };
        use serde_bencode::value::Value::{Bytes, Dict, Int, List};
        let tmp = TempDir::new()?;
        let a = b"first";
        let b = vec![42; 16384 + 7];
        let root = merkle_root(&b);
        let layer = [merkle_root(&b[..16384]), merkle_root(&b[16384..])].concat();
        let file = |path: &str, size: usize, pad: bool| {
            let mut fields = HashMap::from([
                (
                    b"path".to_vec(),
                    List(vec![Bytes(path.as_bytes().to_vec())]),
                ),
                (b"length".to_vec(), Int(size as i64)),
            ]);
            if pad {
                fields.insert(b"attr".to_vec(), Bytes(vec![b'p']));
            }
            Dict(fields)
        };
        let mut first = a.to_vec();
        first.resize(16384, 0);
        let hashes = [
            sha1_hash(&first),
            sha1_hash(&b[..16384]),
            sha1_hash(&b[16384..]),
        ];
        let info = Dict(
            [
                (b"name".to_vec(), Bytes(b"bundle".to_vec())),
                (b"meta version".to_vec(), Int(2)),
                (b"piece length".to_vec(), Int(16384)),
                (
                    b"files".to_vec(),
                    List(vec![
                        file("a", a.len(), false),
                        file("pad", 16384 - a.len(), true),
                        file("b", b.len(), false),
                    ]),
                ),
                (b"pieces".to_vec(), Bytes(hashes.concat())),
                (
                    b"file tree".to_vec(),
                    Dict([(vec![b'a'], v2_leaf(a)), (vec![b'b'], v2_leaf(&b))].into()),
                ),
            ]
            .into(),
        );
        let hash = sha1_hash(&serde_bencode::to_bytes(&info)?);
        let bytes = serde_bencode::to_bytes(&Dict(
            [
                (b"info".to_vec(), info),
                (
                    b"piece layers".to_vec(),
                    Dict([(root.to_vec(), Bytes(layer.clone()))].into()),
                ),
            ]
            .into(),
        ))?;
        let path = tmp.path().join("hybrid.torrent");
        std::fs::write(&path, bytes)?;
        std::fs::write(tmp.path().join("a"), a)?;
        std::fs::write(tmp.path().join("b"), &b)?;
        let mut coord = test_coordinator().await;
        let (tx, _rx) = mpsc::channel(32);
        let added = coord
            .add_torrent(path.to_str().unwrap(), tmp.path().to_str().unwrap(), tx)
            .await?;
        assert_eq!(added.info_hash, hex::encode(hash));
        assert_eq!((added.pieces_have, added.pieces_total), (3, 3));
        let layout = coord
            .db
            .get_torrent_layout(&hash, TorrentVersion::Hybrid, 16384)
            .await?;
        assert_eq!(
            layout
                .files
                .iter()
                .map(|f| f.offset_in_torrent)
                .collect::<Vec<_>>(),
            [0, 5, 16384]
        );
        assert_eq!(
            coord.db.get_piece_hashes(&hash).await?,
            (0..).zip(hashes).collect::<Vec<_>>()
        );
        let roots = coord.db.get_torrent_files_with_pieces_root(&hash).await?;
        assert_eq!(roots[1].2, None);
        assert_eq!(roots[2].2.as_deref(), Some(root.as_slice()));
        let request = HashRequest::new(root, 0, 0, 2, 0);
        assert_eq!(
            coord
                .load_piece_layers_for_torrent(&hash, 16384)
                .await
                .answer(request),
            HashResponse::Hashes {
                request,
                hashes: layer
            }
        );
        coord.stop_torrent(&hash).await?;
        Ok(())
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
        )
        .await
        .unwrap();

        db.insert_torrent_files(
            &info_hash,
            &[TorrentFile {
                file_index: 0,
                path: "source.bin".to_string(),
                size: file_size,
                disk_path: source_path.to_string_lossy().into_owned(),
                is_padding: false,
            }],
        )
        .await
        .unwrap();

        db.insert_torrent_pieces(&info_hash, &piece_hashes)
            .await
            .unwrap();
        let all_indices: Vec<i32> = (0..num_pieces as i32).collect();
        db.mark_pieces_have(&info_hash, &all_indices).await.unwrap();
        db.update_torrent_state(&info_hash, "seeding")
            .await
            .unwrap();

        // Register source file so it gets a managed_file entry
        let sha256 = {
            use sha2::{Digest as _, Sha256};
            let mut h = Sha256::new();
            h.update(&source_data);
            let r: [u8; 32] = h.finalize().into();
            r
        };
        let file_id = db.upsert_managed_file(&sha256, file_size).await.unwrap();
        db.upsert_file_location(file_id, &source_path.to_string_lossy(), 1, 1)
            .await
            .unwrap();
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
            .fill_file(&target_path.to_string_lossy(), &info_hash, 0)
            .await
            .unwrap();

        assert_eq!(result.pieces_checked, 4);
        assert_eq!(
            result.pieces_already_ok, 2,
            "pieces 0 and 1 should already match"
        );
        assert_eq!(result.pieces_filled, 2, "pieces 2 and 3 should be filled");
        assert_eq!(result.pieces_failed, 0);
        assert!(
            result.file_registered,
            "completed file should be registered"
        );
        assert!(result.file_id > 0);

        // Verify the target file now matches the source
        let final_data = std::fs::read(&target_path).unwrap();
        assert_eq!(
            final_data, source_data,
            "target should match source after fill"
        );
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
        let source_data: Vec<u8> = (0..file_size as usize)
            .map(|i| ((i % 251) + 1) as u8)
            .collect();
        std::fs::write(&source_path, &source_data).unwrap();

        let piece_hashes: Vec<[u8; 20]> = (0..num_pieces)
            .map(|i| {
                let start = i * piece_length as usize;
                let end = ((i + 1) * piece_length as usize).min(file_size as usize);
                sha1_hash(&source_data[start..end])
            })
            .collect();

        let info_hash: [u8; 20] = [0xEE; 20];
        db.upsert_torrent(
            &info_hash,
            "test-reject",
            piece_length,
            file_size,
            &[],
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();
        db.insert_torrent_files(
            &info_hash,
            &[TorrentFile {
                file_index: 0,
                path: "source.bin".to_string(),
                size: file_size,
                disk_path: source_path.to_string_lossy().into_owned(),
                is_padding: false,
            }],
        )
        .await
        .unwrap();
        db.insert_torrent_pieces(&info_hash, &piece_hashes)
            .await
            .unwrap();
        let all_indices: Vec<i32> = (0..num_pieces as i32).collect();
        db.mark_pieces_have(&info_hash, &all_indices).await.unwrap();
        db.update_torrent_state(&info_hash, "seeding")
            .await
            .unwrap();

        // Create target with completely different (non-zero) content — no pieces match
        let target_path = tmp.path().join("unrelated.bin");
        let unrelated_data: Vec<u8> = (0..file_size as usize)
            .map(|i| ((i % 97) + 100) as u8)
            .collect();
        std::fs::write(&target_path, &unrelated_data).unwrap();

        let result = coord
            .fill_file(&target_path.to_string_lossy(), &info_hash, 0)
            .await;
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
