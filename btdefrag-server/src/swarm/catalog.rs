// Seeding coordinator: owns global seeding state, spawns swarms.

use anyhow::{Context, Result, bail};
use log::{debug, info, warn};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;

use btdefrag_proto::btdefrag::AddTorrentProgress;

use crate::bep::{
    bep_0003::{bitfield::Bitfield, piece::PieceHash},
    bep_0052::{layers::PieceLayers, layout::VerificationPlan, metainfo::TorrentVersion},
};
use crate::db::own::{OwnDb, TorrentState};
use crate::storage::file_store::{FileStore, RegisterResult, ScanWithdrawals};
use crate::storage::layout::{TorrentFile, TorrentLayout};
use crate::storage::resolve::{
    CandidateProof, IndexedTarget, MatchOutcome, PieceIndex, max_partial_candidate_size,
};
use crate::storage::scan::{DirectoryScan, ScanProgress, ScanResult};
use crate::swarm::commands::FileRef;
use crate::swarm::inbound::SwarmRoutes;
use crate::swarm::seeding::{ActiveSwarm, LiveSeeds, SeedSource, SeedView, Serving};
use crate::torrent::{Metainfo, Verification};
use crate::tracker::TrackerClient;

use merkle::PieceEvidence;

mod merkle;

/// Expected transfer-control failures distinct from unexpected I/O or DB errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    NotFound(String),
    Conflict(String),
}

impl CatalogError {
    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self::NotFound(message.into())
    }

    pub(crate) fn conflict(message: impl Into<String>) -> Self {
        Self::Conflict(message.into())
    }
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(message) | Self::Conflict(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for CatalogError {}

async fn verify_v2_file<E: PieceEvidence>(
    layout: &TorrentLayout,
    evidence: &merkle::Reported<E>,
    file_index: i32,
    offset: u32,
    count: u32,
    total: u32,
    have: &mut u32,
    verified: &mut Vec<i32>,
) {
    for file_local_idx in 0..count {
        let global_idx = offset + file_local_idx;
        let data = match layout.read_piece(global_idx).await {
            Ok(data) => data,
            Err(e) => {
                debug!(
                    "piece {global_idx} (file {:?}, local {file_local_idx}) unreadable: {e}",
                    file_index
                );
                evidence
                    .report(global_idx, *have, total, &layout.info_hash)
                    .await;
                continue;
            }
        };

        if evidence.matches(file_local_idx, &data) {
            *have += 1;
            verified.push(global_idx as i32);
        } else {
            warn!(
                "piece {global_idx} (file {file_index}, local {file_local_idx}) merkle verification failed"
            );
        }

        evidence
            .report(global_idx, *have, total, &layout.info_hash)
            .await;
    }
}

/// The immutable part of the catalog required to admit a verified manifest.
/// Matching and swarm mutations still belong exclusively to the actor.
pub(super) struct ManifestAdmission {
    db: OwnDb,
    peer_id: [u8; 20],
    listen_port: Option<std::num::NonZeroU16>,
}

impl ManifestAdmission {
    pub(super) async fn publish(
        &self,
        meta: &Metainfo,
        preferred_topic: Option<[u8; 20]>,
    ) -> Result<()> {
        self.db
            .register_manifest(meta, &self.peer_id, self.listen_port, preferred_topic)
            .await
    }
}

pub struct SeedCatalog {
    http_seed: bool,
    super_seed: bool,
    db: OwnDb,
    file_store: FileStore,
    tracker_client: Arc<TrackerClient>,
    routes: SwarmRoutes,
    peer_id: [u8; 20],
    listen_port: Option<std::num::NonZeroU16>,
    active_swarms: HashMap<[u8; 20], ActiveSwarm>,
    live: Arc<LiveSeeds>,
    /// Content-addressed `file_id` -> `PieceIndex` target-set fingerprint that
    /// deterministically produced zero hits, avoiding repeated disk hashing on
    /// unchanged rescans.
    scan_miss_cache: HashMap<i64, u64>,
    scan_workers: Option<u8>,
}

impl SeedCatalog {
    pub fn new(
        db: OwnDb,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        listen_port: Option<std::num::NonZeroU16>,
        tracker_client: Arc<TrackerClient>,
    ) -> Self {
        let live = Arc::new(LiveSeeds::new(db.clone()));
        let file_store = FileStore::new(db.clone()).with_withdrawals(live.clone());
        Self {
            live,
            db,
            file_store,
            tracker_client,
            routes,
            peer_id,
            listen_port,
            active_swarms: HashMap::new(),
            scan_miss_cache: HashMap::new(),
            scan_workers: None,
            super_seed: false,
            http_seed: false,
        }
    }

    pub fn with_scan_workers(self, scan_workers: Option<u8>) -> Self {
        Self {
            scan_workers,
            ..self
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

    pub async fn register_file(
        &self,
        path: &std::path::Path,
    ) -> Result<crate::storage::file_store::RegisterResult> {
        self.file_store.register_file(path).await
    }

    pub(super) fn admission(&self) -> ManifestAdmission {
        ManifestAdmission {
            db: self.db.clone(),
            peer_id: self.peer_id,
            listen_port: self.listen_port,
        }
    }

    pub async fn unregister(&mut self, file: FileRef) -> Result<(bool, String)> {
        let (label, target_path, target_id) = match file {
            FileRef::Id(file_id) => (format!("file_id={file_id}"), None, Some(file_id)),
            FileRef::Path(path) => {
                let path_str = path.to_string_lossy().into_owned();
                (path_str.clone(), Some(path_str), None)
            }
        };
        let target = match (&target_path, target_id) {
            (_, Some(id)) => crate::db::own::UnregisterTarget::Id(id),
            (Some(path), None) => crate::db::own::UnregisterTarget::ExactPath(path.as_str()),
            (None, None) => unreachable!(),
        };
        let (existed, changes) = self
            .db
            .unregister_and_prepare(target, |files_detached, layout, indices, state| {
                let pieces_total = layout.total_pieces;
                let available = Bitfield::from_indices(pieces_total, &indices);
                let pieces_have = available.count_ones();
                let view = Arc::new(SeedView::measured(layout, available)?);
                Ok((
                    view,
                    DetachResult {
                        files_detached,
                        pieces_have,
                        pieces_total,
                        state: state.to_string(),
                    },
                ))
            })
            .await?;
        let mut closed = Vec::new();
        for (hash, (view, result)) in changes.torrents {
            if let Some(swarm) = self.active_swarms.get(&hash) {
                swarm.publish(view).await;
            }
            if result.pieces_have == 0
                && let Some(swarm) = self.active_swarms.remove(&hash)
            {
                closed.push(swarm.cancel());
            }
        }
        for route in closed {
            self.routes.unregister(&route).await;
        }
        Ok((existed, label))
    }

    pub(super) fn directory_scan(&self) -> DirectoryScan {
        DirectoryScan::new(self.file_store.clone()).with_workers(self.scan_workers)
    }

    pub(super) async fn commit_scan_batch(
        &mut self,
        files: Vec<crate::storage::file_store::PreparedFile>,
    ) -> Result<Vec<Result<crate::storage::file_store::Registration>>> {
        let guarded = self.file_store.edit_paths(&files).await?;
        self.live.withdraw(&guarded);
        // On failure keep the gate closed. The old paths no longer prove
        // anything about the bytes on disk, even when the transaction rolls back.
        let (rows, topics) = self.file_store.commit_edits(files, &guarded).await?;
        self.sync_invalidated_swarms(&topics).await;
        Ok(rows)
    }

    async fn invalidate_scan_edits(&mut self, edited: &[String]) -> Result<()> {
        if !edited.is_empty() {
            let topics = self.db.invalidate_edited_paths(edited).await?;
            if !topics.is_empty() {
                self.sync_invalidated_swarms(&topics).await;
            }
        }
        Ok(())
    }

    /// Scan paths into the file store, then reconcile memberships (including
    /// partial / swiss-cheese / truncated / renamed files via piece-hash matching)
    /// and re-verify + refresh any affected torrents.
    pub async fn scan(
        &mut self,
        paths: &[String],
        include_dotfiles: bool,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<ScanResult> {
        let result = self
            .directory_scan()
            .scan_directories(paths, include_dotfiles, progress_tx)
            .await?;
        self.finish_scan(result, progress_tx).await
    }

    pub(super) async fn finish_scan(
        &mut self,
        mut result: ScanResult,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<ScanResult> {
        self.invalidate_scan_edits(&result.edited_paths).await?;

        let _ = progress_tx
            .send(ScanProgress::Reconciling {
                found: result.files_found,
                registered: result.files_registered,
                skipped: result.files_skipped,
            })
            .await;

        let mut affected_topics = Vec::new();
        match self.reconcile_scanned_files(&result.seen_files).await {
            Ok((topics, match_errors)) => {
                affected_topics.extend(topics);
                result.errors.extend(match_errors);
            }
            Err(e) => {
                warn!("post-scan hash-indexed matching failed: {e}");
                result.errors.push(format!("matching failed: {e:#}"));
            }
        }

        if let Err(e) = self.db.reconcile_memberships_by_disk_path().await {
            warn!("post-scan disk-path membership reconciliation failed: {e}");
            result
                .errors
                .push(format!("membership reconciliation failed: {e:#}"));
        }

        let mut refreshed = std::collections::HashSet::new();
        for topic in affected_topics {
            if refreshed.insert(topic)
                && let Err(e) = self.refresh_verified_torrent(topic).await
            {
                warn!(
                    "post-scan verification refresh failed for {}: {e}",
                    hex::encode(topic)
                );
                result
                    .errors
                    .push(format!("refresh failed for {}: {e:#}", hex::encode(topic)));
            }
        }

        Ok(result)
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
                .as_slice()
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;
            let name = t.name.clone();
            let source = match self.prepare_restored_seed(info_hash, t).await {
                Ok(Some(source)) => source,
                Ok(None) => {
                    self.db
                        .update_torrent_state(&info_hash, TorrentState::Registered)
                        .await?;
                    continue;
                }
                Err(error) => {
                    warn!(
                        "failed to authenticate restored seed {} ({}): {error}",
                        name,
                        hex::encode(info_hash)
                    );
                    continue;
                }
            };
            match self.start_swarm(source).await {
                Ok(()) => info!("resumed seeding: {} ({})", name, hex::encode(info_hash)),
                Err(e) => warn!("failed to resume {}: {e}", name),
            }
        }

        // Check registered torrents for newly available files
        self.check_inactive_torrents().await?;

        Ok(())
    }

    /// Authenticate persisted Merkle or hybrid metadata before constructing a
    /// restored seed source. Returns `Ok(None)` when authentication verifies
    /// zero pieces.
    async fn prepare_restored_seed(
        &self,
        info_hash: [u8; 20],
        row: crate::db::own::TorrentRow,
    ) -> Result<Option<SeedSource>> {
        if row.meta_version == TorrentVersion::V1Only {
            self.reconcile_boundaries(&info_hash, &row, None).await?;
        }
        if row.meta_version == TorrentVersion::Merkle {
            let layout = self
                .db
                .get_torrent_layout(&info_hash, row.meta_version, row.piece_length)
                .await?;
            if self
                .verify_merkle(&layout, row.info_dict.as_deref(), row.piece_length)
                .await?
                == 0
            {
                return Ok(None);
            }
        }
        let version = if row.meta_version == TorrentVersion::Hybrid {
            match self
                .resume_hybrid(
                    info_hash,
                    row.info_dict.as_deref(),
                    row.info_hash_v2.as_deref(),
                    row.piece_length,
                )
                .await?
            {
                Some(version) => version,
                None => return Ok(None),
            }
        } else {
            row.meta_version
        };
        let restored = crate::db::own::TorrentRow {
            meta_version: version,
            ..row
        };
        let layers = if restored.meta_version.has_v2() {
            self.load_piece_layers_for_torrent(&restored.info_hash, restored.piece_length)
                .await
        } else {
            PieceLayers::default()
        };
        Ok(Some(SeedSource::restored(restored, layers)?))
    }

    /// Authenticate stored hybrid metadata against `info_hash`, `info_hash_v2`,
    /// `piece_length`, file layout, and `pieces_root` columns.
    ///
    /// Returns `Ok(None)` for legacy hybrid rows that have no v2 roots/digest
    /// (which behave as v1-only) and `Ok(Some((layout, meta)))` when full hybrid
    /// metadata is cryptographically consistent. Rejects tampered or mismatched
    /// metadata with `CatalogError::Conflict`.
    async fn validate_restored_hybrid(
        &self,
        hash: [u8; 20],
        info: Option<&[u8]>,
        full_hash: Option<&[u8]>,
        length: i64,
    ) -> Result<Option<(TorrentLayout, Metainfo)>> {
        let bytes = info.ok_or_else(|| CatalogError::conflict("missing hybrid info dictionary"))?;
        if let Some(expected_v2) = full_hash {
            use sha2::Digest as _;
            let computed = sha2::Sha256::digest(bytes);
            if computed.as_slice() != expected_v2 {
                return Err(CatalogError::conflict("inconsistent restored hybrid digest").into());
            }
        }
        let records = self.db.get_torrent_files_with_pieces_root(&hash).await?;
        if full_hash.is_none() || !records.iter().any(|(_, _, root)| root.is_some()) {
            return Ok(None);
        }
        let meta = Metainfo::restore(
            bytes,
            self.db.get_all_piece_layers(&hash).await?,
            Vec::new(),
        )?;
        let Verification::Hybrid { v2, .. } = &meta.verification else {
            return Err(CatalogError::conflict("expected hybrid metainfo").into());
        };
        let layout = self
            .db
            .get_torrent_layout(&hash, TorrentVersion::Hybrid, length)
            .await?;
        if !(meta.info_hash == hash
            && Some(v2.identity_bytes()) == full_hash
            && meta.piece_length == length
            && meta.file_metas.len() == layout.files.len()
            && meta
                .file_metas
                .iter()
                .zip(layout.files.iter())
                .all(|(a, b)| {
                    a.file_index == b.file_index
                        && a.size == b.size
                        && a.is_padding() == b.is_padding
                })
            && meta.rooted_files().all(|(i, root, _)| {
                records.get(i as usize).and_then(|(_, _, r)| r.as_deref()) == Some(root.as_slice())
            }))
        {
            return Err(CatalogError::conflict("inconsistent restored hybrid metadata").into());
        }
        Ok(Some((layout, meta)))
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
        let Some((layout, meta)) = self
            .validate_restored_hybrid(hash, info, full_hash, length)
            .await?
        else {
            return Ok(Some(TorrentVersion::V1Only));
        };
        let Verification::Hybrid { hashes, v2 } = &meta.verification else {
            return Err(CatalogError::conflict("expected hybrid metainfo").into());
        };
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
                .as_slice()
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid info_hash length"))?;

            if self.active_swarms.contains_key(&info_hash) {
                continue;
            }

            let name = t.name.clone();
            match self.try_resolve_and_seed(info_hash, t).await {
                Ok(true) => info!(
                    "promoted registered → seeding: {} ({})",
                    name,
                    hex::encode(info_hash)
                ),
                Ok(false) => debug!("still no files for: {} ({})", name, hex::encode(info_hash)),
                Err(e) => warn!("failed to check {}: {e}", name),
            }
        }
        Ok(())
    }

    async fn sync_invalidated_swarms(&mut self, topics: &[[u8; 20]]) {
        let mut seen = std::collections::HashSet::new();
        let mut closed = Vec::new();
        for &topic in topics {
            if !seen.insert(topic) || !self.active_swarms.contains_key(&topic) {
                continue;
            }
            let Ok(Some(row)) = self.db.get_torrent_info(&topic).await else {
                continue;
            };
            let Ok(layout) = self
                .db
                .get_torrent_layout(&topic, row.meta_version, row.piece_length)
                .await
            else {
                continue;
            };
            let Ok(indices) = self.db.get_have_piece_indices(&topic).await else {
                continue;
            };
            let available = Bitfield::from_indices(layout.total_pieces, &indices);
            let pieces_have = available.count_ones();
            if let Ok(view) = SeedView::measured(layout, available)
                && let Some(swarm) = self.active_swarms.get(&topic)
            {
                swarm.publish(Arc::new(view)).await;
            }
            if pieces_have == 0
                && let Some(swarm) = self.active_swarms.remove(&topic)
            {
                closed.push(swarm.cancel());
            }
        }
        for route in closed {
            self.routes.unregister(&route).await;
        }
    }

    // Publication only changes the two edges of the selected file. On
    // restore, consider every unaligned file start, never the file interiors.
    async fn reconcile_boundaries(
        &self,
        topic: &[u8; 20],
        row: &crate::db::own::TorrentRow,
        published: Option<std::ops::RangeInclusive<u32>>,
    ) -> Result<()> {
        if !matches!(
            row.meta_version,
            TorrentVersion::V1Only | TorrentVersion::Merkle
        ) {
            return Ok(());
        }
        let layout = self
            .db
            .get_torrent_layout(topic, row.meta_version, row.piece_length)
            .await?;
        let candidates = layout.shared_pieces(published);
        if candidates.is_empty() {
            return Ok(());
        }
        let have = self.db.get_have_piece_indices(topic).await?;
        let mut missing = candidates
            .into_iter()
            .filter(|i| have.binary_search(&(*i as i32)).is_err())
            .peekable();
        if missing.peek().is_none() {
            return Ok(());
        }
        let evidence = self.fill_evidence(&layout, row).await?;
        let mut verified = Vec::new();
        for index in missing {
            if let Ok(bytes) = layout.read_piece(index).await
                && evidence.matches(index, &bytes)
            {
                verified.push(index as i32);
            }
        }
        self.db.credit_boundaries(&layout, row, &verified).await
    }

    /// Refresh the live view even when only the file's interior was verified.
    pub async fn seed_published(&mut self, topic: [u8; 20], pieces: std::ops::RangeInclusive<u32>) {
        let Ok(Some(row)) = self.db.get_torrent_info(&topic).await else {
            return;
        };
        if let Err(error) = self.reconcile_boundaries(&topic, &row, Some(pieces)).await {
            warn!(
                "failed to verify published boundaries for {}: {error:#}",
                hex::encode(topic)
            );
        }
        if row.state == TorrentState::Stopped {
            return;
        }
        let Ok(indices) = self.db.get_have_piece_indices(&topic).await else {
            return;
        };
        if indices.is_empty() {
            return;
        }
        if let Some(swarm) = self.active_swarms.get(&topic) {
            if row.meta_version == TorrentVersion::Merkle {
                // Rebuild Merkle seed so its live MerkleTorrent reloads newly persisted proofs.
                if let Some(old) = self.active_swarms.remove(&topic) {
                    self.routes.unregister(&old.cancel()).await;
                }
                if let Err(e) = self.restore_swarm(row).await {
                    warn!("failed to refresh Merkle seed {}: {e}", hex::encode(topic));
                }
            } else if let Ok(layout) = self
                .db
                .get_torrent_layout(&topic, row.meta_version, row.piece_length)
                .await
            {
                let available = Bitfield::from_indices(layout.total_pieces, &indices);
                if let Ok(view) = SeedView::measured(layout, available) {
                    swarm.publish(Arc::new(view)).await;
                }
            }
        } else {
            let seeding_row = crate::db::own::TorrentRow {
                state: TorrentState::Seeding,
                ..row
            };
            match self.restore_swarm(seeding_row).await {
                Ok(()) => {
                    if let Err(e) = self
                        .db
                        .update_torrent_state(&topic, TorrentState::Seeding)
                        .await
                    {
                        warn!("failed to persist seeding state for published torrent: {e}");
                    }
                }
                Err(e) => {
                    warn!(
                        "failed to start seeding published torrent {}: {e}",
                        hex::encode(topic)
                    );
                }
            }
        }
    }

    fn candidate_proof_for_metainfo(meta: &Metainfo) -> Arc<CandidateProof> {
        let mut proof = match &meta.verification {
            Verification::V1(hashes) | Verification::Hybrid { hashes, .. } => {
                CandidateProof::v1(meta.piece_length, meta.total_size(), hashes.clone())
            }
            Verification::V2(_) => CandidateProof::v2(meta.piece_length, meta.total_size()),
            Verification::Merkle(tree) => {
                CandidateProof::merkle(meta.piece_length, meta.total_size(), Some(tree.clone()))
            }
        };
        let sizes: HashMap<i32, i64> = meta
            .file_metas
            .iter()
            .map(|f| (f.file_index, f.size))
            .collect();
        for fm in &meta.file_metas {
            if fm.is_padding() || fm.is_symlink() {
                proof = proof.with_synthetic(fm.file_index);
            } else if let Ok(sha1) = fm.require_sha1_hint() {
                proof = proof.with_sha1_hint(fm.file_index, sha1);
            }
        }
        for (file_index, root, layer) in meta.rooted_files() {
            if let Some(&size) = sizes.get(&file_index) {
                proof = proof.with_v2_file(file_index, size, root, layer);
            }
        }
        Arc::new(proof)
    }

    async fn candidate_proof_for_stored(
        &self,
        info_hash: &[u8; 20],
        meta_version: TorrentVersion,
        piece_length: i64,
        total_size: i64,
        info_dict: Option<&[u8]>,
    ) -> Result<Arc<CandidateProof>> {
        let mut proof = match meta_version {
            TorrentVersion::Merkle => {
                let tree = if let Some(info) = info_dict {
                    let meta = Metainfo::restore(info, Vec::new(), Vec::new())?;
                    if let Verification::Merkle(tree) = meta.verification {
                        self.db.load_merkle_proofs(info_hash, &tree).await?;
                        Some(tree)
                    } else {
                        None
                    }
                } else {
                    None
                };
                CandidateProof::merkle(piece_length, total_size, tree)
            }
            TorrentVersion::V2Only => CandidateProof::v2(piece_length, total_size),
            TorrentVersion::V1Only | TorrentVersion::Hybrid => {
                let hashes = self
                    .db
                    .wire_hashes(info_hash, meta_version, info_dict)
                    .await?
                    .into_hashes();
                CandidateProof::v1(piece_length, total_size, hashes)
            }
        };
        if let Some(info) = info_dict {
            let layers_raw = if meta_version.has_v2() {
                self.db.get_all_piece_layers(info_hash).await?
            } else {
                Vec::new()
            };
            if let Ok(meta) = Metainfo::restore(info, layers_raw, Vec::new()) {
                for fm in &meta.file_metas {
                    if fm.is_padding() || fm.is_symlink() {
                        proof = proof.with_synthetic(fm.file_index);
                    } else if let Ok(sha1) = fm.require_sha1_hint() {
                        proof = proof.with_sha1_hint(fm.file_index, sha1);
                    }
                }
            }
        }
        if meta_version.has_v2() {
            let files = self
                .db
                .get_torrent_files_with_pieces_root(info_hash)
                .await?;
            let layers: HashMap<Vec<u8>, Vec<u8>> = self
                .db
                .get_all_piece_layers(info_hash)
                .await?
                .into_iter()
                .collect();
            for (file_index, size, root_bytes) in files {
                let Some(root_bytes) = root_bytes else {
                    continue;
                };
                let Ok(root): Result<[u8; 32], _> = root_bytes.as_slice().try_into() else {
                    continue;
                };
                let layer = layers.get(&root_bytes).map(Vec::as_slice);
                proof = proof.with_v2_file(file_index, size, root, layer);
            }
        }
        Ok(Arc::new(proof))
    }

    /// Match freshly-scanned `(file_id, canonical_path)` pairs against all unbound or
    /// currently-incomplete torrent files using `PieceIndex`.
    ///
    /// Already DB-complete bindings are skipped without disk I/O unless a scanned
    /// file matches the same `file_id` at a new location and the bound path is gone
    /// (relocated complete file). Paused slots and zero-byte entries are never
    /// auto-replaced. Per-torrent proof/validation/layout/binding errors are
    /// recorded once per torrent so healthy torrents continue matching and refreshing.
    async fn reconcile_scanned_files(
        &mut self,
        seen_files: &[(i64, String)],
    ) -> Result<(Vec<[u8; 20]>, Vec<String>)> {
        if seen_files.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let candidates = self.db.find_managed_files_for_scanned(seen_files).await?;
        if candidates.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let matchable = self.db.list_matchable_torrent_files().await?;
        if matchable.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        let scanned_path_by_id: HashMap<i64, &str> = candidates
            .iter()
            .map(|c| (c.file_id, c.disk_path.as_str()))
            .collect();

        let mut changed_topics: Vec<[u8; 20]> = Vec::new();
        let mut errors: Vec<String> = Vec::new();
        let mut proofs: HashMap<[u8; 20], Option<Arc<CandidateProof>>> = HashMap::new();
        let mut total_sizes: HashMap<[u8; 20], i64> = HashMap::new();

        for entry in &matchable {
            if entry.bound_paused || entry.size <= 0 {
                continue;
            }
            let Ok(hash_arr): Result<[u8; 20], _> = entry.info_hash.as_slice().try_into() else {
                continue;
            };
            let db_complete = entry.current_disk_path.is_some()
                && entry.bound_file_id.is_some()
                && entry.bound_file_size == Some(entry.size)
                && entry.total_pieces > 0
                && entry.have_pieces >= entry.total_pieces;
            if db_complete {
                // Fast check: if the bound file_id was freshly scanned at a new path and
                // the previously bound location is confirmed absent on disk, rebind it
                // and remove the vanished location so Matched Files shows only live paths.
                if let (Some(bound_id), Some(cur_path)) =
                    (entry.bound_file_id, entry.current_disk_path.as_deref())
                    && let Some(&new_path) = scanned_path_by_id.get(&bound_id)
                    && cur_path != new_path
                {
                    match tokio::fs::try_exists(cur_path).await {
                        Ok(false) => {
                            match self
                                .db
                                .replace_torrent_file_binding(
                                    &hash_arr,
                                    entry.file_index,
                                    bound_id,
                                    new_path,
                                    &entry.path_in_torrent,
                                )
                                .await
                            {
                                Ok(()) => {
                                    if let Err(e) = self
                                        .db
                                        .delete_file_location_by_path(bound_id, cur_path)
                                        .await
                                    {
                                        errors.push(format!(
                                            "{cur_path}: failed to prune vanished location: {e:#}"
                                        ));
                                    }
                                    info!(
                                        "rebound relocated complete file_id={} ({} → {}) for {}:{}",
                                        bound_id,
                                        cur_path,
                                        new_path,
                                        hex::encode(hash_arr),
                                        entry.file_index
                                    );
                                    if !changed_topics.contains(&hash_arr) {
                                        changed_topics.push(hash_arr);
                                    }
                                }
                                Err(e) => {
                                    errors.push(format!(
                                        "{}: relocate binding failed for {}:{}: {e:#}",
                                        new_path,
                                        hex::encode(hash_arr),
                                        entry.file_index
                                    ));
                                }
                            }
                        }
                        Ok(true) => {}
                        Err(e) => {
                            errors.push(format!(
                                "{cur_path}: failed to verify relocated source path: {e}"
                            ));
                        }
                    }
                }
                continue;
            }
            if proofs.contains_key(&hash_arr) {
                continue;
            }
            let total_size = match total_sizes.entry(hash_arr) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    match self.db.get_torrent_file_sizes(&hash_arr).await {
                        Ok(rows) => {
                            let sum: i64 = rows.iter().map(|(_, s)| *s).sum();
                            *e.insert(sum)
                        }
                        Err(err) => {
                            errors.push(format!(
                                "torrent {}: failed to load file sizes: {err:#}",
                                hex::encode(hash_arr)
                            ));
                            proofs.insert(hash_arr, None);
                            continue;
                        }
                    }
                }
            };
            let row = match self.db.get_torrent_info(&hash_arr).await {
                Ok(Some(row)) => row,
                Ok(None) => {
                    proofs.insert(hash_arr, None);
                    continue;
                }
                Err(err) => {
                    errors.push(format!(
                        "torrent {}: failed to load metadata: {err:#}",
                        hex::encode(hash_arr)
                    ));
                    proofs.insert(hash_arr, None);
                    continue;
                }
            };
            if entry.meta_version == TorrentVersion::Hybrid
                && let Err(err) = self
                    .validate_restored_hybrid(
                        hash_arr,
                        row.info_dict.as_deref(),
                        row.info_hash_v2.as_deref(),
                        row.piece_length,
                    )
                    .await
            {
                errors.push(format!(
                    "torrent {}: hybrid identity validation failed: {err:#}",
                    hex::encode(hash_arr)
                ));
                proofs.insert(hash_arr, None);
                continue;
            }
            match self
                .candidate_proof_for_stored(
                    &hash_arr,
                    entry.meta_version,
                    entry.piece_length,
                    total_size,
                    row.info_dict.as_deref(),
                )
                .await
            {
                Ok(proof) => {
                    proofs.insert(hash_arr, Some(proof));
                }
                Err(err) => {
                    errors.push(format!(
                        "torrent {}: failed to build verification proof: {err:#}",
                        hex::encode(hash_arr)
                    ));
                    proofs.insert(hash_arr, None);
                }
            }
        }

        struct TargetMeta {
            info_hash: [u8; 20],
            file_index: i32,
            path_in_torrent: String,
            file_offset: i64,
            file_size: i64,
            piece_length: i64,
            meta_version: TorrentVersion,
            torrent_state: TorrentState,
            proof: Arc<CandidateProof>,
            current_disk_path: Option<String>,
            bound_file_id: Option<i64>,
            have_pieces: u32,
            total_pieces: u32,
        }

        let mut metas = Vec::new();
        let mut indexed = Vec::new();

        for entry in matchable {
            if entry.bound_paused || entry.size <= 0 {
                continue;
            }
            let db_complete = entry.current_disk_path.is_some()
                && entry.bound_file_id.is_some()
                && entry.bound_file_size == Some(entry.size)
                && entry.total_pieces > 0
                && entry.have_pieces >= entry.total_pieces;
            if db_complete {
                continue;
            }
            let Ok(hash_arr): Result<[u8; 20], _> = entry.info_hash.as_slice().try_into() else {
                continue;
            };
            let Some(Some(proof)) = proofs.get(&hash_arr) else {
                continue;
            };
            if proof.is_synthetic(entry.file_index) {
                continue;
            }

            let target_id = metas.len();
            indexed.push(IndexedTarget {
                target_id,
                file_index: entry.file_index,
                file_offset: entry.file_offset,
                file_size: entry.size,
                proof: Arc::clone(proof),
            });
            metas.push(TargetMeta {
                info_hash: hash_arr,
                file_index: entry.file_index,
                path_in_torrent: entry.path_in_torrent,
                file_offset: entry.file_offset,
                file_size: entry.size,
                piece_length: entry.piece_length,
                meta_version: entry.meta_version,
                torrent_state: entry.torrent_state,
                proof: Arc::clone(proof),
                current_disk_path: entry.current_disk_path,
                bound_file_id: entry.bound_file_id,
                have_pieces: entry.have_pieces,
                total_pieces: entry.total_pieces,
            });
        }

        if indexed.is_empty() {
            return Ok((changed_topics, errors));
        }

        let index = PieceIndex::build(&indexed);
        if index.is_empty() {
            return Ok((changed_topics, errors));
        }

        // Deterministic fingerprint of the active target set and authenticated proof
        // coverage (excluding `have_pieces` so unrelated piece credit changes do not
        // thrash cached misses, while newly learned BEP 30 proofs do invalidate them).
        let index_fingerprint = {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            for m in &metas {
                m.info_hash.hash(&mut hasher);
                m.file_index.hash(&mut hasher);
                m.file_size.hash(&mut hasher);
                m.piece_length.hash(&mut hasher);
                (m.meta_version as u8).hash(&mut hasher);
                m.proof
                    .authenticated_coverage_fingerprint(m.file_index, m.file_offset, m.file_size)
                    .hash(&mut hasher);
            }
            hasher.finish()
        };
        let cached_misses: std::collections::HashSet<i64> = self
            .scan_miss_cache
            .iter()
            .filter_map(|(&fid, &fp)| (fp == index_fingerprint).then_some(fid))
            .collect();

        struct VerifySpec {
            file_index: i32,
            file_offset: i64,
            file_size: i64,
            proof: Arc<CandidateProof>,
            current_disk_path: Option<String>,
            bound_file_id: Option<i64>,
            have_pieces: u32,
            incomplete_in_db: bool,
            is_active_swarm: bool,
            is_stopped: bool,
            has_shared_boundary: bool,
        }

        let verify_specs: Vec<VerifySpec> = metas
            .iter()
            .map(|m| VerifySpec {
                file_index: m.file_index,
                file_offset: m.file_offset,
                file_size: m.file_size,
                proof: Arc::clone(&m.proof),
                current_disk_path: m.current_disk_path.clone(),
                bound_file_id: m.bound_file_id,
                have_pieces: m.have_pieces,
                incomplete_in_db: m.total_pieces > 0 && m.have_pieces < m.total_pieces,
                is_active_swarm: self.active_swarms.contains_key(&m.info_hash),
                is_stopped: m.torrent_state == TorrentState::Stopped,
                has_shared_boundary: m.proof.has_shared_boundary(
                    m.file_index,
                    m.file_offset,
                    m.file_size,
                ),
            })
            .collect();
        let cand_list = candidates.clone();

        enum TargetSelection {
            Direct {
                cand_idx: usize,
                outcome: MatchOutcome,
            },
            BoundaryTie {
                compare_against_current: bool,
                candidates: Vec<(usize, MatchOutcome)>,
            },
        }

        let (selections, new_misses, io_errors): (
            Vec<(usize, TargetSelection)>,
            Vec<i64>,
            Vec<String>,
        ) = tokio::task::spawn_blocking(move || {
            let mut current_ranks: HashMap<usize, Option<(u8, u32)>> = HashMap::new();
            let mut best_by_target: HashMap<usize, ((u8, u32), Vec<(usize, MatchOutcome)>)> =
                HashMap::new();
            let mut tied_with_current: HashMap<usize, Vec<(usize, MatchOutcome)>> = HashMap::new();
            let mut refresh_same_path: HashMap<usize, (usize, MatchOutcome)> = HashMap::new();
            let mut new_misses: Vec<i64> = Vec::new();
            let mut io_errors: Vec<String> = Vec::new();

            for (cand_idx, cand) in cand_list.iter().enumerate() {
                if cached_misses.contains(&cand.file_id) {
                    continue;
                }
                let path = PathBuf::from(&cand.disk_path);
                let hits = match index.try_match_candidate_sync(
                    &path,
                    cand.size,
                    cand.v2_pieces_root.as_deref(),
                ) {
                    Ok(hits) => hits,
                    Err(e) => {
                        io_errors.push(format!("{}: piece-index read failed: {e}", cand.disk_path));
                        continue;
                    }
                };
                if hits.is_empty() {
                    new_misses.push(cand.file_id);
                    continue;
                }
                for target_id in hits {
                    let spec = &verify_specs[target_id];
                    let outcome = spec.proof.verify_path_sync(
                        spec.file_index,
                        spec.file_offset,
                        spec.file_size,
                        &path,
                    );
                    let Some(rank) = outcome.rank() else {
                        continue;
                    };
                    let current_rank = *current_ranks.entry(target_id).or_insert_with(|| {
                        spec.current_disk_path.as_deref().and_then(|cur_path| {
                            spec.proof
                                .verify_path_sync(
                                    spec.file_index,
                                    spec.file_offset,
                                    spec.file_size,
                                    std::path::Path::new(cur_path),
                                )
                                .rank()
                        })
                    });

                    if let Some(cur) = current_rank {
                        if rank < cur {
                            continue;
                        }
                        if rank == cur {
                            if spec.current_disk_path.as_deref() == Some(cand.disk_path.as_str()) {
                                // Same bound path became valid/repaired on disk while DB
                                // piece state or non-Stopped swarm state is stale.
                                if spec.bound_file_id != Some(cand.file_id)
                                    || outcome.verified_pieces() > spec.have_pieces
                                    || (!spec.is_active_swarm && !spec.is_stopped)
                                {
                                    refresh_same_path
                                        .entry(target_id)
                                        .or_insert((cand_idx, outcome));
                                }
                            } else if spec.has_shared_boundary
                                && matches!(
                                    outcome,
                                    MatchOutcome::InteriorVerified { .. }
                                        | MatchOutcome::Partial { .. }
                                )
                                && spec.incomplete_in_db
                            {
                                tied_with_current
                                    .entry(target_id)
                                    .or_default()
                                    .push((cand_idx, outcome));
                            }
                            continue;
                        }
                    }

                    match best_by_target.entry(target_id) {
                        std::collections::hash_map::Entry::Vacant(e) => {
                            e.insert((rank, vec![(cand_idx, outcome)]));
                        }
                        std::collections::hash_map::Entry::Occupied(mut e) => {
                            let (prev_rank, list) = e.get_mut();
                            if rank > *prev_rank {
                                *prev_rank = rank;
                                *list = vec![(cand_idx, outcome)];
                            } else if rank == *prev_rank
                                && spec.has_shared_boundary
                                && matches!(
                                    outcome,
                                    MatchOutcome::InteriorVerified { .. }
                                        | MatchOutcome::Partial { .. }
                                )
                            {
                                // Retain ALL equal-best boundary-bearing candidates so
                                // shared boundary pieces are scored before choosing one.
                                list.push((cand_idx, outcome));
                            }
                        }
                    }
                }
            }

            let mut out: Vec<(usize, TargetSelection)> = Vec::new();
            let mut seen_targets = std::collections::HashSet::new();

            for (target_id, (_rank, cands)) in best_by_target {
                seen_targets.insert(target_id);
                if cands.len() == 1 {
                    let (cand_idx, outcome) = cands[0];
                    out.push((target_id, TargetSelection::Direct { cand_idx, outcome }));
                } else {
                    out.push((
                        target_id,
                        TargetSelection::BoundaryTie {
                            compare_against_current: false,
                            candidates: cands,
                        },
                    ));
                }
            }
            for (target_id, cands) in tied_with_current {
                if seen_targets.insert(target_id) {
                    out.push((
                        target_id,
                        TargetSelection::BoundaryTie {
                            compare_against_current: true,
                            candidates: cands,
                        },
                    ));
                }
            }
            for (target_id, (cand_idx, outcome)) in refresh_same_path {
                if seen_targets.insert(target_id) {
                    out.push((target_id, TargetSelection::Direct { cand_idx, outcome }));
                }
            }
            (out, new_misses, io_errors)
        })
        .await?;

        errors.extend(io_errors);
        for fid in new_misses {
            self.scan_miss_cache.insert(fid, index_fingerprint);
        }

        let mut winners: HashMap<usize, (usize, MatchOutcome)> = HashMap::new();
        let mut boundary_ties: Vec<(usize, bool, Vec<(usize, MatchOutcome)>)> = Vec::new();
        for (target_id, selection) in selections {
            match selection {
                TargetSelection::Direct { cand_idx, outcome } => {
                    winners.insert(target_id, (cand_idx, outcome));
                }
                TargetSelection::BoundaryTie {
                    compare_against_current,
                    candidates: tied_cands,
                } => {
                    boundary_ties.push((target_id, compare_against_current, tied_cands));
                }
            }
        }

        // Overlay uncontested direct winners onto provisional per-torrent layouts so
        // neighboring files discovered in the same scan participate in boundary scoring.
        let mut provisional_layouts: HashMap<[u8; 20], TorrentLayout> = HashMap::new();
        let mut layout_errors_reported: std::collections::HashSet<[u8; 20]> =
            std::collections::HashSet::new();

        for (target_id, compare_against_current, tied_cands) in boundary_ties {
            let meta = &metas[target_id];
            if layout_errors_reported.contains(&meta.info_hash) {
                continue;
            }
            let layout = match provisional_layouts.entry(meta.info_hash) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    match self
                        .db
                        .get_torrent_layout(&meta.info_hash, meta.meta_version, meta.piece_length)
                        .await
                    {
                        Ok(mut layout) => {
                            for (&win_tid, &(win_cand_idx, _)) in &winners {
                                let win_meta = &metas[win_tid];
                                if win_meta.info_hash == meta.info_hash
                                    && let Ok(updated) = layout.with_disk_path(
                                        win_meta.file_index,
                                        PathBuf::from(&candidates[win_cand_idx].disk_path),
                                    )
                                {
                                    layout = updated;
                                }
                            }
                            e.insert(layout)
                        }
                        Err(err) => {
                            layout_errors_reported.insert(meta.info_hash);
                            errors.push(format!(
                                "torrent {}: failed to load layout for boundary scoring: {err:#}",
                                hex::encode(meta.info_hash)
                            ));
                            continue;
                        }
                    }
                }
            };
            let min_required = if compare_against_current {
                let Some(cur_path) = meta.current_disk_path.as_deref() else {
                    continue;
                };
                Some(
                    self.count_verified_pieces_for_candidate(
                        layout,
                        &meta.proof,
                        meta.file_index,
                        meta.file_offset,
                        meta.file_size,
                        meta.piece_length,
                        cur_path,
                    )
                    .await,
                )
            } else {
                None
            };

            let mut best_tied: Option<(usize, MatchOutcome, u32)> = None;
            for (cand_idx, outcome) in tied_cands {
                let cand = &candidates[cand_idx];
                let score = self
                    .count_verified_pieces_for_candidate(
                        layout,
                        &meta.proof,
                        meta.file_index,
                        meta.file_offset,
                        meta.file_size,
                        meta.piece_length,
                        &cand.disk_path,
                    )
                    .await;
                if let Some(cur_score) = min_required
                    && score <= cur_score
                {
                    continue;
                }
                if best_tied.is_none_or(|(_, _, prev)| score > prev) {
                    best_tied = Some((cand_idx, outcome, score));
                }
            }
            if let Some((cand_idx, outcome, _)) = best_tied {
                winners.insert(target_id, (cand_idx, outcome));
            }
        }

        for (target_id, (cand_idx, outcome)) in winners {
            let meta = &metas[target_id];
            let cand = &candidates[cand_idx];
            let actual_id = match self.refresh_candidate_identity(&cand.disk_path).await {
                Ok(Some(id)) => id,
                Ok(None) => continue,
                Err(e) => {
                    errors.push(format!("{}: refresh failed: {e:#}", cand.disk_path));
                    continue;
                }
            };
            if let Err(e) = self
                .db
                .replace_torrent_file_binding(
                    &meta.info_hash,
                    meta.file_index,
                    actual_id,
                    &cand.disk_path,
                    &meta.path_in_torrent,
                )
                .await
            {
                errors.push(format!(
                    "{}: binding failed for {}:{}: {e:#}",
                    cand.disk_path,
                    hex::encode(meta.info_hash),
                    meta.file_index
                ));
                continue;
            }
            info!(
                "hash-matched ({:?}) file_id={} ({}) → {}:{}",
                outcome,
                actual_id,
                cand.disk_path,
                hex::encode(meta.info_hash),
                meta.file_index
            );
            if !changed_topics.contains(&meta.info_hash) {
                changed_topics.push(meta.info_hash);
            }
        }
        Ok((changed_topics, errors))
    }

    #[allow(clippy::too_many_arguments)]
    async fn count_verified_pieces_for_candidate(
        &self,
        layout: &TorrentLayout,
        proof: &CandidateProof,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        piece_length: i64,
        disk_path: &str,
    ) -> u32 {
        if file_size <= 0 || piece_length <= 0 {
            return 0;
        }
        let Ok(candidate_layout) = layout.with_disk_path(file_index, PathBuf::from(disk_path))
        else {
            return 0;
        };
        let first = (file_offset / piece_length) as u32;
        let last = ((file_offset + file_size - 1) / piece_length) as u32;
        let mut verified = 0u32;
        for piece_idx in first..=last {
            let Some(expected) = proof.v1_or_merkle_piece_hash(piece_idx) else {
                continue;
            };
            if let Ok(data) = candidate_layout.read_piece(piece_idx).await
                && PieceHash::from(expected).matches(&data)
            {
                verified += 1;
            }
        }
        verified
    }

    /// Re-verify pieces for a torrent after its file bindings changed, refreshing
    /// its live swarm view (rebuilding BEP 30 Merkle swarms so newly authenticated
    /// proofs are installed) or promoting `registered`/`discovered` → `seeding`
    /// while respecting `TorrentState::Stopped`.
    async fn refresh_verified_torrent(&mut self, info_hash: [u8; 20]) -> Result<()> {
        let Some(row) = self.db.get_torrent_info(&info_hash).await? else {
            return Ok(());
        };
        let validated_hybrid = if row.meta_version == TorrentVersion::Hybrid {
            self.validate_restored_hybrid(
                info_hash,
                row.info_dict.as_deref(),
                row.info_hash_v2.as_deref(),
                row.piece_length,
            )
            .await?
        } else {
            None
        };
        let effective_version =
            if row.meta_version == TorrentVersion::Hybrid && validated_hybrid.is_none() {
                TorrentVersion::V1Only
            } else {
                row.meta_version
            };
        let layout = match &validated_hybrid {
            Some((layout, _)) => layout.clone(),
            None => {
                self.db
                    .get_torrent_layout(&info_hash, effective_version, row.piece_length)
                    .await?
            }
        };
        let (progress_tx, _) = mpsc::channel(1);
        self.db.reset_pieces_have(&info_hash).await?;

        let pieces_have = if let Some((validated_layout, meta)) = validated_hybrid {
            let Verification::Hybrid { hashes, v2 } = &meta.verification else {
                return Err(CatalogError::conflict("expected hybrid metainfo").into());
            };
            self.verify_pieces_v2(
                &validated_layout,
                &VerificationPlan::from_metainfo(v2),
                Some(hashes),
                &progress_tx,
            )
            .await
            .context("hybrid piece verification failed")?
        } else if effective_version == TorrentVersion::Merkle {
            self.verify_merkle(&layout, row.info_dict.as_deref(), row.piece_length)
                .await?
        } else if effective_version == TorrentVersion::V2Only {
            let v2_info = self
                .load_v2_verify_info(&info_hash, row.piece_length)
                .await?;
            self.verify_pieces_v2(&layout, &v2_info, None, &progress_tx)
                .await
                .context("v2 piece verification failed")?
        } else {
            let expected = self
                .db
                .wire_hashes(&info_hash, row.meta_version, row.info_dict.as_deref())
                .await?
                .into_hashes();
            if expected.is_empty() {
                0
            } else {
                self.verify_stored_pieces(
                    &layout,
                    row.piece_length,
                    row.meta_version,
                    &expected,
                    &progress_tx,
                )
                .await
                .context("piece verification failed")?
            }
        };

        if self.active_swarms.contains_key(&info_hash) {
            if effective_version == TorrentVersion::Merkle {
                if let Some(old) = self.active_swarms.remove(&info_hash) {
                    self.routes.unregister(&old.cancel()).await;
                }
                if pieces_have > 0 {
                    if let Err(err) = self.restore_swarm(row).await {
                        let _ = self
                            .db
                            .update_torrent_state(&info_hash, TorrentState::Registered)
                            .await;
                        return Err(err);
                    }
                } else if row.state != TorrentState::Stopped {
                    self.db
                        .update_torrent_state(&info_hash, TorrentState::Registered)
                        .await?;
                }
            } else {
                let indices = self.db.get_have_piece_indices(&info_hash).await?;
                let available = Bitfield::from_indices(layout.total_pieces, &indices);
                if let Ok(view) = SeedView::measured(layout, available)
                    && let Some(swarm) = self.active_swarms.get(&info_hash)
                {
                    swarm.publish(Arc::new(view)).await;
                }
                if pieces_have == 0
                    && let Some(old) = self.active_swarms.remove(&info_hash)
                {
                    self.routes.unregister(&old.cancel()).await;
                    if row.state != TorrentState::Stopped {
                        self.db
                            .update_torrent_state(&info_hash, TorrentState::Registered)
                            .await?;
                    }
                }
            }
        } else if row.state != TorrentState::Stopped && pieces_have > 0 {
            let seeding_row = crate::db::own::TorrentRow {
                state: TorrentState::Seeding,
                meta_version: effective_version,
                ..row
            };
            self.restore_swarm(seeding_row).await?;
            self.db
                .update_torrent_state(&info_hash, TorrentState::Seeding)
                .await?;
        }
        Ok(())
    }

    /// Resolve a single torrent file against managed_files by:
    /// 1. Exact BEP 52 v2 Merkle root (O(1) indexed),
    /// 2. Exact file size (complete or sparse swiss-cheese),
    /// 3. Optional non-exact-size hash-indexed scan (`allow_size_range = true` on
    ///    `add_torrent` / `attach_paths`, false on bulk inactive checks).
    async fn resolve_managed_candidate(
        &self,
        proof: &Arc<CandidateProof>,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        hinted: Option<(&crate::db::own::hints::SeedCandidates, &str)>,
        allow_size_range: bool,
    ) -> Result<Option<(i64, String, MatchOutcome)>> {
        // 1. Exact BEP 52 v2 Merkle root (O(1) lookup, filename-independent).
        if let Some(root) = proof.v2_root(file_index) {
            let by_root = self.db.find_managed_files_by_v2_root(&root).await?;
            if !by_root.is_empty() {
                let ordered: Vec<&(i64, String)> = by_root.iter().collect();
                if let Some(((id, path), outcome)) = proof
                    .select_candidate_with_outcome(
                        file_index,
                        file_offset,
                        file_size,
                        &ordered,
                        false,
                    )
                    .await?
                    && outcome.is_complete()
                {
                    return Ok(Some((*id, path.clone(), outcome)));
                }
            }
        }

        // 2. Exact-size candidates (complete v1/v2 or sparse/preallocated swiss-cheese).
        let exact_candidates = self.db.find_managed_files_by_size(file_size).await?;
        let ordered: Vec<&(i64, String)> = match hinted {
            Some((h, path_in_torrent)) => h.ordered(path_in_torrent, &exact_candidates),
            None => exact_candidates.iter().collect(),
        };
        let mut best: Option<(i64, String, MatchOutcome)> = proof
            .select_candidate_with_outcome(file_index, file_offset, file_size, &ordered, false)
            .await?
            .map(|((id, path), outcome)| (*id, path.clone(), outcome));

        if best.as_ref().is_some_and(|(_, _, o)| o.is_complete()) {
            return Ok(best);
        }

        // 3. Non-exact-size candidates (truncated or boundary-modified files) via PieceIndex.
        if allow_size_range
            && let Some(min_size) = proof.min_verifiable_size(file_index, file_offset, file_size)
        {
            let max_size = max_partial_candidate_size(file_size, proof.piece_length());
            let ranged = self
                .db
                .find_managed_files_in_size_range(min_size, max_size)
                .await?;
            let non_exact: Vec<_> = ranged.into_iter().filter(|c| c.size != file_size).collect();
            if !non_exact.is_empty() {
                let target = IndexedTarget {
                    target_id: 0,
                    file_index,
                    file_offset,
                    file_size,
                    proof: Arc::clone(proof),
                };
                let index = PieceIndex::build(&[target]);
                let check_proof = Arc::clone(proof);
                let partial_best = tokio::task::spawn_blocking(move || {
                    let mut winner: Option<(i64, String, MatchOutcome)> = None;
                    for cand in non_exact {
                        let path = PathBuf::from(&cand.disk_path);
                        if index
                            .match_candidate_sync(&path, cand.size, cand.v2_pieces_root.as_deref())
                            .is_empty()
                        {
                            continue;
                        }
                        let outcome =
                            check_proof.verify_path_sync(file_index, file_offset, file_size, &path);
                        let Some(rank) = outcome.rank() else {
                            continue;
                        };
                        let replace = winner
                            .as_ref()
                            .and_then(|(_, _, prev)| prev.rank())
                            .is_none_or(|prev_rank| rank > prev_rank);
                        if replace {
                            winner = Some((cand.file_id, cand.disk_path, outcome));
                        }
                    }
                    winner
                })
                .await?;
                if let Some((id, path, outcome)) = partial_best {
                    let replace = best
                        .as_ref()
                        .and_then(|(_, _, prev)| prev.rank())
                        .is_none_or(|prev_rank| outcome.rank().is_some_and(|r| r > prev_rank));
                    if replace {
                        best = Some((id, path, outcome));
                    }
                }
            }
        }

        if best.is_some() {
            return Ok(best);
        }

        // 4. Hinted unverifiable fallback (tiny multi-file v1 entry sharing a boundary piece).
        if let Some((h, _)) = hinted {
            let hinted_only: Vec<&(i64, String)> =
                ordered.into_iter().filter(|c| h.is_hinted(c)).collect();
            if let Some(((id, path), outcome)) = proof
                .select_candidate_with_outcome(
                    file_index,
                    file_offset,
                    file_size,
                    &hinted_only,
                    true,
                )
                .await?
            {
                return Ok(Some((*id, path.clone(), outcome)));
            }
        }

        Ok(None)
    }

    /// Batch non-exact-size matching across all incomplete/unresolved targets of a
    /// single torrent using ONE `PieceIndex` and ONE scan over managed candidates,
    /// avoiding N×M re-reads when adding or attaching multi-file torrents.
    async fn resolve_non_exact_batch(
        &self,
        proof: &Arc<CandidateProof>,
        targets: &[(i32, i64, i64)],
    ) -> Result<HashMap<i32, (i64, String, MatchOutcome)>> {
        let mut indexed = Vec::new();
        let mut specs = Vec::new();
        let mut global_min = i64::MAX;
        let mut global_max = 0i64;

        for &(file_index, file_offset, file_size) in targets {
            let Some(min_size) = proof.min_verifiable_size(file_index, file_offset, file_size)
            else {
                continue;
            };
            let max_size = max_partial_candidate_size(file_size, proof.piece_length());
            global_min = global_min.min(min_size);
            global_max = global_max.max(max_size);
            let target_id = specs.len();
            indexed.push(IndexedTarget {
                target_id,
                file_index,
                file_offset,
                file_size,
                proof: Arc::clone(proof),
            });
            specs.push((file_index, file_offset, file_size));
        }
        if indexed.is_empty() || global_min > global_max {
            return Ok(HashMap::new());
        }

        let ranged = self
            .db
            .find_managed_files_in_size_range(global_min, global_max)
            .await?;
        if ranged.is_empty() {
            return Ok(HashMap::new());
        }

        let index = PieceIndex::build(&indexed);
        if index.is_empty() {
            return Ok(HashMap::new());
        }
        let check_proof = Arc::clone(proof);
        log::debug!(
            "ingest non_exact targets={} candidates={}",
            indexed.len(),
            ranged.len()
        );
        let matching = tokio::task::spawn_blocking(move || {
            let mut winners: HashMap<i32, (i64, String, MatchOutcome)> = HashMap::new();
            for cand in ranged {
                let path = PathBuf::from(&cand.disk_path);
                let hits =
                    index.match_candidate_sync(&path, cand.size, cand.v2_pieces_root.as_deref());
                for target_id in hits {
                    let (file_index, file_offset, file_size) = specs[target_id];
                    if cand.size == file_size {
                        continue;
                    }
                    let outcome =
                        check_proof.verify_path_sync(file_index, file_offset, file_size, &path);
                    let Some(rank) = outcome.rank() else {
                        continue;
                    };
                    let replace = winners
                        .get(&file_index)
                        .and_then(|(_, _, prev)| prev.rank())
                        .is_none_or(|prev_rank| rank > prev_rank);
                    if replace {
                        winners.insert(file_index, (cand.file_id, cand.disk_path.clone(), outcome));
                    }
                }
            }
            winners
        });
        let matches = crate::storage::scan::observe_ingest("matching.non_exact", matching).await?;
        Ok(matches)
    }

    /// Reconcile memberships for all torrents:
    /// 1. Bulk-create memberships where disk_path already matches a file_location.
    /// 2. For remaining unresolved torrent files, verify candidates by piece hash
    ///    or BEP 52 Merkle proof, preferring complete over partial matches.
    pub async fn reconcile_memberships(&self) -> Result<u64> {
        // Fast path: bulk insert for torrent_files with a known disk_path
        let mut created = self.db.reconcile_memberships_by_disk_path().await?;

        // Slow path: verify unresolved files by piece hash or v2 root
        let unresolved = self.db.find_unresolved_torrent_files().await?;
        if unresolved.is_empty() {
            return Ok(created);
        }

        info!(
            "verifying {} unresolved torrent file candidate(s) by content hash",
            unresolved.len()
        );

        let mut proofs: HashMap<Vec<u8>, Arc<CandidateProof>> = HashMap::new();
        let mut file_sizes: HashMap<Vec<u8>, HashMap<i32, i64>> = HashMap::new();
        let mut best_by_entry: HashMap<
            (Vec<u8>, i32),
            (&crate::db::own::UnresolvedTorrentFile, MatchOutcome),
        > = HashMap::new();

        for u in &unresolved {
            let Ok(hash_arr): Result<[u8; 20], _> = u.info_hash.as_slice().try_into() else {
                continue;
            };
            let sizes = match file_sizes.entry(u.info_hash.clone()) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let Ok(rows) = self.db.get_torrent_file_sizes(&u.info_hash).await else {
                        continue;
                    };
                    e.insert(rows.into_iter().collect())
                }
            };
            let Some(&size) = sizes.get(&u.file_index) else {
                continue;
            };
            let proof = match proofs.entry(u.info_hash.clone()) {
                std::collections::hash_map::Entry::Occupied(e) => Arc::clone(e.get()),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let row = self.db.get_torrent_info(&hash_arr).await.ok().flatten();
                    if u.meta_version == TorrentVersion::Hybrid {
                        let Some(ref r) = row else {
                            continue;
                        };
                        if self
                            .validate_restored_hybrid(
                                hash_arr,
                                r.info_dict.as_deref(),
                                r.info_hash_v2.as_deref(),
                                r.piece_length,
                            )
                            .await
                            .is_err()
                        {
                            continue;
                        }
                    }
                    let info_dict = row.and_then(|t| t.info_dict);
                    let total_size: i64 = sizes.values().copied().sum();
                    let Ok(p) = self
                        .candidate_proof_for_stored(
                            &hash_arr,
                            u.meta_version,
                            u.piece_length,
                            total_size,
                            info_dict.as_deref(),
                        )
                        .await
                    else {
                        continue;
                    };
                    Arc::clone(e.insert(p))
                }
            };

            if proof.is_synthetic(u.file_index) {
                continue;
            }

            let disk_path = PathBuf::from(&u.disk_path);
            let file_index = u.file_index;
            let file_offset = u.file_offset;
            let outcome = tokio::task::spawn_blocking(move || {
                proof.verify_path_sync(file_index, file_offset, size, &disk_path)
            })
            .await;

            if let Ok(outcome) = outcome
                && let Some(rank) = outcome.rank()
            {
                let key = (u.info_hash.clone(), u.file_index);
                let replace = best_by_entry
                    .get(&key)
                    .and_then(|(_, prev)| prev.rank())
                    .is_none_or(|prev_rank| rank > prev_rank);
                if replace {
                    best_by_entry.insert(key, (u, outcome));
                }
            } else {
                debug!(
                    "content proof did not verify file_id={} candidate for {}:{}",
                    u.file_id,
                    hex::encode(&u.info_hash),
                    u.file_index
                );
            }
        }

        for ((_, _), (u, _outcome)) in best_by_entry {
            let Some(actual_id) = self.refresh_candidate_for_reconcile(&u.disk_path).await? else {
                continue;
            };
            self.db
                .update_torrent_file_disk_path(&u.info_hash, u.file_index, &u.disk_path)
                .await?;
            self.db
                .insert_torrent_membership(
                    actual_id,
                    &u.info_hash,
                    u.file_index,
                    &u.path_in_torrent,
                )
                .await?;
            created += 1;
            debug!(
                "verified and linked file_id={} to torrent file {}:{}",
                actual_id,
                hex::encode(&u.info_hash),
                u.file_index
            );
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
        row: crate::db::own::TorrentRow,
    ) -> Result<bool> {
        let piece_length = row.piece_length;
        let meta_version = row.meta_version;
        let info_dict = &row.info_dict;
        let validated_hybrid = if meta_version == TorrentVersion::Hybrid {
            self.validate_restored_hybrid(
                info_hash,
                info_dict.as_deref(),
                row.info_hash_v2.as_deref(),
                piece_length,
            )
            .await?
        } else {
            None
        };
        let effective_version =
            if meta_version == TorrentVersion::Hybrid && validated_hybrid.is_none() {
                TorrentVersion::V1Only
            } else {
                meta_version
            };
        // Get torrent file list from DB
        let db_file_layout = self
            .db
            .get_torrent_layout(&info_hash, effective_version, piece_length)
            .await?;
        let total_size: i64 = db_file_layout.files.iter().map(|f| f.size).sum();
        let proof = self
            .candidate_proof_for_stored(
                &info_hash,
                meta_version,
                piece_length,
                total_size,
                info_dict.as_deref(),
            )
            .await?;

        // Try to resolve unresolved files via content-verified managed_files lookup
        let mut any_resolved = false;
        for f in db_file_layout.files.iter() {
            if f.is_padding || proof.is_synthetic(f.file_index) {
                continue;
            }
            // Skip files that already have a valid disk path
            if !f.disk_path.as_os_str().is_empty() && tokio::fs::try_exists(&f.disk_path).await? {
                any_resolved = true;
                continue;
            }

            if let Some((_file_id, disk_path, _outcome)) = self
                .resolve_managed_candidate(
                    &proof,
                    f.file_index,
                    f.offset_in_torrent,
                    f.size,
                    None,
                    false,
                )
                .await?
                && let Some(actual_id) = self.refresh_candidate_identity(&disk_path).await?
            {
                info!(
                    "resolved torrent file index {} (size={}) → {} (file_id={})",
                    f.file_index, f.size, disk_path, actual_id
                );
                self.db
                    .update_torrent_file_disk_path(&info_hash, f.file_index, &disk_path)
                    .await?;
                let path_in_torrent = self
                    .db
                    .get_torrent_file_path(&info_hash, f.file_index)
                    .await?;
                self.db
                    .insert_torrent_membership(
                        actual_id,
                        &info_hash,
                        f.file_index,
                        &path_in_torrent,
                    )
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
            .get_torrent_layout(&info_hash, effective_version, piece_length)
            .await?;

        // Use a dummy progress channel (no client listening) — drop receiver immediately
        // so sends fail fast instead of blocking on a full buffer.
        let (progress_tx, _) = mpsc::channel(1);

        self.db
            .update_torrent_state(&info_hash, TorrentState::Verifying)
            .await?;

        let pieces_have = if let Some((_, meta)) = validated_hybrid {
            let Verification::Hybrid { hashes, v2 } = &meta.verification else {
                return Err(CatalogError::conflict("expected hybrid metainfo").into());
            };
            self.verify_pieces_v2(
                &layout,
                &VerificationPlan::from_metainfo(v2),
                Some(hashes),
                &progress_tx,
            )
            .await
            .context("hybrid piece verification failed")?
        } else if effective_version == TorrentVersion::Merkle {
            self.verify_merkle(&layout, info_dict.as_deref(), piece_length)
                .await?
        } else if effective_version == TorrentVersion::V2Only {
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
                    .update_torrent_state(&info_hash, TorrentState::Registered)
                    .await?;
                return Ok(false);
            }
            self.verify_stored_pieces(&layout, piece_length, meta_version, &expected, &progress_tx)
                .await
                .context("piece verification failed")?
        };

        if pieces_have > 0 {
            self.db
                .update_torrent_state(&info_hash, TorrentState::Seeding)
                .await?;
            let seeding_row = crate::db::own::TorrentRow {
                meta_version: effective_version,
                ..row
            };
            self.restore_swarm(seeding_row).await?;
            Ok(true)
        } else {
            // Back to registered
            self.db
                .update_torrent_state(&info_hash, TorrentState::Registered)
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
        let scan = self.directory_scan();
        let (dummy_tx, _) = mpsc::channel::<ScanProgress>(1);
        let scan_result = scan.scan_directories(paths, false, &dummy_tx).await?;
        info!(
            "attach scan: {} found, {} registered, {} skipped",
            scan_result.files_found, scan_result.files_registered, scan_result.files_skipped
        );
        if !scan_result.edited_paths.is_empty() {
            let topics = self
                .db
                .invalidate_edited_paths(&scan_result.edited_paths)
                .await?;
            if !topics.is_empty() {
                self.sync_invalidated_swarms(&topics).await;
            }
        }

        // Validate stored hybrid identity and layout BEFORE stopping the active swarm,
        // resetting credit, or modifying any file bindings.
        let validated_hybrid = if torrent_info.meta_version == TorrentVersion::Hybrid {
            self.validate_restored_hybrid(
                *info_hash,
                torrent_info.info_dict.as_deref(),
                torrent_info.info_hash_v2.as_deref(),
                torrent_info.piece_length,
            )
            .await?
        } else {
            None
        };
        let effective_version =
            if torrent_info.meta_version == TorrentVersion::Hybrid && validated_hybrid.is_none() {
                TorrentVersion::V1Only
            } else {
                torrent_info.meta_version
            };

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
        let total_size: i64 = db_file_layout.files.iter().map(|f| f.size).sum();
        let proof = self
            .candidate_proof_for_stored(
                info_hash,
                torrent_info.meta_version,
                torrent_info.piece_length,
                total_size,
                torrent_info.info_dict.as_deref(),
            )
            .await?;

        let mut exact_matches: HashMap<i32, (i64, String, MatchOutcome)> = HashMap::new();
        let mut needs_range: Vec<(i32, i64, i64)> = Vec::new();
        let mut eligible_indices: Vec<i32> = Vec::new();

        for f in db_file_layout.files.iter() {
            if f.is_padding || proof.is_synthetic(f.file_index) {
                continue;
            }
            if self
                .db
                .is_torrent_file_paused(info_hash, f.file_index)
                .await?
            {
                continue;
            }
            eligible_indices.push(f.file_index);
            let matched = self
                .resolve_managed_candidate(
                    &proof,
                    f.file_index,
                    f.offset_in_torrent,
                    f.size,
                    None,
                    false,
                )
                .await?;
            let is_complete = matched.as_ref().is_some_and(|(_, _, o)| o.is_complete());
            if let Some(m) = matched {
                exact_matches.insert(f.file_index, m);
            }
            if !is_complete {
                needs_range.push((f.file_index, f.offset_in_torrent, f.size));
            }
        }

        if !needs_range.is_empty() {
            let ranged = self.resolve_non_exact_batch(&proof, &needs_range).await?;
            for (file_index, cand) in ranged {
                let replace = exact_matches
                    .get(&file_index)
                    .and_then(|(_, _, prev)| prev.rank())
                    .is_none_or(|prev_rank| cand.2.rank().is_some_and(|r| r > prev_rank));
                if replace {
                    exact_matches.insert(file_index, cand);
                }
            }
        }

        let mut files_resolved = 0u32;
        for file_index in eligible_indices {
            if let Some((_file_id, disk_path, _outcome)) = exact_matches.remove(&file_index)
                && let Some(actual_id) = self.refresh_candidate_identity(&disk_path).await?
            {
                let path_in_torrent = self.db.get_torrent_file_path(info_hash, file_index).await?;
                self.db
                    .replace_torrent_file_binding(
                        info_hash,
                        file_index,
                        actual_id,
                        &disk_path,
                        &path_in_torrent,
                    )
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
        self.db
            .update_torrent_state(info_hash, TorrentState::Verifying)
            .await?;

        let (pieces_have, total_pieces) = if files_resolved == 0 {
            (0u32, 0u32)
        } else if let Some((_, meta)) = validated_hybrid {
            let Verification::Hybrid { hashes, v2 } = &meta.verification else {
                return Err(CatalogError::conflict("expected hybrid metainfo").into());
            };
            let plan = VerificationPlan::from_metainfo(v2);
            let tp = hashes.len() as u32;
            let ph = self
                .verify_pieces_v2(&layout, &plan, Some(hashes), &progress_tx)
                .await
                .context("hybrid piece verification failed")?;
            (ph, tp)
        } else if effective_version == TorrentVersion::Merkle {
            (
                self.verify_merkle(
                    &layout,
                    torrent_info.info_dict.as_deref(),
                    torrent_info.piece_length,
                )
                .await?,
                layout.total_pieces,
            )
        } else if effective_version == TorrentVersion::V2Only {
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
            self.db
                .update_torrent_state(info_hash, TorrentState::Seeding)
                .await?;
            let seeding_row = crate::db::own::TorrentRow {
                meta_version: effective_version,
                ..torrent_info
            };
            self.restore_swarm(seeding_row).await?;
            "seeding"
        } else {
            self.db
                .update_torrent_state(info_hash, TorrentState::Registered)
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
                let view = Arc::new(SeedView::measured(layout, available)?);
                Ok((
                    view,
                    DetachResult {
                        files_detached,
                        pieces_have,
                        pieces_total,
                        state: state.to_string(),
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
                swarm.publish(view).await;
            }
            if result.pieces_have == 0
                && let Some(swarm) = self.active_swarms.remove(&hash)
            {
                closed.push(swarm.cancel());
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
        data_directory: Option<&str>,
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

        self.register_metainfo(
            meta,
            Some(&raw_torrent_bytes),
            data_directory,
            Some(progress_tx),
        )
        .await
    }

    /// Register an already-authenticated `Metainfo` (from `.torrent` upload or
    /// resolved magnet metadata), match files against `managed_files` (and
    /// optional `data_directory`), verify local pieces, and promote to seeding
    /// if any pieces verify. Unmatched files remain inactive for selective download.
    pub async fn register_metainfo(
        &mut self,
        meta: Metainfo,
        raw_torrent_bytes: Option<&[u8]>,
        data_directory: Option<&str>,
        progress_tx: Option<mpsc::Sender<AddTorrentProgress>>,
    ) -> Result<AddTorrentResult> {
        let progress_tx = match progress_tx {
            Some(tx) => tx,
            None => mpsc::channel(1).0,
        };
        if self.active_swarms.contains_key(&meta.info_hash) {
            return Err(CatalogError::conflict("torrent already seeding").into());
        }

        if let Some(raw_bytes) = raw_torrent_bytes {
            let discovery =
                crate::bep::bep_0027::Discovery::try_from(meta.info_dict_bytes.as_slice())?;
            self.routes.bootstrap(raw_bytes, discovery).await?;
        }
        self.admission().publish(&meta, None).await?;
        self.match_registered(meta, data_directory, progress_tx)
            .await
    }

    pub(super) async fn match_registered(
        &mut self,
        meta: Metainfo,
        data_directory: Option<&str>,
        progress_tx: mpsc::Sender<AddTorrentProgress>,
    ) -> Result<AddTorrentResult> {
        if self.active_swarms.contains_key(&meta.info_hash) {
            return Err(CatalogError::conflict("torrent already seeding").into());
        }
        let version = meta.version();
        let info_hash_hex = hex::encode(meta.info_hash);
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

        let hinted = self.db.seed_candidates(&meta.info_hash).await?;

        // Resolve each torrent file to a disk path via content-addressed lookup.
        let data_dir = data_directory.map(PathBuf::from);

        let proof = Self::candidate_proof_for_metainfo(&meta);
        let mut exact_matches: HashMap<i32, (i64, String, MatchOutcome)> = HashMap::new();
        let mut needs_range: Vec<(i32, i64, i64)> = Vec::new();
        let mut file_offsets: Vec<i64> = Vec::with_capacity(meta.file_metas.len());
        let mut running_offset = 0i64;
        for fm in &meta.file_metas {
            let current_offset = running_offset;
            running_offset += fm.size;
            file_offsets.push(current_offset);
            if fm.is_padding() || fm.is_symlink() {
                continue;
            }
            let matched = self
                .resolve_managed_candidate(
                    &proof,
                    fm.file_index,
                    current_offset,
                    fm.size,
                    Some((&hinted, &fm.path)),
                    false,
                )
                .await?;
            let is_complete = matched.as_ref().is_some_and(|(_, _, o)| o.is_complete());
            if let Some(m) = matched {
                exact_matches.insert(fm.file_index, m);
            }
            if !is_complete {
                needs_range.push((fm.file_index, current_offset, fm.size));
            }
        }
        if !needs_range.is_empty() {
            let ranged = self.resolve_non_exact_batch(&proof, &needs_range).await?;
            for (file_index, cand) in ranged {
                let replace = exact_matches
                    .get(&file_index)
                    .and_then(|(_, _, prev)| prev.rank())
                    .is_none_or(|prev_rank| cand.2.rank().is_some_and(|r| r > prev_rank));
                if replace {
                    exact_matches.insert(file_index, cand);
                }
            }
        }

        let mut torrent_files = Vec::new();
        let mut memberships: Vec<(i32, i64, String)> = Vec::new();
        let mut provisional_merkle_indices: Vec<i32> = Vec::new();

        for (fm, &current_offset) in meta.file_metas.iter().zip(file_offsets.iter()) {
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

            let matched = exact_matches.remove(&fm.file_index);

            // If no complete managed match was found and an explicit data_directory
            // was supplied, inspect the explicit path and prefer it whenever it
            // outranks a managed partial match (or when nothing managed matched).
            let explicit_fallback = if !matched.as_ref().is_some_and(|(_, _, o)| o.is_complete())
                && let Some(ref dd) = data_dir
            {
                let fallback_nested = dd.join(&meta.name).join(&fm.path);
                let fallback_flat = dd.join(&fm.path);
                let fallback = if fallback_nested.exists() {
                    fallback_nested
                } else {
                    fallback_flat
                };
                if let Ok(fallback) = tokio::fs::canonicalize(&fallback).await {
                    let check_proof = Arc::clone(&proof);
                    let check_path = fallback.clone();
                    let file_index = fm.file_index;
                    let file_size = fm.size;
                    let outcome = tokio::task::spawn_blocking(move || {
                        check_proof.verify_path_sync(
                            file_index,
                            current_offset,
                            file_size,
                            &check_path,
                        )
                    })
                    .await?;
                    let allow_fallback =
                        if outcome == crate::storage::resolve::MatchOutcome::Mismatch {
                            matches!(meta.verification, Verification::Merkle(_))
                                && tokio::fs::symlink_metadata(&fallback)
                                    .await
                                    .is_ok_and(|m| m.is_file() && m.len() as i64 <= fm.size)
                        } else {
                            true
                        };
                    if allow_fallback {
                        Some((fallback, outcome))
                    } else {
                        warn!(
                            "rejected data_directory fallback {:?} for {:?}: content verification failed",
                            fallback, fm.path
                        );
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };

            let prefer_explicit = match (&matched, &explicit_fallback) {
                (None, Some(_)) => true,
                (Some((_, _, managed_outcome)), Some((_, explicit_outcome))) => {
                    match (managed_outcome.rank(), explicit_outcome.rank()) {
                        (Some(m), Some(e)) => e > m,
                        (None, Some(_)) => true,
                        _ => false,
                    }
                }
                _ => false,
            };

            let resolved_path = if prefer_explicit {
                let (fallback, explicit_outcome) = explicit_fallback.expect("checked above");
                let fallback_path = fallback.to_string_lossy().into_owned();
                info!(
                    "resolved torrent file {:?} via data_directory fallback → {:?}",
                    fm.path, fallback
                );
                match self.file_store.register_file(&fallback).await {
                    Ok(RegisterResult::Registered(file_id))
                    | Ok(RegisterResult::AlreadyKnown(file_id)) => {
                        if explicit_outcome == crate::storage::resolve::MatchOutcome::Mismatch {
                            provisional_merkle_indices.push(fm.file_index);
                        }
                        memberships.push((fm.file_index, file_id, fm.path.clone()));
                        if self.db.is_managed_file_paused(file_id).await? {
                            info!(
                                "skipping paused file {:?} (file_id={}) during data_directory fallback",
                                fallback, file_id
                            );
                            String::new()
                        } else {
                            fallback_path
                        }
                    }
                    Err(e) => {
                        warn!("failed to register fallback file {:?}: {e}", fallback);
                        String::new()
                    }
                }
            } else if let Some((_file_id, disk_path, outcome)) = matched {
                match self.refresh_candidate_identity(&disk_path).await {
                    Ok(Some(actual_id)) => {
                        info!(
                            "resolved torrent file {:?} ({:?}, size={}) → {} (file_id={})",
                            fm.path, outcome, fm.size, disk_path, actual_id
                        );
                        memberships.push((fm.file_index, actual_id, fm.path.clone()));
                        disk_path
                    }
                    Ok(None) => String::new(),
                    Err(e) => {
                        warn!("failed to refresh matched file {disk_path}: {e}");
                        String::new()
                    }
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

        // The layout and verification material were committed together. Do not
        // overwrite a binding created while this manifest waited for matching.
        for file in &torrent_files {
            if !file.disk_path.is_empty() {
                self.db
                    .update_torrent_file_disk_path(
                        &meta.info_hash,
                        file.file_index,
                        &file.disk_path,
                    )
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
            .update_torrent_state(&meta.info_hash, TorrentState::Verifying)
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
                    let verified = self
                        .verify_merkle(&layout, Some(&meta.info_dict_bytes), meta.piece_length)
                        .await?;
                    if verified == 0 {
                        for file_index in &provisional_merkle_indices {
                            self.db
                                .clear_provisional_torrent_file_binding(
                                    &meta.info_hash,
                                    *file_index,
                                )
                                .await?;
                        }
                    }
                    verified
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

        let name = meta.name.clone();
        let state = if pieces_have > 0 {
            self.db
                .update_torrent_state(&meta.info_hash, TorrentState::Seeding)
                .await?;

            self.start_swarm(SeedSource::from(meta)).await?;
            "seeding"
        } else {
            self.db
                .update_torrent_state(&meta.info_hash, TorrentState::Registered)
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
        let evidence = merkle::Reported::new(
            merkle::PieceHashes::new(expected_hashes),
            progress_tx.clone(),
            500,
        );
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
                    evidence
                        .report(piece_idx, have, total, &layout.info_hash)
                        .await;
                    continue;
                }
            };

            if evidence.matches(piece_idx, &data) {
                have += 1;
                verified_indices.push(piece_idx as i32);
            } else {
                warn!(
                    "piece {piece_idx} hash mismatch for {}",
                    hex::encode(layout.info_hash)
                );
            }

            evidence
                .report(piece_idx, have, total, &layout.info_hash)
                .await;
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
            let count = verification.num_pieces();
            if let Some(hashes) = hybrid {
                let evidence = merkle::Reported::new(
                    merkle::HybridPieces::new(&verification, hashes, global_piece_offset),
                    progress_tx.clone(),
                    500,
                );
                verify_v2_file(
                    layout,
                    &evidence,
                    file_index,
                    global_piece_offset,
                    count,
                    total_pieces,
                    &mut have,
                    &mut verified_indices,
                )
                .await;
            } else {
                let evidence = merkle::Reported::new(
                    merkle::V2Pieces::new(&verification),
                    progress_tx.clone(),
                    500,
                );
                verify_v2_file(
                    layout,
                    &evidence,
                    file_index,
                    global_piece_offset,
                    count,
                    total_pieces,
                    &mut have,
                    &mut verified_indices,
                )
                .await;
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

    async fn restore_swarm(&mut self, row: crate::db::own::TorrentRow) -> Result<()> {
        let layers = if row.meta_version.has_v2() {
            self.load_piece_layers_for_torrent(&row.info_hash, row.piece_length)
                .await
        } else {
            PieceLayers::default()
        };
        self.start_swarm(SeedSource::restored(row, layers)?).await
    }

    async fn start_swarm(&mut self, source: SeedSource) -> Result<()> {
        let inventory = source.inventory(&self.db, &self.routes).await?;
        let (topic, active) = inventory
            .start(
                self.tracker_client.clone(),
                self.peer_id,
                self.listen_port,
                Serving::requested(self.super_seed, self.http_seed),
                self.live.clone(),
            )
            .await;
        self.active_swarms.insert(topic, active);
        info!("seeding enabled: {}", hex::encode(topic));
        Ok(())
    }

    /// Start seeding a registered or stopped torrent that has at least one verified piece.
    pub async fn start_torrent(&mut self, info_hash: &[u8; 20]) -> Result<()> {
        if self.active_swarms.contains_key(info_hash) {
            return Err(CatalogError::conflict("torrent already actively seeding").into());
        }
        let row = self
            .db
            .get_torrent_info(info_hash)
            .await?
            .ok_or_else(|| CatalogError::not_found("torrent not found"))?;
        let Some(source) = self.prepare_restored_seed(*info_hash, row).await? else {
            return Err(CatalogError::conflict(
                "cannot start seeding: torrent has no verified pieces",
            )
            .into());
        };
        let (have, _) = self.db.count_have_pieces(info_hash).await?;
        if have == 0 {
            return Err(CatalogError::conflict(
                "cannot start seeding: torrent has no verified pieces",
            )
            .into());
        }
        let inventory = source.inventory(&self.db, &self.routes).await?;
        self.db
            .update_torrent_state(info_hash, TorrentState::Seeding)
            .await?;
        let (topic, active) = inventory
            .start(
                self.tracker_client.clone(),
                self.peer_id,
                self.listen_port,
                Serving::requested(self.super_seed, self.http_seed),
                self.live.clone(),
            )
            .await;
        self.active_swarms.insert(topic, active);
        info!("seeding enabled: {}", hex::encode(topic));
        info!("started seeding {}", hex::encode(info_hash));
        Ok(())
    }

    /// Stop seeding a torrent.
    pub async fn stop_torrent(&mut self, info_hash: &[u8; 20]) -> Result<()> {
        if let Some(swarm) = self.active_swarms.remove(info_hash) {
            self.routes.unregister(&swarm.cancel()).await;
            self.db
                .update_torrent_state(info_hash, TorrentState::Stopped)
                .await?;
            info!("stopped seeding {}", hex::encode(info_hash));
            Ok(())
        } else if self.db.get_torrent_info(info_hash).await?.is_none() {
            Err(CatalogError::not_found("torrent not found").into())
        } else {
            Err(CatalogError::conflict("torrent not actively seeding").into())
        }
    }

    /// Pause sharing a managed file across all torrents (content-level) without
    /// forgetting `file_locations` or `torrent_memberships`. Revokes only that
    /// file's pieces via BEP 54 and stops swarms that reach zero pieces.
    /// Returns the hex info_hashes of torrents whose seeding swarms stopped.
    pub async fn stop_file(&mut self, disk_path: &str) -> Result<Vec<String>> {
        let changes = self
            .db
            .pause_file_and_prepare(disk_path, |_, layout, indices, _| {
                let pieces_total = layout.total_pieces;
                let available = Bitfield::from_indices(pieces_total, &indices);
                let pieces_have = available.count_ones();
                let view = Arc::new(SeedView::measured(layout, available)?);
                Ok((view, pieces_have))
            })
            .await?;
        let mut closed = Vec::new();
        let mut stopped = Vec::new();
        for (hash, (view, pieces_have)) in changes.torrents {
            if let Some(swarm) = self.active_swarms.get(&hash) {
                swarm.publish(view).await;
            }
            if pieces_have == 0
                && let Some(swarm) = self.active_swarms.remove(&hash)
            {
                closed.push(swarm.cancel());
                stopped.push(hex::encode(hash));
            }
        }
        for route in closed {
            self.routes.unregister(&route).await;
        }
        Ok(stopped)
    }

    /// Compute verified piece indices for `layout` without mutating the database.
    /// When `scoped_pieces` is `Some(indices)`, only pieces in `indices` are
    /// hashed (used for v1, hybrid, and v2 resumes); `None` verifies the full
    /// torrent (used for BEP 30 Merkle where full leaves may be installed).
    async fn compute_verified_pieces_in_scope(
        &self,
        topic: &[u8; 20],
        row: &crate::db::own::TorrentRow,
        layout: &TorrentLayout,
        scoped_pieces: Option<&[i32]>,
    ) -> Result<(Vec<i32>, Option<Vec<[u8; 20]>>)> {
        if row.meta_version == TorrentVersion::Merkle {
            let (have, leaves) = self
                .compute_merkle_pieces(layout, row.info_dict.as_deref(), row.piece_length)
                .await?;
            return Ok((have.into_iter().map(|i| i as i32).collect(), leaves));
        }
        let scope_set: Option<std::collections::BTreeSet<i32>> =
            scoped_pieces.map(|s| s.iter().copied().collect());
        if scope_set.as_ref().is_some_and(|s| s.is_empty()) {
            return Ok((Vec::new(), None));
        }
        let (progress_tx, _) = mpsc::channel(1);
        if row.meta_version == TorrentVersion::V2Only {
            let plan = self.load_v2_verify_info(topic, row.piece_length).await?;
            let total_pieces = plan.piece_count();
            anyhow::ensure!(
                total_pieces == layout.total_pieces,
                "v2 piece layout mismatch"
            );
            let mut have = 0u32;
            let mut verified = Vec::new();
            for (file_index, global_piece_offset, verification) in plan.files() {
                if !verification.has_piece_hashes() {
                    continue;
                }
                let num_pieces = verification.num_pieces();
                if let Some(ref set) = scope_set {
                    let start = global_piece_offset as i32;
                    let end = (global_piece_offset + num_pieces) as i32;
                    if !(start..end).any(|idx| set.contains(&idx)) {
                        continue;
                    }
                }
                let evidence = merkle::Reported::new(
                    merkle::V2Pieces::new(&verification),
                    progress_tx.clone(),
                    500,
                );
                verify_v2_file(
                    layout,
                    &evidence,
                    file_index,
                    global_piece_offset,
                    num_pieces,
                    total_pieces,
                    &mut have,
                    &mut verified,
                )
                .await;
            }
            if let Some(ref set) = scope_set {
                verified.retain(|idx| set.contains(idx));
            }
            return Ok((verified, None));
        }
        let expected = self
            .db
            .wire_hashes(topic, row.meta_version, row.info_dict.as_deref())
            .await?
            .into_hashes();
        if expected.is_empty() {
            return Ok((Vec::new(), None));
        }
        if row.meta_version == TorrentVersion::Hybrid {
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
                .filter_map(|(r, file)| (!file.is_padding).then_some(r))
                .collect();
            if files
                .iter()
                .all(|(_, bytes, root)| *bytes == 0 || root.is_some())
            {
                let layers = PieceLayers::from_rows(
                    row.piece_length as u64,
                    self.db.get_all_piece_layers(&layout.info_hash).await?,
                );
                let plan = VerificationPlan::from_rows(row.piece_length as u64, files, layers);
                let total_pieces = plan.piece_count();
                anyhow::ensure!(
                    total_pieces == layout.total_pieces && expected.len() == total_pieces as usize,
                    "hybrid piece layout mismatch"
                );
                let mut have = 0u32;
                let mut verified = Vec::new();
                for (file_index, global_piece_offset, verification) in plan.files() {
                    if !verification.has_piece_hashes() {
                        continue;
                    }
                    let num_pieces = verification.num_pieces();
                    if let Some(ref set) = scope_set {
                        let start = global_piece_offset as i32;
                        let end = (global_piece_offset + num_pieces) as i32;
                        if !(start..end).any(|idx| set.contains(&idx)) {
                            continue;
                        }
                    }
                    let evidence = merkle::Reported::new(
                        merkle::HybridPieces::new(&verification, &expected, global_piece_offset),
                        progress_tx.clone(),
                        500,
                    );
                    verify_v2_file(
                        layout,
                        &evidence,
                        file_index,
                        global_piece_offset,
                        num_pieces,
                        total_pieces,
                        &mut have,
                        &mut verified,
                    )
                    .await;
                }
                if let Some(ref set) = scope_set {
                    verified.retain(|idx| set.contains(idx));
                }
                return Ok((verified, None));
            }
        }
        use sha1::Digest as _;
        let mut verified = Vec::new();
        match scope_set {
            Some(set) => {
                for piece_idx in set {
                    if let Some(expected_hash) = expected.get(piece_idx as usize)
                        && let Ok(data) = layout.read_piece(piece_idx as u32).await
                        && sha1::Sha1::digest(&data).as_slice() == expected_hash.as_slice()
                    {
                        verified.push(piece_idx);
                    }
                }
            }
            None => {
                for (piece_idx, expected_hash) in expected.iter().enumerate() {
                    if let Ok(data) = layout.read_piece(piece_idx as u32).await
                        && sha1::Sha1::digest(&data).as_slice() == expected_hash.as_slice()
                    {
                        verified.push(piece_idx as i32);
                    }
                }
            }
        }
        Ok((verified, None))
    }

    /// Refresh a candidate path's registered identity (processing any
    /// edited-path invalidations and rejecting refresh failures or paused
    /// content). Used by `reconcile_memberships` where `&self` is held.
    async fn refresh_candidate_for_reconcile(&self, disk_path: &str) -> Result<Option<i64>> {
        let (result, edited_paths) = match self
            .file_store
            .register_file_tracking(std::path::Path::new(disk_path))
            .await
        {
            Ok(res) => res,
            Err(e) => {
                warn!("candidate refresh failed for {disk_path}: {e}");
                return Ok(None);
            }
        };
        if !edited_paths.is_empty() {
            let _ = self.db.invalidate_edited_paths(&edited_paths).await?;
        }
        let actual_id = match result {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        if self.db.is_managed_file_paused(actual_id).await? {
            return Ok(None);
        }
        Ok(Some(actual_id))
    }

    /// Refresh a candidate path's registered identity, propagating any
    /// edited-path invalidations to live swarms and returning `Ok(None)` only
    /// when the content is paused (propagating registration I/O errors as `Err`).
    async fn refresh_candidate_identity(&mut self, disk_path: &str) -> Result<Option<i64>> {
        let (result, edited_paths) = self
            .file_store
            .register_file_tracking(std::path::Path::new(disk_path))
            .await
            .with_context(|| format!("candidate refresh failed for {disk_path}"))?;
        if !edited_paths.is_empty() {
            let topics = self.db.invalidate_edited_paths(&edited_paths).await?;
            if !topics.is_empty() {
                self.sync_invalidated_swarms(&topics).await;
            }
        }
        let actual_id = match result {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        if self.db.is_managed_file_paused(actual_id).await? {
            info!(
                "skipping paused file {:?} (file_id={}) during candidate resolution",
                disk_path, actual_id
            );
            return Ok(None);
        }
        Ok(Some(actual_id))
    }

    /// Resume sharing a previously paused managed file: hashes candidate
    /// locations outside any DB lock, verifies pieces and prepares replacement
    /// views in memory, commits `paused = 0` + restored paths + piece credit
    /// atomically in one `BEGIN IMMEDIATE` transaction (retrying once if a
    /// concurrent download updated a sibling binding), then publishes views.
    /// Returns the hex info_hashes of torrents that are now seeding.
    pub async fn resume_file(&mut self, disk_path: &str) -> Result<Vec<String>> {
        let mut attempts = 0u8;
        let (rows_by_topic, prepared) = loop {
            attempts += 1;
            let plan = self.db.plan_resume_file(disk_path).await?;
            let mut rows_by_topic = HashMap::new();
            let mut updates = Vec::new();

            for (&topic, restored_indices) in &plan.torrents {
                let Some(row) = self.db.get_torrent_info(&topic).await? else {
                    continue;
                };
                // Re-verify even when Stopped so a later Start sees accurate piece credit;
                // commit_resume_file preserves Stopped and Phase 1 skips swarm promotion.
                let mut layout = self
                    .db
                    .get_torrent_layout(&topic, row.meta_version, row.piece_length)
                    .await?;
                let snapshot_paths: Vec<(i32, String)> = layout
                    .files
                    .iter()
                    .map(|f| (f.file_index, f.disk_path.to_string_lossy().into_owned()))
                    .collect();
                let files = Arc::make_mut(&mut layout.files);
                for file in files.iter_mut() {
                    if restored_indices.contains(&file.file_index)
                        && file.disk_path.as_os_str().is_empty()
                    {
                        file.disk_path = PathBuf::from(&plan.verified_path);
                    }
                }

                // Scope re-verification to the restored file's piece ranges plus
                // any credited sibling whose stat metadata changed on disk.
                // Keep full re-verification for BEP 30 Merkle torrents.
                let scoped_pieces = if row.meta_version == TorrentVersion::Merkle {
                    None
                } else {
                    let existing_have: std::collections::BTreeSet<i32> = self
                        .db
                        .get_have_piece_indices(&topic)
                        .await?
                        .into_iter()
                        .collect();
                    let mut affected_files: std::collections::BTreeSet<i32> =
                        restored_indices.iter().copied().collect();
                    for file in layout.files.iter() {
                        if file.is_padding
                            || file.size == 0
                            || affected_files.contains(&file.file_index)
                            || file.disk_path.as_os_str().is_empty()
                        {
                            continue;
                        }
                        let first = (file.offset_in_torrent / row.piece_length) as i32;
                        let last =
                            ((file.offset_in_torrent + file.size - 1) / row.piece_length) as i32;
                        if !(first..=last).any(|idx| existing_have.contains(&idx)) {
                            continue;
                        }
                        if !self
                            .db
                            .location_stat_matches(
                                &topic,
                                file.file_index,
                                &file.disk_path.to_string_lossy(),
                            )
                            .await?
                        {
                            affected_files.insert(file.file_index);
                        }
                    }
                    let mut piece_set = std::collections::BTreeSet::new();
                    for file in layout.files.iter() {
                        if file.is_padding
                            || file.size == 0
                            || !affected_files.contains(&file.file_index)
                        {
                            continue;
                        }
                        let first = (file.offset_in_torrent / row.piece_length) as i32;
                        let last =
                            ((file.offset_in_torrent + file.size - 1) / row.piece_length) as i32;
                        for idx in first..=last {
                            piece_set.insert(idx);
                        }
                    }
                    Some(piece_set.into_iter().collect::<Vec<i32>>())
                };

                let (verified_pieces, merkle_leaves) = self
                    .compute_verified_pieces_in_scope(
                        &topic,
                        &row,
                        &layout,
                        scoped_pieces.as_deref(),
                    )
                    .await?;
                updates.push(crate::db::own::ResumeTorrentUpdate {
                    info_hash: topic,
                    snapshot_paths,
                    scoped_pieces,
                    verified_pieces,
                    merkle_leaves,
                });
                rows_by_topic.insert(topic, row);
            }

            match self
                .db
                .commit_resume_file(&plan, &updates, |layout, indices, state| {
                    let available = Bitfield::from_indices(layout.total_pieces, &indices);
                    let pieces_have = available.count_ones();
                    let view = Arc::new(SeedView::measured(layout, available)?);
                    Ok((view, pieces_have, state))
                })
                .await
            {
                Ok(prepared) => break (rows_by_topic, prepared),
                Err(e)
                    if attempts < 2
                        && e.to_string()
                            .contains("concurrent torrent layout change during resume") =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        };

        // Phase 1: apply all withdrawals and route cleanup before fallible promotions.
        let mut closed = Vec::new();
        let mut promotions = Vec::new();
        for (topic, (view, pieces_have, state)) in prepared {
            if state == TorrentState::Stopped {
                continue;
            }
            let Some(row) = rows_by_topic.get(&topic).cloned() else {
                continue;
            };
            if pieces_have == 0 {
                if let Some(swarm) = self.active_swarms.remove(&topic) {
                    swarm.publish(view).await;
                    closed.push(swarm.cancel());
                }
            } else {
                promotions.push((topic, row, view));
            }
        }
        for route in closed {
            self.routes.unregister(&route).await;
        }

        // Phase 2: publish live views and start inactive swarms independently so
        // one per-torrent restore failure never skips sibling committed torrents.
        let mut resumed = Vec::new();
        for (topic, row, view) in promotions {
            if let Some(swarm) = self.active_swarms.get(&topic) {
                if row.meta_version == TorrentVersion::Merkle {
                    if let Some(old) = self.active_swarms.remove(&topic) {
                        self.routes.unregister(&old.cancel()).await;
                    }
                    if let Err(e) = self.restore_swarm(row).await {
                        warn!(
                            "resume_file: failed to refresh Merkle swarm {}: {e}",
                            hex::encode(topic)
                        );
                        continue;
                    }
                } else {
                    swarm.publish(view).await;
                }
            } else {
                let seeding_row = crate::db::own::TorrentRow {
                    state: TorrentState::Seeding,
                    ..row
                };
                if let Err(e) = self.restore_swarm(seeding_row).await {
                    warn!(
                        "resume_file: failed to start swarm {}: {e}",
                        hex::encode(topic)
                    );
                    continue;
                }
                if let Err(e) = self
                    .db
                    .update_torrent_state(&topic, TorrentState::Seeding)
                    .await
                {
                    warn!(
                        "resume_file: failed to persist seeding state for {}: {e}",
                        hex::encode(topic)
                    );
                }
            }
            resumed.push(hex::encode(topic));
        }
        Ok(resumed)
    }

    /// Remove a single file from the catalog by exact disk path: detaches it
    /// cleanly across all torrents (forgetting its location/orphaned managed_file
    /// and revoking its pieces, while keeping surviving multi-file torrents alive).
    /// Returns the hex info_hashes of torrents whose seeding swarms stopped.
    pub async fn remove_file(&mut self, disk_path: &str) -> Result<Vec<String>> {
        let (existed, changes) = self
            .db
            .unregister_and_prepare(
                crate::db::own::UnregisterTarget::ExactPath(disk_path),
                |_, layout, indices, _| {
                    let pieces_total = layout.total_pieces;
                    let available = Bitfield::from_indices(pieces_total, &indices);
                    let pieces_have = available.count_ones();
                    let view = Arc::new(SeedView::measured(layout, available)?);
                    Ok((view, pieces_have))
                },
            )
            .await?;
        if !existed {
            bail!("no managed file found at path: {disk_path}");
        }
        let mut closed = Vec::new();
        let mut stopped = Vec::new();
        for (hash, (view, pieces_have)) in changes.torrents {
            if let Some(swarm) = self.active_swarms.get(&hash) {
                swarm.publish(view).await;
            }
            if pieces_have == 0
                && let Some(swarm) = self.active_swarms.remove(&hash)
            {
                closed.push(swarm.cancel());
                stopped.push(hex::encode(hash));
            }
        }
        for route in closed {
            self.routes.unregister(&route).await;
        }
        Ok(stopped)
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

        if torrent_info.state != TorrentState::Seeding {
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
        let registered = if all_verified {
            match self.file_store.register_file(&target).await {
                Ok(result) => {
                    let file_id = match result {
                        crate::storage::file_store::RegisterResult::Registered(id) => id,
                        crate::storage::file_store::RegisterResult::AlreadyKnown(id) => id,
                    };
                    info!(
                        "fill_file: registered {} (file_id={})",
                        target_path, file_id
                    );
                    Some(file_id)
                }
                Err(e) => {
                    warn!("fill_file: failed to register {}: {e}", target_path);
                    None
                }
            }
        } else {
            None
        };

        info!(
            "fill_file: checked={}, filled={}, already_ok={}, failed={}, registered={}",
            pieces_checked,
            pieces_filled,
            pieces_verified,
            pieces_failed,
            registered.is_some()
        );

        Ok(FillFileResult {
            pieces_checked,
            pieces_filled,
            pieces_already_ok: pieces_verified,
            pieces_failed,
            registered,
        })
    }
}

#[derive(Debug)]
pub struct FillFileResult {
    pub pieces_checked: u32,
    pub pieces_filled: u32,
    pub pieces_already_ok: u32,
    pub pieces_failed: u32,
    pub registered: Option<i64>,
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
    mod boundary;
    mod edits;
    mod upload;
    use super::*;
    use sha1::{Digest, Sha1};
    use std::io::Write;
    use tempfile::TempDir;

    /// Build a SeedCatalog backed by an in-memory DB (no real networking).
    async fn test_catalog() -> SeedCatalog {
        let db = OwnDb::connect_in_memory().await.unwrap();
        let routes = SwarmRoutes::default();
        SeedCatalog::new(
            db,
            routes,
            [0u8; 20],
            std::num::NonZeroU16::new(0),
            Arc::new(TrackerClient::new()),
        )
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
            let mut coord = test_catalog().await;
            let (tx, _progress) = mpsc::channel(32);
            let alias = directory.join("nested");
            std::fs::create_dir(&alias)?;
            let source = alias.join("..");
            let added = coord
                .add_torrent(&path("bundle.torrent"), Some(source.to_str().unwrap()), tx)
                .await?;
            assert_eq!(added.pieces_have, 2);
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let remote = TcpStream::connect(listener.local_addr()?).await?;
            let (socket, addr) = listener.accept().await?;
            let incoming = crate::swarm::inbound::IncomingPeer::new(
                crate::swarm::transport::PeerStream::Left(socket),
                addr,
                [7; 20],
                crate::bep::bep_0004::PeerProtocol::negotiated(Capabilities::BASE, false),
                Handshake::new(hash, [8; 20]),
            );
            coord.active_swarms[&hash].admit(incoming).await?;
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
            let mut coord = test_catalog().await;
            let db = coord.db.clone();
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
                    .add_torrent(
                        &path("seed.torrent"),
                        Some(root.to_str().unwrap()),
                        progress,
                    )
                    .await?;
                views.push(coord.active_swarms[&hash].subscribe());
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

        let mut coord = test_catalog().await;
        let (tx, _rx) = mpsc::channel(32);
        let added = coord
            .add_torrent(
                path.to_str().unwrap(),
                Some(tmp.path().to_str().unwrap()),
                tx,
            )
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
        coord
            .db
            .update_torrent_state(&hash, TorrentState::Registered)
            .await?;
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
            let mut coord = test_catalog().await;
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
            db.update_torrent_state(&hash, TorrentState::Seeding)
                .await?;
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
        let mut coord = test_catalog().await;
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
        let mut coord = test_catalog().await;
        let (tx, _rx) = mpsc::channel(32);
        let added = coord
            .add_torrent(
                path.to_str().unwrap(),
                Some(tmp.path().to_str().unwrap()),
                tx,
            )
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
        let coord = test_catalog().await;
        let db = &coord.db;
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
        db.update_torrent_state(&info_hash, TorrentState::Seeding)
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
            result.registered.is_some_and(|id| id > 0),
            "completed file should be registered"
        );

        // Verify the target file now matches the source
        let final_data = std::fs::read(&target_path).unwrap();
        assert_eq!(
            final_data, source_data,
            "target should match source after fill"
        );
    }

    #[tokio::test]
    async fn fill_file_rejects_unrelated_file() {
        let coord = test_catalog().await;
        let db = &coord.db;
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
        db.update_torrent_state(&info_hash, TorrentState::Seeding)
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

    #[tokio::test]
    async fn catalog_rejects_decoy_fallback_resolves_real_and_invalidates_on_edit() -> Result<()> {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;
        let data_dir = tmp.path().join("data");
        let attach_dir = tmp.path().join("attach");
        std::fs::create_dir_all(&data_dir)?;
        std::fs::create_dir_all(&attach_dir)?;

        let piece_length = 16_384i64;
        let real_bytes: Vec<u8> = (0..(piece_length as usize * 2))
            .map(|i| ((i * 31) % 251) as u8)
            .collect();
        let mut decoy_bytes = real_bytes.clone();
        // Zero-verified decoy: every piece differs so no piece can be served.
        decoy_bytes[7] ^= 0xFF;
        decoy_bytes[piece_length as usize + 7] ^= 0xFF;

        let pieces: Vec<u8> = real_bytes
            .chunks(piece_length as usize)
            .flat_map(|c| sha1_hash(c))
            .collect();
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"payload.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(piece_length));
        info.insert(b"length".to_vec(), Value::Int(real_bytes.len() as i64));
        info.insert(b"pieces".to_vec(), Value::Bytes(pieces));
        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        let torrent_bytes = serde_bencode::to_bytes(&Value::Dict(torrent))?;
        let torrent_path = tmp.path().join("payload.torrent");
        std::fs::write(&torrent_path, &torrent_bytes)?;

        // Place an equal-prefix decoy at the exact data_directory fallback path AND register it.
        let decoy_fallback = data_dir.join("payload.bin");
        std::fs::write(&decoy_fallback, &decoy_bytes)?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [1u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        catalog.register_file(&decoy_fallback).await?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(
                torrent_path.to_string_lossy().as_ref(),
                Some(data_dir.to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 0, "decoy fallback must not be bound");
        let layout = db
            .get_torrent_layout(&info_hash, TorrentVersion::V1Only, piece_length)
            .await?;
        assert!(
            layout.files[0].disk_path.as_os_str().is_empty(),
            "rejected decoy must leave disk_path empty"
        );

        // Attach a directory containing both another decoy and the true file.
        let decoy2 = attach_dir.join("aaa_decoy.bin");
        let real_path = attach_dir.join("zzz_real.bin");
        std::fs::write(&decoy2, &decoy_bytes)?;
        std::fs::write(&real_path, &real_bytes)?;

        let attached = catalog
            .attach_paths(&info_hash, &[attach_dir.to_string_lossy().into_owned()])
            .await?;
        assert_eq!(attached.pieces_have, 2);
        assert_eq!(attached.state, "seeding");
        assert!(
            catalog.active_swarms.contains_key(&info_hash),
            "seeding swarm must be active after attach"
        );

        // Now overwrite the seeded file in-place with same-size different content and rescan.
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(&real_path, &decoy_bytes)?;
        let (scan_tx, _scan_rx) = mpsc::channel(16);
        catalog
            .scan(
                &[attach_dir.to_string_lossy().into_owned()],
                false,
                &scan_tx,
            )
            .await?;

        // Stale disk_path must be cleared, pieces invalidated, state downgraded to registered,
        // live swarm cancelled, and reconciliation must NOT re-link the edited file.
        assert!(
            !catalog.active_swarms.contains_key(&info_hash),
            "active swarm must be cancelled when all pieces are invalidated by edit"
        );
        let layout_after = db
            .get_torrent_layout(&info_hash, TorrentVersion::V1Only, piece_length)
            .await?;
        assert!(
            layout_after.files[0].disk_path.as_os_str().is_empty(),
            "edited file's stale disk_path must be cleared"
        );
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 0);
        let row = db.get_torrent_info(&info_hash).await?.unwrap();
        assert_eq!(row.state, TorrentState::Registered);
        Ok(())
    }

    #[tokio::test]
    async fn editing_one_hardlink_invalidates_sibling_binding_and_active_swarm() -> Result<()> {
        use crate::storage::deduplication::Deduplication;
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;
        let dir_a = tmp.path().join("a");
        let dir_b = tmp.path().join("b");
        std::fs::create_dir_all(&dir_a)?;
        std::fs::create_dir_all(&dir_b)?;

        let piece_length = 16_384i64;
        let data = vec![0x5Au8; piece_length as usize];
        let path_a = dir_a.join("file.bin");
        let path_b = dir_b.join("file.bin");
        std::fs::write(&path_a, &data)?;
        std::fs::write(&path_b, &data)?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [2u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        catalog.register_file(&path_a).await?;
        catalog.register_file(&path_b).await?;
        let dedup = Deduplication::new(FileStore::new(db.clone()))
            .deduplicate()
            .await?;
        assert_eq!(dedup.links_created, 1);

        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"file.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(piece_length));
        info.insert(b"length".to_vec(), Value::Int(data.len() as i64));
        info.insert(b"pieces".to_vec(), Value::Bytes(sha1_hash(&data).to_vec()));
        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        let torrent_path = tmp.path().join("file.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(torrent))?,
        )?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(torrent_path.to_string_lossy().as_ref(), None, tx)
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 1);
        assert!(catalog.active_swarms.contains_key(&info_hash));

        // Edit only dir_a/file.bin in-place (which shares its inode with dir_b/file.bin)
        // and scan ONLY dir_a!
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(&path_a, vec![0xA5u8; piece_length as usize])?;
        let (scan_tx, _scan_rx) = mpsc::channel(16);
        catalog
            .scan(&[dir_a.to_string_lossy().into_owned()], false, &scan_tx)
            .await?;

        assert!(
            !catalog.active_swarms.contains_key(&info_hash),
            "editing one hardlink alias must cancel live swarm bound to either alias"
        );
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 0);
        let layout = db
            .get_torrent_layout(&info_hash, TorrentVersion::V1Only, piece_length)
            .await?;
        assert!(layout.files[0].disk_path.as_os_str().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn file_centric_unregister_stop_file_and_stopped_torrent_invariants() -> Result<()> {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;
        let piece_length = 16_384i64;

        let data_a = vec![0x11u8; piece_length as usize];
        let data_b = vec![0x22u8; piece_length as usize];
        let path_a1 = tmp.path().join("a1.bin");
        let path_a2 = tmp.path().join("a2.bin");
        let path_b = tmp.path().join("b.bin");
        std::fs::write(&path_a1, &data_a)?;
        std::fs::write(&path_a2, &data_a)?;
        std::fs::write(&path_b, &data_b)?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [3u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let id_a = match catalog.register_file(&path_a1).await? {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        catalog.register_file(&path_a2).await?;
        catalog.register_file(&path_b).await?;

        // Build a 2-file v1 torrent: [a.bin (piece 0), b.bin (piece 1)].
        let mut pieces = Vec::new();
        pieces.extend_from_slice(&sha1_hash(&data_a));
        pieces.extend_from_slice(&sha1_hash(&data_b));
        let files = vec![
            Value::Dict(HashMap::from([
                (b"length".to_vec(), Value::Int(piece_length)),
                (
                    b"path".to_vec(),
                    Value::List(vec![Value::Bytes(b"a.bin".to_vec())]),
                ),
            ])),
            Value::Dict(HashMap::from([
                (b"length".to_vec(), Value::Int(piece_length)),
                (
                    b"path".to_vec(),
                    Value::List(vec![Value::Bytes(b"b.bin".to_vec())]),
                ),
            ])),
        ];
        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"bundle".to_vec())),
            (b"piece length".to_vec(), Value::Int(piece_length)),
            (b"files".to_vec(), Value::List(files)),
            (b"pieces".to_vec(), Value::Bytes(pieces)),
        ]);
        let torrent_path = tmp.path().join("bundle.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(torrent_path.to_string_lossy().as_ref(), None, tx)
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 2);
        assert!(catalog.active_swarms.contains_key(&info_hash));

        // 1. Unregistering one location of a.bin when a second verified location exists
        // must reroute disk_path and keep both pieces seeding!
        let layout_before = db
            .get_torrent_layout(&info_hash, TorrentVersion::V1Only, piece_length)
            .await?;
        let bound_a = layout_before.files[0].disk_path.clone();
        let (ok, _) = catalog.unregister(FileRef::Path(bound_a.clone())).await?;
        assert!(ok, "unregistering a rerouted location must report true");
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 2);
        let layout_rerouted = db
            .get_torrent_layout(&info_hash, TorrentVersion::V1Only, piece_length)
            .await?;
        assert_ne!(layout_rerouted.files[0].disk_path, bound_a);
        assert!(!layout_rerouted.files[0].disk_path.as_os_str().is_empty());

        // 2. Unregistering by file_id removes the remaining location of a.bin,
        // invalidates ONLY piece 0, keeps piece 1 & live swarm alive for b.bin!
        let (ok, _) = catalog.unregister(FileRef::Id(id_a)).await?;
        assert!(ok);
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 1);
        assert!(catalog.active_swarms.contains_key(&info_hash));
        assert!(db.file_location_paths_for_id(id_a).await?.is_empty());

        // 3. stop_file on b.bin pauses the file (content-level) without
        // deleting file_locations/torrent_memberships, invalidates piece 1,
        // downgrades state to registered, and cancels the live swarm cleanly.
        let canonical_b = tokio::fs::canonicalize(&path_b).await?;
        let affected = catalog.stop_file(&canonical_b.to_string_lossy()).await?;
        assert_eq!(affected, vec![hex::encode(info_hash)]);
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 0);
        assert!(!catalog.active_swarms.contains_key(&info_hash));
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Registered
        );
        // Rescanning b.bin must keep it paused (not re-bind or restart).
        let (scan_tx, _scan_rx) = mpsc::channel(16);
        catalog
            .scan(&[path_b.to_string_lossy().into_owned()], false, &scan_tx)
            .await?;
        assert_eq!(
            db.count_have_pieces(&info_hash).await?.0,
            0,
            "scan must not re-enable a paused file"
        );
        assert!(!catalog.active_swarms.contains_key(&info_hash));

        // resume_file clears paused, restores disk_path, re-verifies piece 1,
        // and resumes seeding.
        let resumed = catalog.resume_file(&canonical_b.to_string_lossy()).await?;
        assert_eq!(resumed, vec![hex::encode(info_hash)]);
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 1);
        assert!(catalog.active_swarms.contains_key(&info_hash));

        // 4. Stopped torrents must NOT be restarted by check_inactive_torrents,
        // even after detaching their last location, rescanning, and resuming seeding!
        catalog.stop_torrent(&info_hash).await?;
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Stopped
        );
        // Unregister the last location while stopped -> state MUST remain Stopped.
        let (ok, _) = catalog
            .unregister(FileRef::Path(canonical_b.clone()))
            .await?;
        assert!(ok);
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Stopped,
            "detaching last piece must preserve Stopped state"
        );
        // Rescan & resume_seeding -> stopped torrent must stay stopped.
        let (scan_tx, _scan_rx) = mpsc::channel(16);
        catalog
            .scan(
                &[tmp.path().to_string_lossy().into_owned()],
                false,
                &scan_tx,
            )
            .await?;
        catalog.resume_seeding().await?;
        assert!(
            !catalog.active_swarms.contains_key(&info_hash),
            "stopped torrent must not be restarted by scan or resume_seeding"
        );
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Stopped
        );

        // 5. seed_published respects Stopped, and promotes Registered once eligible.
        catalog.seed_published(info_hash, 0..=0).await;
        assert!(
            !catalog.active_swarms.contains_key(&info_hash),
            "seed_published must not restart a Stopped torrent"
        );
        db.update_torrent_state(&info_hash, TorrentState::Registered)
            .await?;
        catalog
            .attach_paths(&info_hash, &[path_b.to_string_lossy().into_owned()])
            .await?;
        catalog.stop_torrent(&info_hash).await?;
        db.update_torrent_state(&info_hash, TorrentState::Registered)
            .await?;
        catalog.seed_published(info_hash, 0..=0).await;
        assert!(
            catalog.active_swarms.contains_key(&info_hash),
            "seed_published must promote a Registered torrent with verified pieces to seeding"
        );
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Seeding
        );
        Ok(())
    }

    #[tokio::test]
    async fn stop_file_pauses_content_across_copies_and_remove_file_detaches_cleanly() -> Result<()>
    {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;
        let piece_length = 16_384i64;

        let data_a = vec![0x33u8; piece_length as usize];
        let data_b = vec![0x44u8; piece_length as usize];
        let path_a1 = tmp.path().join("a1.bin");
        let path_a2 = tmp.path().join("a2.bin");
        let path_b = tmp.path().join("b.bin");
        std::fs::write(&path_a1, &data_a)?;
        std::fs::write(&path_a2, &data_a)?;
        std::fs::write(&path_b, &data_b)?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [4u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let id_a = match catalog.register_file(&path_a1).await? {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        catalog.register_file(&path_a2).await?;
        catalog.register_file(&path_b).await?;

        let mut pieces = Vec::new();
        pieces.extend_from_slice(&sha1_hash(&data_a));
        pieces.extend_from_slice(&sha1_hash(&data_b));
        let files = vec![
            Value::Dict(HashMap::from([
                (b"length".to_vec(), Value::Int(piece_length)),
                (
                    b"path".to_vec(),
                    Value::List(vec![Value::Bytes(b"a.bin".to_vec())]),
                ),
            ])),
            Value::Dict(HashMap::from([
                (b"length".to_vec(), Value::Int(piece_length)),
                (
                    b"path".to_vec(),
                    Value::List(vec![Value::Bytes(b"b.bin".to_vec())]),
                ),
            ])),
        ];
        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"pair".to_vec())),
            (b"piece length".to_vec(), Value::Int(piece_length)),
            (b"files".to_vec(), Value::List(files)),
            (b"pieces".to_vec(), Value::Bytes(pieces)),
        ]);
        let torrent_path = tmp.path().join("pair.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(torrent_path.to_string_lossy().as_ref(), None, tx)
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 2);

        // 1. stop_file on one copy of a.bin pauses the content across BOTH copies
        // (does NOT reroute to a2.bin), revokes piece 0, keeps b.bin seeding!
        let canonical_a1 = tokio::fs::canonicalize(&path_a1).await?;
        let canonical_a2 = tokio::fs::canonicalize(&path_a2).await?;
        let stopped = catalog.stop_file(&canonical_a1.to_string_lossy()).await?;
        assert!(
            stopped.is_empty(),
            "swarm stays alive for sibling file b.bin"
        );
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 1);
        assert!(catalog.active_swarms.contains_key(&info_hash));
        assert_eq!(
            db.file_location_paths_for_id(id_a).await?.len(),
            2,
            "stop_file must preserve file_locations"
        );

        // 2. resume_file via the second copy restores piece 0 on the live swarm!
        let resumed = catalog.resume_file(&canonical_a2.to_string_lossy()).await?;
        assert_eq!(resumed, vec![hex::encode(info_hash)]);
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 2);

        // 3. resume_file respects TorrentState::Stopped.
        catalog.stop_torrent(&info_hash).await?;
        catalog.stop_file(&canonical_a1.to_string_lossy()).await?;
        let resumed = catalog.resume_file(&canonical_a1.to_string_lossy()).await?;
        assert!(
            resumed.is_empty(),
            "resume_file must not restart an explicitly Stopped torrent"
        );
        assert!(!catalog.active_swarms.contains_key(&info_hash));
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Stopped
        );

        // 4. remove_file on b.bin detaches only b.bin while keeping a.bin seeding
        // once the torrent is active again, and remove_file on the last file stops
        // the swarm without deleting the torrent row.
        db.update_torrent_state(&info_hash, TorrentState::Registered)
            .await?;
        catalog
            .attach_paths(&info_hash, &[tmp.path().to_string_lossy().into_owned()])
            .await?;
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 2);
        let canonical_b = tokio::fs::canonicalize(&path_b).await?;
        let stopped = catalog.remove_file(&canonical_b.to_string_lossy()).await?;
        assert!(
            stopped.is_empty(),
            "remove_file on b.bin must keep a.bin seeding"
        );
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 1);
        assert!(catalog.active_swarms.contains_key(&info_hash));
        assert!(db.get_torrent_info(&info_hash).await?.is_some());

        // Removing both copies of a.bin stops the swarm without deleting the torrent row.
        let stopped1 = catalog.remove_file(&canonical_a1.to_string_lossy()).await?;
        assert!(stopped1.is_empty(), "a2.bin still backs piece 0");
        let stopped2 = catalog.remove_file(&canonical_a2.to_string_lossy()).await?;
        assert_eq!(stopped2, vec![hex::encode(info_hash)]);
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 0);
        assert!(!catalog.active_swarms.contains_key(&info_hash));
        assert!(
            db.get_torrent_info(&info_hash).await?.is_some(),
            "remove_file must not delete surviving torrent rows"
        );
        Ok(())
    }

    #[tokio::test]
    async fn paused_file_edge_cases_data_dir_download_multi_copy_dir_reject_and_stale_sibling()
    -> Result<()> {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;
        let piece_length = 16_384i64;

        let data_a = vec![0x55u8; piece_length as usize];
        let data_b = vec![0x66u8; piece_length as usize];
        let path_a1 = tmp.path().join("a.bin");
        let path_a2 = tmp.path().join("a_copy.bin");
        let path_b = tmp.path().join("b.bin");
        std::fs::write(&path_a1, &data_a)?;
        std::fs::write(&path_a2, &data_a)?;
        std::fs::write(&path_b, &data_b)?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [5u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let id_a = match catalog.register_file(&path_a1).await? {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        catalog.register_file(&path_a2).await?;
        catalog.register_file(&path_b).await?;

        let mut pieces = Vec::new();
        pieces.extend_from_slice(&sha1_hash(&data_a));
        pieces.extend_from_slice(&sha1_hash(&data_b));
        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"edge".to_vec())),
            (b"piece length".to_vec(), Value::Int(piece_length)),
            (
                b"files".to_vec(),
                Value::List(vec![
                    Value::Dict(HashMap::from([
                        (b"length".to_vec(), Value::Int(piece_length)),
                        (
                            b"path".to_vec(),
                            Value::List(vec![Value::Bytes(b"a.bin".to_vec())]),
                        ),
                    ])),
                    Value::Dict(HashMap::from([
                        (b"length".to_vec(), Value::Int(piece_length)),
                        (
                            b"path".to_vec(),
                            Value::List(vec![Value::Bytes(b"b.bin".to_vec())]),
                        ),
                    ])),
                ]),
            ),
            (b"pieces".to_vec(), Value::Bytes(pieces)),
        ]);
        let torrent_path = tmp.path().join("edge.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(torrent_path.to_string_lossy().as_ref(), None, tx)
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 2);

        // D7: remove_file on a directory must fail and leave descendants intact.
        let canonical_dir = tokio::fs::canonicalize(tmp.path()).await?;
        assert!(
            catalog
                .remove_file(&canonical_dir.to_string_lossy())
                .await
                .is_err(),
            "remove_file must reject directories"
        );
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 2);

        // D6: pause a.bin (2 copies), remove a1.bin, then resume via a2.bin.
        let canonical_a1 = tokio::fs::canonicalize(&path_a1).await?;
        let canonical_a2 = tokio::fs::canonicalize(&path_a2).await?;
        catalog.stop_file(&canonical_a1.to_string_lossy()).await?;
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 1);
        catalog.remove_file(&canonical_a1.to_string_lossy()).await?;
        let resumed = catalog.resume_file(&canonical_a2.to_string_lossy()).await?;
        assert_eq!(resumed, vec![hex::encode(info_hash)]);
        assert_eq!(
            db.count_have_pieces(&info_hash).await?.0,
            2,
            "removing one paused copy must preserve membership for surviving copy"
        );

        // D4: pause a.bin, then add a second single-file torrent with explicit
        // data_directory pointing at tmp — paused file must NOT seed.
        catalog.stop_file(&canonical_a2.to_string_lossy()).await?;
        let single_info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"a.bin".to_vec())),
            (b"piece length".to_vec(), Value::Int(piece_length)),
            (b"length".to_vec(), Value::Int(piece_length)),
            (
                b"pieces".to_vec(),
                Value::Bytes(sha1_hash(&data_a).to_vec()),
            ),
        ]);
        let single_torrent = tmp.path().join("single_a.torrent");
        std::fs::write(
            &single_torrent,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(single_info),
            )])))?,
        )?;
        let (tx2, _rx2) = mpsc::channel(16);
        let added_single = catalog
            .add_torrent(
                single_torrent.to_string_lossy().as_ref(),
                Some(&tmp.path().to_string_lossy()),
                tx2,
            )
            .await?;
        let single_hash: [u8; 20] = hex::decode(&added_single.info_hash)?.try_into().unwrap();
        assert_eq!(
            added_single.pieces_have, 0,
            "data_directory fallback must not seed a paused file"
        );
        assert!(!catalog.active_swarms.contains_key(&single_hash));

        // D5: set_download_output for a paused file_id records membership without
        // restoring disk_path or crediting pieces.
        let dl_id = db
            .create_download(
                &canonical_a2.to_string_lossy(),
                piece_length,
                &[crate::db::own::DownloadInput {
                    info_hash: single_hash,
                    file_index: 0,
                    file_offset: 0,
                    torrent: None,
                    direct: None,
                }],
            )
            .await?;
        db.set_download_output(dl_id, &single_hash, &canonical_a2.to_string_lossy(), id_a)
            .await?;
        assert_eq!(
            db.count_have_pieces(&single_hash).await?.0,
            0,
            "set_download_output must not credit pieces for a paused file"
        );

        // D8 + D4: corrupt sibling b.bin on disk AND re-register it without
        // invalidating torrent bindings while a.bin is paused; resuming a.bin
        // must detect the membership file_id mismatch, re-verify b.bin, and
        // wipe its stale piece 1 credit (only advertising piece 0).
        std::fs::write(&path_b, vec![0x99u8; piece_length as usize])?;
        catalog.register_file(&path_b).await?;
        let resumed = catalog.resume_file(&canonical_a2.to_string_lossy()).await?;
        assert!(resumed.contains(&hex::encode(info_hash)));
        assert_eq!(
            db.get_have_piece_indices(&info_hash).await?,
            vec![0],
            "resume_file must reset stale v1 piece credit for modified/re-registered siblings"
        );

        // Pass-2 D4: automatic orphan pruning must not erase pause on a file with 0 memberships.
        let orphan_path = tmp.path().join("orphan.bin");
        let orphan_bytes = vec![0x77u8; piece_length as usize];
        let alt_bytes = vec![0x88u8; piece_length as usize];
        std::fs::write(&orphan_path, &orphan_bytes)?;
        let orphan_id = match catalog.register_file(&orphan_path).await? {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        let canonical_orphan = tokio::fs::canonicalize(&orphan_path).await?;
        catalog
            .stop_file(&canonical_orphan.to_string_lossy())
            .await?;
        assert!(db.is_managed_file_paused(orphan_id).await?);
        std::fs::write(&orphan_path, &alt_bytes)?;
        let (scan_tx, _scan_rx) = mpsc::channel(16);
        catalog
            .scan(
                &[orphan_path.to_string_lossy().into_owned()],
                false,
                &scan_tx,
            )
            .await?;
        std::fs::write(&orphan_path, &orphan_bytes)?;
        catalog
            .scan(
                &[orphan_path.to_string_lossy().into_owned()],
                false,
                &scan_tx,
            )
            .await?;
        assert!(
            db.is_managed_file_paused(orphan_id).await?,
            "automatic orphan pruning must preserve pause when content is restored"
        );

        // Pass-2 D5: overwriting an unpaused same-size file with paused content
        // without scanning must NOT allow a new torrent to seed the paused content.
        let decoys_path = tmp.path().join("decoy.bin");
        std::fs::write(&decoys_path, vec![0xAAu8; piece_length as usize])?;
        catalog.register_file(&decoys_path).await?;
        std::fs::write(&decoys_path, &orphan_bytes)?;
        let orphan_info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"orphan.bin".to_vec())),
            (b"piece length".to_vec(), Value::Int(piece_length)),
            (b"length".to_vec(), Value::Int(piece_length)),
            (
                b"pieces".to_vec(),
                Value::Bytes(sha1_hash(&orphan_bytes).to_vec()),
            ),
        ]);
        let orphan_torrent = tmp.path().join("orphan.torrent");
        std::fs::write(
            &orphan_torrent,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(orphan_info),
            )])))?,
        )?;
        let (tx3, _rx3) = mpsc::channel(16);
        let added_orphan = catalog
            .add_torrent(orphan_torrent.to_string_lossy().as_ref(), None, tx3)
            .await?;
        assert_eq!(
            added_orphan.pieces_have, 0,
            "stale same-size location overwritten with paused content must not seed"
        );

        // Pass-3 D7: concurrent sibling update between plan_resume_file and
        // commit_resume_file must be rejected without erasing sibling piece credit.
        std::fs::write(&path_b, &data_b)?;
        catalog.register_file(&path_b).await?;
        catalog
            .attach_paths(&info_hash, &[path_b.to_string_lossy().into_owned()])
            .await?;
        catalog.stop_file(&canonical_a2.to_string_lossy()).await?;
        assert!(db.is_managed_file_paused(id_a).await?);
        let plan_d7 = db.plan_resume_file(&canonical_a2.to_string_lossy()).await?;
        let stale_snapshot = vec![(0, String::new()), (1, String::new())];
        assert!(
            db.commit_resume_file(
                &plan_d7,
                &[crate::db::own::ResumeTorrentUpdate {
                    info_hash,
                    snapshot_paths: stale_snapshot,
                    scoped_pieces: Some(vec![0]),
                    verified_pieces: vec![0],
                    merkle_leaves: None,
                }],
                |_, indices, _| Ok(indices),
            )
            .await
            .is_err(),
            "stale resume plan must be rejected when sibling disk_path changed concurrently"
        );
        assert_eq!(
            db.get_have_piece_indices(&info_hash).await?,
            vec![1],
            "rejected stale resume must not erase sibling piece credit"
        );

        // Pass-2 D6: failed scoped commit_resume_file rolls back paused=0 and
        // leaves prior state untouched (verified via abort_piece_invalidation trigger).
        std::fs::write(&path_b, vec![0x99u8; piece_length as usize])?;
        db.abort_piece_invalidation().await?;
        assert!(
            catalog
                .resume_file(&canonical_a2.to_string_lossy())
                .await
                .is_err(),
            "resume_file must fail when scoped piece invalidation aborts"
        );
        assert!(
            db.is_managed_file_paused(id_a).await?,
            "failed resume_file must roll back paused=0"
        );
        Ok(())
    }

    #[tokio::test]
    async fn scoped_resume_preserves_sibling_credit_boundary_and_v2_and_lists_paused_orphans()
    -> Result<()> {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;
        let piece_length = 16_384i64;

        // 1. Boundary piece test (v1): 3 files where a.bin is 24 KiB (pieces 0..=1),
        // b.bin is 24 KiB (shares boundary piece 1 with a.bin + owns piece 2),
        // c.bin is 16 KiB (piece 3, untouched sibling).
        let data_a = vec![0x11u8; 24_576];
        let data_b = vec![0x22u8; 24_576];
        let data_c = vec![0x33u8; 16_384];
        let path_a = tmp.path().join("a.bin");
        let path_b = tmp.path().join("b.bin");
        let path_c = tmp.path().join("c.bin");
        std::fs::write(&path_a, &data_a)?;
        std::fs::write(&path_b, &data_b)?;
        std::fs::write(&path_c, &data_c)?;

        let mut piece1 = Vec::with_capacity(16_384);
        piece1.extend_from_slice(&data_a[16_384..]);
        piece1.extend_from_slice(&data_b[..8_192]);
        let mut pieces = Vec::new();
        pieces.extend_from_slice(&sha1_hash(&data_a[..16_384]));
        pieces.extend_from_slice(&sha1_hash(&piece1));
        pieces.extend_from_slice(&sha1_hash(&data_b[8_192..]));
        pieces.extend_from_slice(&sha1_hash(&data_c));

        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"boundary".to_vec())),
            (b"piece length".to_vec(), Value::Int(piece_length)),
            (
                b"files".to_vec(),
                Value::List(vec![
                    Value::Dict(HashMap::from([
                        (b"length".to_vec(), Value::Int(data_a.len() as i64)),
                        (
                            b"path".to_vec(),
                            Value::List(vec![Value::Bytes(b"a.bin".to_vec())]),
                        ),
                    ])),
                    Value::Dict(HashMap::from([
                        (b"length".to_vec(), Value::Int(data_b.len() as i64)),
                        (
                            b"path".to_vec(),
                            Value::List(vec![Value::Bytes(b"b.bin".to_vec())]),
                        ),
                    ])),
                    Value::Dict(HashMap::from([
                        (b"length".to_vec(), Value::Int(data_c.len() as i64)),
                        (
                            b"path".to_vec(),
                            Value::List(vec![Value::Bytes(b"c.bin".to_vec())]),
                        ),
                    ])),
                ]),
            ),
            (b"pieces".to_vec(), Value::Bytes(pieces)),
        ]);
        let torrent_path = tmp.path().join("boundary.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [6u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        catalog.register_file(&path_a).await?;
        catalog.register_file(&path_b).await?;
        catalog.register_file(&path_c).await?;
        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(torrent_path.to_string_lossy().as_ref(), None, tx)
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 4);

        // Pause a.bin (invalidates pieces 0 & 1; pieces 2 & 3 stay credited).
        let canonical_a = tokio::fs::canonicalize(&path_a).await?;
        let canonical_b = tokio::fs::canonicalize(&path_b).await?;
        catalog.stop_file(&canonical_a.to_string_lossy()).await?;
        assert_eq!(db.get_have_piece_indices(&info_hash).await?, vec![2, 3]);

        // Also remove b.bin so boundary piece 1 has a missing neighbor (only c.bin's piece 3 stays).
        catalog.remove_file(&canonical_b.to_string_lossy()).await?;
        assert_eq!(db.get_have_piece_indices(&info_hash).await?, vec![3]);

        // 2. Scoped v2 resume setup (pause v2_a.bin before installing the trigger).
        let v2_a = vec![0x41u8; piece_length as usize];
        let v2_b = vec![0x42u8; piece_length as usize];
        let v2_path_a = tmp.path().join("v2_a.bin");
        let v2_path_b = tmp.path().join("v2_b.bin");
        std::fs::write(&v2_path_a, &v2_a)?;
        std::fs::write(&v2_path_b, &v2_b)?;
        use sha2::Digest as _;
        let root_a = sha2::Sha256::digest(&v2_a);
        let root_b = sha2::Sha256::digest(&v2_b);
        let file_tree = HashMap::from([
            (
                b"v2_a.bin".to_vec(),
                Value::Dict(HashMap::from([(
                    b"".to_vec(),
                    Value::Dict(HashMap::from([
                        (b"length".to_vec(), Value::Int(piece_length)),
                        (b"pieces root".to_vec(), Value::Bytes(root_a.to_vec())),
                    ])),
                )])),
            ),
            (
                b"v2_b.bin".to_vec(),
                Value::Dict(HashMap::from([(
                    b"".to_vec(),
                    Value::Dict(HashMap::from([
                        (b"length".to_vec(), Value::Int(piece_length)),
                        (b"pieces root".to_vec(), Value::Bytes(root_b.to_vec())),
                    ])),
                )])),
            ),
        ]);
        let v2_info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"v2pair".to_vec())),
            (b"meta version".to_vec(), Value::Int(2)),
            (b"piece length".to_vec(), Value::Int(piece_length)),
            (b"file tree".to_vec(), Value::Dict(file_tree)),
        ]);
        let v2_torrent = tmp.path().join("v2pair.torrent");
        std::fs::write(
            &v2_torrent,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([
                (b"info".to_vec(), Value::Dict(v2_info)),
                (b"piece layers".to_vec(), Value::Dict(HashMap::new())),
            ])))?,
        )?;
        catalog.register_file(&v2_path_a).await?;
        catalog.register_file(&v2_path_b).await?;
        let (tx2, _rx2) = mpsc::channel(16);
        let added_v2 = catalog
            .add_torrent(v2_torrent.to_string_lossy().as_ref(), None, tx2)
            .await?;
        let v2_hash: [u8; 20] = hex::decode(&added_v2.info_hash)?.try_into().unwrap();
        assert_eq!(added_v2.pieces_have, 2);
        let canonical_v2_a = tokio::fs::canonicalize(&v2_path_a).await?;
        catalog.stop_file(&canonical_v2_a.to_string_lossy()).await?;
        assert_eq!(db.get_have_piece_indices(&v2_hash).await?, vec![1]);

        // Install the invalidation-abort trigger BEFORE resuming BOTH v1 and v2:
        // if either resume attempted a full-torrent reset (clearing untouched
        // sibling pieces 3 or 1 from 1->0), this trigger would abort the commit!
        db.abort_piece_invalidation().await?;

        // Resume a.bin (v1): piece 0 verifies, boundary piece 1 stays 0 (b.bin missing),
        // and untouched sibling piece 3 MUST survive in both DB and live SeedView!
        let resumed = catalog.resume_file(&canonical_a.to_string_lossy()).await?;
        assert_eq!(resumed, vec![hex::encode(info_hash)]);
        assert_eq!(
            db.get_have_piece_indices(&info_hash).await?,
            vec![0, 3],
            "scoped resume must restore piece 0, keep missing-neighbor boundary piece 1 at 0, and preserve sibling piece 3"
        );
        let live_view = catalog.active_swarms[&info_hash].current_view();
        assert!(
            live_view.serves(0),
            "live SeedView must serve restored piece 0"
        );
        assert!(
            !live_view.serves(1),
            "live SeedView must not serve missing-neighbor boundary piece 1"
        );
        assert!(
            live_view.serves(3),
            "live SeedView must keep serving untouched sibling piece 3"
        );

        // Resume v2_a.bin (v2): piece 0 verifies and untouched sibling piece 1 survives!
        let resumed_v2 = catalog
            .resume_file(&canonical_v2_a.to_string_lossy())
            .await?;
        assert_eq!(resumed_v2, vec![hex::encode(v2_hash)]);
        assert_eq!(db.get_have_piece_indices(&v2_hash).await?, vec![0, 1]);
        let live_v2_view = catalog.active_swarms[&v2_hash].current_view();
        assert!(live_v2_view.serves(0) && live_v2_view.serves(1));

        // 3. Locationless paused orphan remains visible in list_managed_files
        // so operators can remove it via `unregister --id <id>`.
        let orphan_path = tmp.path().join("paused_orphan.bin");
        std::fs::write(&orphan_path, vec![0x55u8; 1024])?;
        let orphan_id = match catalog.register_file(&orphan_path).await? {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        let canonical_orphan = tokio::fs::canonicalize(&orphan_path).await?;
        catalog
            .stop_file(&canonical_orphan.to_string_lossy())
            .await?;
        std::fs::write(&orphan_path, vec![0x66u8; 1024])?;
        let (scan_tx, _scan_rx) = mpsc::channel(16);
        catalog
            .scan(
                &[orphan_path.to_string_lossy().into_owned()],
                false,
                &scan_tx,
            )
            .await?;
        let listed = db.list_managed_files().await?;
        assert!(
            listed
                .iter()
                .any(|(f, locs)| f.id == orphan_id && locs.is_empty()),
            "locationless paused orphan must remain visible in list_managed_files"
        );
        Ok(())
    }

    #[tokio::test]
    async fn start_torrent_validates_existence_pieces_and_active_state() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = OwnDb::connect_in_memory().await?;
        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::default(),
            [0x33; 20],
            None,
            Arc::new(TrackerClient::new()),
        );

        let missing_hash = [0x99; 20];
        let err = catalog.start_torrent(&missing_hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::NotFound(_))
            ),
            "unexpected: {err}"
        );
        let err = catalog.stop_torrent(&missing_hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::NotFound(_))
            ),
            "unexpected: {err}"
        );

        let empty_hash = [0x44; 20];
        db.upsert_torrent(
            &empty_hash,
            "empty",
            16384,
            16384,
            &[],
            &[0; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        db.insert_torrent_pieces(&empty_hash, &[[1; 20]]).await?;
        let err = catalog.start_torrent(&empty_hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::Conflict(_))
            ),
            "unexpected: {err}"
        );
        assert!(
            err.to_string().contains("no verified pieces"),
            "unexpected: {err}"
        );
        assert_eq!(
            db.get_torrent_info(&empty_hash).await?.unwrap().state,
            TorrentState::Discovered
        );

        // Real torrent with 1 verified piece: stop -> start -> reject duplicate start.
        use serde_bencode::value::Value;
        let piece_len = 16_384i64;
        let data = vec![0xab; piece_len as usize];
        let data_path = tmp.path().join("seed.bin");
        std::fs::write(&data_path, &data)?;
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"seed.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(piece_len));
        info.insert(b"length".to_vec(), Value::Int(data.len() as i64));
        info.insert(b"pieces".to_vec(), Value::Bytes(sha1_hash(&data).to_vec()));
        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        let torrent_path = tmp.path().join("start-test.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(torrent))?,
        )?;
        let (tx, _rx) = mpsc::channel(8);
        let added = catalog
            .add_torrent(
                torrent_path.to_string_lossy().as_ref(),
                Some(tmp.path().to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 1);

        let err = catalog.start_torrent(&info_hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::Conflict(_))
            ),
            "unexpected: {err}"
        );
        assert!(
            err.to_string().contains("already actively seeding"),
            "unexpected: {err}"
        );

        catalog.stop_torrent(&info_hash).await?;
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Stopped
        );
        let err = catalog.stop_torrent(&info_hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::Conflict(_))
            ),
            "unexpected: {err}"
        );

        catalog.start_torrent(&info_hash).await?;
        assert!(catalog.active_swarms.contains_key(&info_hash));
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Seeding
        );

        Ok(())
    }

    #[tokio::test]
    async fn start_torrent_authenticates_hybrid_and_rejects_inconsistency_and_stale_credit()
    -> Result<()> {
        use serde_bencode::value::Value::{Bytes, Dict, Int};
        use sha2::{Digest, Sha256};

        let tmp = TempDir::new()?;
        let data = b"hybrid bytes";
        let size = data.len() as i64;
        let path = tmp.path().join("sample");
        std::fs::write(&path, data)?;

        let build_info = |v2_data: &[u8]| {
            serde_bencode::to_bytes(&Dict(
                [
                    (b"name".to_vec(), Bytes(b"sample".to_vec())),
                    (b"meta version".to_vec(), Int(2)),
                    (b"length".to_vec(), Int(size)),
                    (b"piece length".to_vec(), Int(16384)),
                    (b"pieces".to_vec(), Bytes(sha1_hash(data).to_vec())),
                    (
                        b"file tree".to_vec(),
                        Dict([(b"sample".to_vec(), v2_leaf(v2_data))].into()),
                    ),
                ]
                .into(),
            ))
            .unwrap()
        };

        // 1. Inconsistent persisted info_hash_v2 must be rejected with Conflict.
        let mut catalog = test_catalog().await;
        let info = build_info(data);
        let hash = sha1_hash(&info);
        let db = catalog.db.clone();
        db.upsert_torrent(
            &hash,
            "sample",
            16384,
            size,
            &[],
            &[0; 20],
            0,
            Some(&info),
            Some(&[0xEE; 32]),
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
        db.update_torrent_file_pieces_root(&hash, 0, &Sha256::digest(data))
            .await?;
        db.insert_torrent_pieces(&hash, &[sha1_hash(data)]).await?;
        db.mark_pieces_have(&hash, &[0]).await?;
        db.update_torrent_state(&hash, TorrentState::Stopped)
            .await?;

        let err = catalog.start_torrent(&hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::Conflict(_))
            ),
            "expected Conflict for inconsistent hybrid metadata, got: {err}"
        );
        assert!(!catalog.active_swarms.contains_key(&hash));

        // 2. Stale have=1 credit where v2 root mismatches disk bytes must clear credit
        //    and reject start_torrent with Conflict.
        let mut catalog = test_catalog().await;
        let bad_v2 = b"different v2";
        let info = build_info(bad_v2);
        let hash = sha1_hash(&info);
        let db = catalog.db.clone();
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
        db.update_torrent_file_pieces_root(&hash, 0, &Sha256::digest(bad_v2))
            .await?;
        db.insert_torrent_pieces(&hash, &[sha1_hash(data)]).await?;
        db.mark_pieces_have(&hash, &[0]).await?;
        db.update_torrent_state(&hash, TorrentState::Stopped)
            .await?;

        let err = catalog.start_torrent(&hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::Conflict(_))
            ),
            "expected Conflict for stale hybrid credit, got: {err}"
        );
        assert!(!catalog.active_swarms.contains_key(&hash));
        assert!(db.get_have_piece_indices(&hash).await?.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn stop_pause_resume_start_preserves_stopped_and_credits_pieces() -> Result<()> {
        use serde_bencode::value::Value;

        let tmp = TempDir::new()?;
        let mut catalog = test_catalog().await;
        let db = catalog.db.clone();
        let piece_len = 16_384i64;
        let data = vec![0xcd; piece_len as usize];
        let data_path = tmp.path().join("single.bin");
        std::fs::write(&data_path, &data)?;
        let canonical = tokio::fs::canonicalize(&data_path).await?;

        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"single.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(piece_len));
        info.insert(b"length".to_vec(), Value::Int(data.len() as i64));
        info.insert(b"pieces".to_vec(), Value::Bytes(sha1_hash(&data).to_vec()));
        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        let torrent_path = tmp.path().join("single.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(torrent))?,
        )?;

        let (tx, _rx) = mpsc::channel(8);
        let added = catalog
            .add_torrent(
                torrent_path.to_string_lossy().as_ref(),
                Some(tmp.path().to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 1);

        // Stop -> Pause -> Resume: must re-verify and credit piece 0 while staying Stopped.
        catalog.stop_torrent(&info_hash).await?;
        catalog.stop_file(&canonical.to_string_lossy()).await?;
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 0);

        let resumed = catalog.resume_file(&canonical.to_string_lossy()).await?;
        assert!(resumed.is_empty());
        assert!(!catalog.active_swarms.contains_key(&info_hash));
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Stopped
        );
        assert_eq!(db.count_have_pieces(&info_hash).await?.0, 1);

        // Subsequent Start must succeed and promote the torrent to Seeding.
        catalog.start_torrent(&info_hash).await?;
        assert!(catalog.active_swarms.contains_key(&info_hash));
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Seeding
        );

        Ok(())
    }

    #[tokio::test]
    async fn start_torrent_db_failure_does_not_leak_active_swarm() -> Result<()> {
        use serde_bencode::value::Value;

        let tmp = TempDir::new()?;
        let db_path = tmp.path().join("state.db");
        let db = OwnDb::connect(&db_path).await?;
        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::default(),
            [0x55; 20],
            None,
            Arc::new(TrackerClient::new()),
        );

        let piece_len = 16_384i64;
        let data = vec![0xef; piece_len as usize];
        let data_path = tmp.path().join("fail-start.bin");
        std::fs::write(&data_path, &data)?;
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"fail-start.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(piece_len));
        info.insert(b"length".to_vec(), Value::Int(data.len() as i64));
        info.insert(b"pieces".to_vec(), Value::Bytes(sha1_hash(&data).to_vec()));
        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        let torrent_path = tmp.path().join("fail-start.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(torrent))?,
        )?;

        let (tx, _rx) = mpsc::channel(8);
        let added = catalog
            .add_torrent(
                torrent_path.to_string_lossy().as_ref(),
                Some(tmp.path().to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let info_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        catalog.stop_torrent(&info_hash).await?;

        let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db_path.display())).await?;
        sqlx::query(
            "CREATE TRIGGER abort_start_state BEFORE UPDATE OF state ON torrents
             WHEN NEW.state = 'seeding' BEGIN SELECT RAISE(ABORT, 'test state failure'); END",
        )
        .execute(&pool)
        .await?;
        pool.close().await;

        let err = catalog.start_torrent(&info_hash).await.unwrap_err();
        assert!(
            err.downcast_ref::<CatalogError>().is_none(),
            "DB failure must remain an internal error, got: {err}"
        );
        assert!(
            !catalog.active_swarms.contains_key(&info_hash),
            "failed DB state update must not leave swarm active"
        );
        assert_eq!(
            db.get_torrent_info(&info_hash).await?.unwrap().state,
            TorrentState::Stopped
        );

        Ok(())
    }

    #[tokio::test]
    async fn start_torrent_hybrid_without_roots_still_rejects_mismatched_v2_digest() -> Result<()> {
        use serde_bencode::value::Value;
        use sha2::{Digest, Sha256};

        let tmp = TempDir::new()?;
        let data = b"hybrid no-roots test";
        let size = data.len() as i64;
        let path = tmp.path().join("sample.bin");
        std::fs::write(&path, data)?;

        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"sample.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(16384));
        info.insert(b"length".to_vec(), Value::Int(size));
        info.insert(b"pieces".to_vec(), Value::Bytes(sha1_hash(data).to_vec()));
        info.insert(b"meta version".to_vec(), Value::Int(2));
        let info_bytes = serde_bencode::to_bytes(&Value::Dict(info))?;
        let hash = sha1_hash(&info_bytes);

        let mut catalog = test_catalog().await;
        let db = catalog.db.clone();
        // Deliberately store a mismatched info_hash_v2 WITHOUT any pieces_root rows.
        let wrong_v2 = Sha256::digest(b"wrong v2 digest");
        db.upsert_torrent(
            &hash,
            "sample",
            16384,
            size,
            &[],
            &[0; 20],
            0,
            Some(&info_bytes),
            Some(&wrong_v2),
            TorrentVersion::Hybrid,
        )
        .await?;
        db.insert_torrent_files(
            &hash,
            &[TorrentFile {
                file_index: 0,
                path: "sample.bin".into(),
                size,
                disk_path: path.to_string_lossy().into_owned(),
                is_padding: false,
            }],
        )
        .await?;
        db.insert_torrent_pieces(&hash, &[sha1_hash(data)]).await?;
        db.mark_pieces_have(&hash, &[0]).await?;
        db.update_torrent_state(&hash, TorrentState::Stopped)
            .await?;

        let err = catalog.start_torrent(&hash).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<CatalogError>(),
                Some(CatalogError::Conflict(_))
            ),
            "expected Conflict for mismatched v2 digest even without pieces_root rows, got: {err}"
        );
        assert!(!catalog.active_swarms.contains_key(&hash));

        Ok(())
    }

    #[tokio::test]
    async fn scan_matches_swiss_cheese_truncated_renamed_v1_and_v2_and_upgrades_to_complete()
    -> Result<()> {
        use crate::bep::bep_0052::merkle::merkle_root;
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        const PIECE_LEN: usize = 16_384;
        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;

        // Build 3-piece v1 torrent (48 KiB).
        let mut v1_real = vec![0x11u8; PIECE_LEN];
        v1_real.extend_from_slice(&[0x22u8; PIECE_LEN]);
        v1_real.extend_from_slice(&[0x33u8; PIECE_LEN]);
        let v1_pieces: Vec<u8> = v1_real.chunks(PIECE_LEN).flat_map(sha1_hash).collect();
        let mut v1_info = HashMap::new();
        v1_info.insert(b"name".to_vec(), Value::Bytes(b"archive.bin".to_vec()));
        v1_info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
        v1_info.insert(b"length".to_vec(), Value::Int(v1_real.len() as i64));
        v1_info.insert(b"pieces".to_vec(), Value::Bytes(v1_pieces));
        let mut v1_torrent = HashMap::new();
        v1_torrent.insert(b"info".to_vec(), Value::Dict(v1_info));
        let v1_torrent_path = tmp.path().join("v1.torrent");
        std::fs::write(
            &v1_torrent_path,
            serde_bencode::to_bytes(&Value::Dict(v1_torrent))?,
        )?;

        // Build 3-piece v2 torrent (48 KiB).
        let mut v2_real = vec![0x44u8; PIECE_LEN];
        v2_real.extend_from_slice(&[0x55u8; PIECE_LEN]);
        v2_real.extend_from_slice(&[0x66u8; PIECE_LEN]);
        let v2_root = merkle_root(&v2_real);
        let v2_layer = [
            merkle_root(&v2_real[..PIECE_LEN]),
            merkle_root(&v2_real[PIECE_LEN..2 * PIECE_LEN]),
            merkle_root(&v2_real[2 * PIECE_LEN..]),
        ]
        .concat();
        let mut v2_leaf = HashMap::new();
        v2_leaf.insert(b"length".to_vec(), Value::Int(v2_real.len() as i64));
        v2_leaf.insert(b"pieces root".to_vec(), Value::Bytes(v2_root.to_vec()));
        let mut v2_entry = HashMap::new();
        v2_entry.insert(Vec::new(), Value::Dict(v2_leaf));
        let mut v2_tree = HashMap::new();
        v2_tree.insert(b"video.mkv".to_vec(), Value::Dict(v2_entry));
        let mut v2_info = HashMap::new();
        v2_info.insert(b"name".to_vec(), Value::Bytes(b"video.mkv".to_vec()));
        v2_info.insert(b"meta version".to_vec(), Value::Int(2));
        v2_info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
        v2_info.insert(b"file tree".to_vec(), Value::Dict(v2_tree));
        let mut v2_layers = HashMap::new();
        v2_layers.insert(v2_root.to_vec(), Value::Bytes(v2_layer));
        let mut v2_torrent = HashMap::new();
        v2_torrent.insert(b"info".to_vec(), Value::Dict(v2_info));
        v2_torrent.insert(b"piece layers".to_vec(), Value::Dict(v2_layers));
        let v2_torrent_path = tmp.path().join("v2.torrent");
        std::fs::write(
            &v2_torrent_path,
            serde_bencode::to_bytes(&Value::Dict(v2_torrent))?,
        )?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [2u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );

        // Register both torrents before scanning (no files on disk yet).
        let (tx1, _rx1) = mpsc::channel(16);
        let added_v1 = catalog
            .add_torrent(v1_torrent_path.to_string_lossy().as_ref(), None, tx1)
            .await?;
        let v1_hash: [u8; 20] = hex::decode(&added_v1.info_hash)?.try_into().unwrap();
        assert_eq!(added_v1.pieces_have, 0);

        let (tx2, _rx2) = mpsc::channel(16);
        let added_v2 = catalog
            .add_torrent(v2_torrent_path.to_string_lossy().as_ref(), None, tx2)
            .await?;
        let v2_hash: [u8; 20] = hex::decode(&added_v2.info_hash)?.try_into().unwrap();
        assert_eq!(added_v2.pieces_have, 0);

        // Populate directory with:
        // 1. Renamed swiss-cheese v1 file (only piece 1 intact, pieces 0 & 2 zero holes)
        // 2. Renamed truncated v2 file (only piece 0 intact, file length = 1 piece instead of 3!)
        // 3. All-zero sparse file of same size (must NOT match)
        // 4. Unrelated file (must NOT match)
        let scan_dir = tmp.path().join("old_client");
        std::fs::create_dir_all(&scan_dir)?;

        let mut v1_swiss = vec![0u8; 3 * PIECE_LEN];
        v1_swiss[PIECE_LEN..2 * PIECE_LEN].copy_from_slice(&[0x22u8; PIECE_LEN]);
        std::fs::write(scan_dir.join("different_name_v1.part"), &v1_swiss)?;

        std::fs::write(scan_dir.join("renamed_trunc_v2.!qB"), &v2_real[..PIECE_LEN])?;
        std::fs::write(scan_dir.join("empty_sparse.bin"), vec![0u8; 3 * PIECE_LEN])?;
        std::fs::write(scan_dir.join("notes.txt"), b"totally unrelated")?;

        let (stx, _srx) = mpsc::channel(32);
        let scan_res = catalog
            .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx)
            .await?;
        assert_eq!(scan_res.files_found, 4);
        assert_eq!(scan_res.files_registered, 4);

        // Only the 2 matching files appear in list_matched_managed_files!
        let matched = db.list_matched_managed_files().await?;
        assert_eq!(matched.len(), 2);
        assert_eq!(db.count_managed_files().await?, 4);
        assert_eq!(db.count_matched_managed_files().await?, 2);

        // V1 torrent is partially seeding piece 1 only (1/3).
        assert_eq!(db.get_have_piece_indices(&v1_hash).await?, vec![1]);
        assert!(catalog.active_swarms.contains_key(&v1_hash));
        let v1_view = catalog.active_swarms[&v1_hash].current_view();
        assert!(!v1_view.serves(0) && v1_view.serves(1) && !v1_view.serves(2));

        // V2 torrent is partially seeding piece 0 only (1/3).
        assert_eq!(db.get_have_piece_indices(&v2_hash).await?, vec![0]);
        assert!(catalog.active_swarms.contains_key(&v2_hash));
        let v2_view = catalog.active_swarms[&v2_hash].current_view();
        assert!(v2_view.serves(0) && !v2_view.serves(1) && !v2_view.serves(2));

        // Later scan discovers a complete copy of v1 (under yet another name) ->
        // automatically upgrades binding and live SeedView from 1/3 to 3/3!
        let complete_dir = tmp.path().join("complete_backup");
        std::fs::create_dir_all(&complete_dir)?;
        std::fs::write(complete_dir.join("restored_copy.dat"), &v1_real)?;
        let (stx2, _srx2) = mpsc::channel(32);
        catalog
            .scan(&[complete_dir.to_string_lossy().into_owned()], false, &stx2)
            .await?;

        assert_eq!(db.get_have_piece_indices(&v1_hash).await?, vec![0, 1, 2]);
        let v1_view_after = catalog.active_swarms[&v1_hash].current_view();
        assert!(v1_view_after.serves(0) && v1_view_after.serves(1) && v1_view_after.serves(2));

        // Reverse order test: new catalog scans swiss-cheese files FIRST, then adds v1 & v2 torrents.
        let db2 = OwnDb::connect_in_memory().await?;
        let mut catalog2 = SeedCatalog::new(
            db2.clone(),
            SwarmRoutes::new(None),
            [3u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (stx3, _srx3) = mpsc::channel(32);
        catalog2
            .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx3)
            .await?;

        let (tx3, _rx3) = mpsc::channel(16);
        let rev_v1 = catalog2
            .add_torrent(v1_torrent_path.to_string_lossy().as_ref(), None, tx3)
            .await?;
        assert_eq!(rev_v1.pieces_have, 1);
        assert_eq!(rev_v1.pieces_total, 3);
        assert_eq!(rev_v1.state, "seeding");

        let (tx4, _rx4) = mpsc::channel(16);
        let rev_v2 = catalog2
            .add_torrent(v2_torrent_path.to_string_lossy().as_ref(), None, tx4)
            .await?;
        assert_eq!(rev_v2.pieces_have, 1);
        assert_eq!(rev_v2.pieces_total, 3);
        assert_eq!(rev_v2.state, "seeding");

        Ok(())
    }

    #[tokio::test]
    async fn scan_handles_truncated_v1_boundary_upgrade_relocation_and_explicit_data_dir()
    -> Result<()> {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        const PIECE_LEN: usize = 16_384;
        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;

        // 1. Multi-file v1 torrent: file0 = 20 KiB, file1 = 12 KiB (total 32 KiB, 2 pieces).
        //    Piece 0 = file0[0..16K], Piece 1 = file0[16K..20K] + file1[0..12K].
        let mut f0_good = vec![0x1Au8; PIECE_LEN];
        f0_good.extend_from_slice(&[0x1Bu8; 4_096]);
        let f1_good = vec![0x2Cu8; 12_288];
        let mut combined = f0_good.clone();
        combined.extend_from_slice(&f1_good);
        let pieces: Vec<u8> = combined.chunks(PIECE_LEN).flat_map(sha1_hash).collect();

        let make_file_entry = |name: &[u8], len: i64| {
            let mut d = HashMap::new();
            d.insert(b"length".to_vec(), Value::Int(len));
            d.insert(
                b"path".to_vec(),
                Value::List(vec![Value::Bytes(name.to_vec())]),
            );
            Value::Dict(d)
        };
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"pair".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
        info.insert(
            b"files".to_vec(),
            Value::List(vec![
                make_file_entry(b"first.bin", f0_good.len() as i64),
                make_file_entry(b"second.bin", f1_good.len() as i64),
            ]),
        );
        info.insert(b"pieces".to_vec(), Value::Bytes(pieces));
        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        let pair_torrent = tmp.path().join("pair.torrent");
        std::fs::write(
            &pair_torrent,
            serde_bencode::to_bytes(&Value::Dict(torrent))?,
        )?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [4u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );

        // Provide file0 with good first 16 KiB + corrupt final 4 KiB, and good file1 via data_dir.
        let mut f0_bad_tail = f0_good.clone();
        f0_bad_tail[PIECE_LEN + 10] ^= 0xFF;
        let init_dir = tmp.path().join("init");
        std::fs::create_dir_all(init_dir.join("pair"))?;
        std::fs::write(init_dir.join("pair").join("first.bin"), &f0_bad_tail)?;
        std::fs::write(init_dir.join("pair").join("second.bin"), &f1_good)?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(
                pair_torrent.to_string_lossy().as_ref(),
                Some(init_dir.to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let pair_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        // Piece 0 verifies, shared boundary piece 1 fails due to corrupt tail of file0.
        assert_eq!(db.get_have_piece_indices(&pair_hash).await?, vec![0]);

        // Now scan a directory with the GOOD file0 -> boundary check upgrades file0 -> 2/2 pieces!
        let fix_dir = tmp.path().join("fix");
        std::fs::create_dir_all(&fix_dir)?;
        std::fs::write(fix_dir.join("repaired_first.dat"), &f0_good)?;
        let (stx, _srx) = mpsc::channel(16);
        let scan_res = catalog
            .scan(&[fix_dir.to_string_lossy().into_owned()], false, &stx)
            .await?;
        assert!(scan_res.errors.is_empty());
        assert_eq!(db.get_have_piece_indices(&pair_hash).await?, vec![0, 1]);
        let view = catalog.active_swarms[&pair_hash].current_view();
        assert!(view.serves(0) && view.serves(1));

        // 2. Truncated v1 file (2-piece torrent, 1-piece truncated file) + relocated file with stale earlier path.
        let mut trunc_real = vec![0x51u8; PIECE_LEN];
        trunc_real.extend_from_slice(&[0x52u8; PIECE_LEN]);
        let trunc_pieces: Vec<u8> = trunc_real.chunks(PIECE_LEN).flat_map(sha1_hash).collect();
        let mut t_info = HashMap::new();
        t_info.insert(b"name".to_vec(), Value::Bytes(b"trunc.bin".to_vec()));
        t_info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
        t_info.insert(b"length".to_vec(), Value::Int(trunc_real.len() as i64));
        t_info.insert(b"pieces".to_vec(), Value::Bytes(trunc_pieces));
        let mut t_dict = HashMap::new();
        t_dict.insert(b"info".to_vec(), Value::Dict(t_info));
        let trunc_torrent = tmp.path().join("trunc.torrent");
        std::fs::write(
            &trunc_torrent,
            serde_bencode::to_bytes(&Value::Dict(t_dict))?,
        )?;

        let (tx2, _rx2) = mpsc::channel(16);
        let added_t = catalog
            .add_torrent(trunc_torrent.to_string_lossy().as_ref(), None, tx2)
            .await?;
        let trunc_hash: [u8; 20] = hex::decode(&added_t.info_hash)?.try_into().unwrap();
        assert_eq!(added_t.pieces_have, 0);

        // Register a copy at `/a_old/part.bin`, then delete it (leaving stale lexicographically earlier path),
        // write the same truncated content to `/z_new/part.bin`, and scan `/z_new`.
        let dir_a = tmp.path().join("a_old");
        let dir_z = tmp.path().join("z_new");
        std::fs::create_dir_all(&dir_a)?;
        std::fs::create_dir_all(&dir_z)?;
        let old_copy = dir_a.join("part.bin");
        let new_copy = dir_z.join("part.bin");
        std::fs::write(&old_copy, &trunc_real[..PIECE_LEN])?;
        catalog.register_file(&old_copy).await?;
        std::fs::remove_file(&old_copy)?;
        std::fs::write(&new_copy, &trunc_real[..PIECE_LEN])?;

        let (stx2, _srx2) = mpsc::channel(16);
        let res2 = catalog
            .scan(&[dir_z.to_string_lossy().into_owned()], false, &stx2)
            .await?;
        assert!(res2.errors.is_empty());
        assert_eq!(
            db.get_have_piece_indices(&trunc_hash).await?,
            vec![0],
            "truncated v1 file at z_new must match despite stale earlier a_old location"
        );
        let trunc_view = catalog.active_swarms[&trunc_hash].current_view();
        assert!(trunc_view.serves(0) && !trunc_view.serves(1));

        // 3. Explicit complete data_directory must outrank an already-registered managed partial!
        let db3 = OwnDb::connect_in_memory().await?;
        let mut cat3 = SeedCatalog::new(
            db3.clone(),
            SwarmRoutes::new(None),
            [5u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        // Register truncated 1/2 partial in managed_files first.
        cat3.register_file(&new_copy).await?;
        // Place complete 2/2 file in explicit data_directory.
        let complete_dd = tmp.path().join("explicit_complete");
        std::fs::create_dir_all(&complete_dd)?;
        std::fs::write(complete_dd.join("trunc.bin"), &trunc_real)?;

        let (tx3, _rx3) = mpsc::channel(16);
        let added3 = cat3
            .add_torrent(
                trunc_torrent.to_string_lossy().as_ref(),
                Some(complete_dd.to_string_lossy().as_ref()),
                tx3,
            )
            .await?;
        assert_eq!(
            added3.pieces_have, 2,
            "complete explicit data_directory file must beat managed partial match"
        );
        Ok(())
    }

    #[tokio::test]
    async fn scan_rejects_mismatched_hybrid_v2_digest_and_surfaces_error() -> Result<()> {
        use serde_bencode::value::Value;
        use sha2::{Digest, Sha256};

        let tmp = TempDir::new()?;
        let data = vec![0x6Au8; 16_384];
        let size = data.len() as i64;

        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"sample.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(16_384));
        info.insert(b"length".to_vec(), Value::Int(size));
        info.insert(b"pieces".to_vec(), Value::Bytes(sha1_hash(&data).to_vec()));
        info.insert(b"meta version".to_vec(), Value::Int(2));
        let info_bytes = serde_bencode::to_bytes(&Value::Dict(info))?;
        let hash = sha1_hash(&info_bytes);

        let mut catalog = test_catalog().await;
        let db = catalog.db.clone();
        let wrong_v2 = Sha256::digest(b"wrong v2 digest");
        db.upsert_torrent(
            &hash,
            "sample",
            16_384,
            size,
            &[],
            &[0; 20],
            0,
            Some(&info_bytes),
            Some(&wrong_v2),
            TorrentVersion::Hybrid,
        )
        .await?;
        db.insert_torrent_files(
            &hash,
            &[TorrentFile {
                file_index: 0,
                path: "sample.bin".into(),
                size,
                disk_path: String::new(),
                is_padding: false,
            }],
        )
        .await?;
        db.insert_torrent_pieces(&hash, &[sha1_hash(&data)]).await?;

        let scan_dir = tmp.path().join("scan");
        std::fs::create_dir_all(&scan_dir)?;
        std::fs::write(scan_dir.join("sample.bin"), &data)?;

        let (stx, _srx) = mpsc::channel(16);
        let scan_res = catalog
            .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx)
            .await?;

        assert!(
            scan_res
                .errors
                .iter()
                .any(|e| e.contains("hybrid identity validation failed")),
            "expected hybrid identity error in scan results, got: {:?}",
            scan_res.errors
        );
        assert!(db.get_have_piece_indices(&hash).await?.is_empty());
        assert!(!catalog.active_swarms.contains_key(&hash));
        Ok(())
    }

    #[tokio::test]
    async fn scan_preserves_paused_complete_slot_against_partial_copy_and_allows_resume()
    -> Result<()> {
        use serde_bencode::value::Value;

        const PIECE_LEN: usize = 16_384;
        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;

        let mut real = vec![0x31u8; PIECE_LEN];
        real.extend_from_slice(&[0x32u8; PIECE_LEN]);
        let pieces: Vec<u8> = real.chunks(PIECE_LEN).flat_map(sha1_hash).collect();
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"movie.bin".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
        info.insert(b"length".to_vec(), Value::Int(real.len() as i64));
        info.insert(b"pieces".to_vec(), Value::Bytes(pieces));
        let torrent_path = tmp.path().join("movie.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let complete_dir = tmp.path().join("complete");
        std::fs::create_dir_all(&complete_dir)?;
        let complete_path = complete_dir.join("movie.bin");
        std::fs::write(&complete_path, &real)?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [6u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(
                torrent_path.to_string_lossy().as_ref(),
                Some(complete_dir.to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 2);

        // Pause the complete file (clears torrent_files.disk_path, retains paused membership).
        let canonical_complete = tokio::fs::canonicalize(&complete_path).await?;
        catalog
            .stop_file(&canonical_complete.to_string_lossy())
            .await?;
        assert_eq!(db.count_have_pieces(&hash).await?.0, 0);
        assert!(!catalog.active_swarms.contains_key(&hash));

        // Scan a different file containing only piece 0 (partial copy).
        let partial_dir = tmp.path().join("partial");
        std::fs::create_dir_all(&partial_dir)?;
        std::fs::write(partial_dir.join("movie.part"), &real[..PIECE_LEN])?;

        let (stx, _srx) = mpsc::channel(16);
        let scan_res = catalog
            .scan(&[partial_dir.to_string_lossy().into_owned()], false, &stx)
            .await?;
        assert!(scan_res.errors.is_empty());
        assert_eq!(
            db.count_have_pieces(&hash).await?.0,
            0,
            "scanning a partial copy must NOT overwrite a paused complete slot"
        );
        assert!(!catalog.active_swarms.contains_key(&hash));

        // Resuming the paused file restores full 2/2 seeding.
        let resumed = catalog
            .resume_file(&canonical_complete.to_string_lossy())
            .await?;
        assert_eq!(resumed, vec![hex::encode(hash)]);
        assert_eq!(db.get_have_piece_indices(&hash).await?, vec![0, 1]);
        assert!(catalog.active_swarms.contains_key(&hash));
        Ok(())
    }

    #[tokio::test]
    async fn scan_boundary_tie_breaking_scores_all_interior_candidates_in_both_orders() -> Result<()>
    {
        use serde_bencode::value::Value;

        const PIECE_LEN: usize = 16_384;
        let tmp = TempDir::new()?;

        let mut f0_good = vec![0x4Au8; PIECE_LEN];
        f0_good.extend_from_slice(&[0x4Bu8; 4_096]);
        let f1_good = vec![0x4Cu8; 12_288];
        let mut combined = f0_good.clone();
        combined.extend_from_slice(&f1_good);
        let pieces: Vec<u8> = combined.chunks(PIECE_LEN).flat_map(sha1_hash).collect();

        let make_entry = |name: &[u8], len: i64| {
            Value::Dict(HashMap::from([
                (b"length".to_vec(), Value::Int(len)),
                (
                    b"path".to_vec(),
                    Value::List(vec![Value::Bytes(name.to_vec())]),
                ),
            ]))
        };
        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"tie".to_vec())),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (
                b"files".to_vec(),
                Value::List(vec![
                    make_entry(b"first.bin", f0_good.len() as i64),
                    make_entry(b"second.bin", f1_good.len() as i64),
                ]),
            ),
            (b"pieces".to_vec(), Value::Bytes(pieces)),
        ]);
        let torrent_path = tmp.path().join("tie.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let mut f0_bad_init = f0_good.clone();
        f0_bad_init[PIECE_LEN + 1] ^= 0xFF;
        let mut f0_bad_alt = f0_good.clone();
        f0_bad_alt[PIECE_LEN + 2] ^= 0xAA;

        // Test both lexicographic candidate orders (corrupt-first AND good-first),
        // both when upgrading an existing bound bad file AND when starting unbound.
        for (case_idx, (corrupt_name, good_name, start_bound)) in [
            ("a_corrupt.bin", "z_good.bin", true),
            ("z_corrupt.bin", "a_good.bin", true),
            ("a_corrupt.bin", "z_good.bin", false),
            ("z_corrupt.bin", "a_good.bin", false),
        ]
        .into_iter()
        .enumerate()
        {
            let db = OwnDb::connect_in_memory().await?;
            let mut catalog = SeedCatalog::new(
                db.clone(),
                SwarmRoutes::new(None),
                [7u8; 20],
                None,
                Arc::new(TrackerClient::new()),
            );

            let init_dir = tmp.path().join(format!("init_{case_idx}"));
            std::fs::create_dir_all(init_dir.join("tie"))?;
            if start_bound {
                std::fs::write(init_dir.join("tie").join("first.bin"), &f0_bad_init)?;
            }
            std::fs::write(init_dir.join("tie").join("second.bin"), &f1_good)?;

            let (tx, _rx) = mpsc::channel(16);
            let added = catalog
                .add_torrent(
                    torrent_path.to_string_lossy().as_ref(),
                    Some(init_dir.to_string_lossy().as_ref()),
                    tx,
                )
                .await?;
            let hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
            assert_eq!(added.pieces_have, if start_bound { 1 } else { 0 });

            let scan_dir = tmp.path().join(format!("scan_{case_idx}"));
            std::fs::create_dir_all(&scan_dir)?;
            std::fs::write(scan_dir.join(corrupt_name), &f0_bad_alt)?;
            std::fs::write(scan_dir.join(good_name), &f0_good)?;

            let (stx, _srx) = mpsc::channel(16);
            let scan_res = catalog
                .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx)
                .await?;
            assert!(scan_res.errors.is_empty());
            assert_eq!(
                db.get_have_piece_indices(&hash).await?,
                vec![0, 1],
                "case {case_idx} (corrupt={corrupt_name}, good={good_name}, bound={start_bound}): good tail must win"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn scan_relocates_complete_file_moved_to_new_directory() -> Result<()> {
        use serde_bencode::value::Value;

        const PIECE_LEN: usize = 16_384;
        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;

        let data = vec![0x88u8; 2 * PIECE_LEN];
        let pieces: Vec<u8> = data.chunks(PIECE_LEN).flat_map(sha1_hash).collect();
        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"moved.bin".to_vec())),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (b"length".to_vec(), Value::Int(data.len() as i64)),
            (b"pieces".to_vec(), Value::Bytes(pieces)),
        ]);
        let torrent_path = tmp.path().join("moved.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let dir_a = tmp.path().join("dir_a");
        let dir_b = tmp.path().join("dir_b");
        std::fs::create_dir_all(&dir_a)?;
        std::fs::create_dir_all(&dir_b)?;
        let path_a = dir_a.join("moved.bin");
        let path_b = dir_b.join("renamed_moved.bin");
        std::fs::write(&path_a, &data)?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [8u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(
                torrent_path.to_string_lossy().as_ref(),
                Some(dir_a.to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 2);

        // Move on the same filesystem (preserves inode -> AlreadyKnown during scan!).
        std::fs::rename(&path_a, &path_b)?;
        let canonical_b = tokio::fs::canonicalize(&path_b).await?;

        let (stx, _srx) = mpsc::channel(16);
        let scan_res = catalog
            .scan(&[dir_b.to_string_lossy().into_owned()], false, &stx)
            .await?;
        assert!(scan_res.errors.is_empty());

        let layout = db
            .get_torrent_layout(&hash, TorrentVersion::V1Only, PIECE_LEN as i64)
            .await?;
        assert_eq!(
            layout.files[0].disk_path, canonical_b,
            "relocated complete file must rebind to its newly scanned location"
        );
        assert_eq!(db.get_have_piece_indices(&hash).await?, vec![0, 1]);
        let matched = db.list_matched_managed_files().await?;
        assert_eq!(matched.len(), 1);
        let paths: Vec<&str> = matched[0].2.iter().map(|l| l.path.as_str()).collect();
        assert_eq!(
            paths,
            vec![canonical_b.to_string_lossy().as_ref()],
            "vanished old location must be pruned from Matched Files on relocation"
        );
        let view = catalog.active_swarms[&hash].current_view();
        assert!(view.serves(0) && view.serves(1));
        Ok(())
    }

    #[tokio::test]
    async fn scan_surfaces_malformed_merkle_proof_error_while_matching_valid_v1_torrent()
    -> Result<()> {
        use serde_bencode::value::Value;

        const PIECE_LEN: usize = 16_384;
        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;

        // Insert a malformed stored Merkle torrent (invalid bencode info_dict).
        let bad_hash = [0xABu8; 20];
        db.upsert_torrent(
            &bad_hash,
            "broken-merkle",
            PIECE_LEN as i64,
            PIECE_LEN as i64,
            &[],
            &[0; 20],
            0,
            Some(b"not-valid-bencode"),
            None,
            TorrentVersion::Merkle,
        )
        .await?;
        db.insert_torrent_files(
            &bad_hash,
            &[TorrentFile {
                file_index: 0,
                path: "broken.bin".into(),
                size: PIECE_LEN as i64,
                disk_path: String::new(),
                is_padding: false,
            }],
        )
        .await?;

        // Add a valid v1 torrent.
        let valid_data = vec![0x99u8; PIECE_LEN];
        let v1_info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"good.bin".to_vec())),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (b"length".to_vec(), Value::Int(valid_data.len() as i64)),
            (
                b"pieces".to_vec(),
                Value::Bytes(sha1_hash(&valid_data).to_vec()),
            ),
        ]);
        let v1_torrent = tmp.path().join("good.torrent");
        std::fs::write(
            &v1_torrent,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(v1_info),
            )])))?,
        )?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [9u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(v1_torrent.to_string_lossy().as_ref(), None, tx)
            .await?;
        let good_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 0);

        let scan_dir = tmp.path().join("scan");
        std::fs::create_dir_all(&scan_dir)?;
        std::fs::write(scan_dir.join("renamed_good.dat"), &valid_data)?;

        let (stx, _srx) = mpsc::channel(16);
        let scan_res = catalog
            .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx)
            .await?;
        assert!(
            scan_res
                .errors
                .iter()
                .any(|e| e.contains(&hex::encode(bad_hash)) && e.contains("verification proof")),
            "expected contextual proof failure error for malformed Merkle torrent, got: {:?}",
            scan_res.errors
        );
        assert_eq!(
            db.get_have_piece_indices(&good_hash).await?,
            vec![0],
            "healthy v1 torrent must still match and verify despite malformed sibling torrent"
        );
        assert!(catalog.active_swarms.contains_key(&good_hash));
        Ok(())
    }

    #[tokio::test]
    async fn scan_matches_hybrid_swiss_cheese_and_caches_unrelated_equal_size_misses() -> Result<()>
    {
        use crate::bep::bep_0052::merkle::merkle_root;
        use serde_bencode::value::Value;

        const PIECE_LEN: usize = 16_384;
        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;

        // 3-piece hybrid torrent (48 KiB).
        let mut hybrid_real = vec![0xA1u8; PIECE_LEN];
        hybrid_real.extend_from_slice(&[0xB2u8; PIECE_LEN]);
        hybrid_real.extend_from_slice(&[0xC3u8; PIECE_LEN]);
        let v1_pieces: Vec<u8> = hybrid_real.chunks(PIECE_LEN).flat_map(sha1_hash).collect();
        let v2_root = merkle_root(&hybrid_real);
        let v2_layer = [
            merkle_root(&hybrid_real[..PIECE_LEN]),
            merkle_root(&hybrid_real[PIECE_LEN..2 * PIECE_LEN]),
            merkle_root(&hybrid_real[2 * PIECE_LEN..]),
        ]
        .concat();

        let leaf = Value::Dict(HashMap::from([
            (b"length".to_vec(), Value::Int(hybrid_real.len() as i64)),
            (b"pieces root".to_vec(), Value::Bytes(v2_root.to_vec())),
        ]));
        let file_tree = Value::Dict(HashMap::from([(
            b"hybrid.bin".to_vec(),
            Value::Dict(HashMap::from([(Vec::new(), leaf)])),
        )]));
        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"hybrid.bin".to_vec())),
            (b"meta version".to_vec(), Value::Int(2)),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (b"length".to_vec(), Value::Int(hybrid_real.len() as i64)),
            (b"pieces".to_vec(), Value::Bytes(v1_pieces)),
            (b"file tree".to_vec(), file_tree),
        ]);
        let layers = HashMap::from([(v2_root.to_vec(), Value::Bytes(v2_layer))]);
        let torrent_path = tmp.path().join("hybrid.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([
                (b"info".to_vec(), Value::Dict(info)),
                (b"piece layers".to_vec(), Value::Dict(layers)),
            ])))?,
        )?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [10u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(torrent_path.to_string_lossy().as_ref(), None, tx)
            .await?;
        let hybrid_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        assert_eq!(added.pieces_have, 0);

        // Write a swiss-cheese hybrid copy (only piece 1 intact) + 4 unrelated equal-size files.
        let scan_dir = tmp.path().join("scan");
        std::fs::create_dir_all(&scan_dir)?;
        let mut swiss = vec![0u8; 3 * PIECE_LEN];
        swiss[PIECE_LEN..2 * PIECE_LEN].copy_from_slice(&[0xB2u8; PIECE_LEN]);
        std::fs::write(scan_dir.join("hybrid_partial.part"), &swiss)?;
        for i in 0u8..4 {
            std::fs::write(
                scan_dir.join(format!("unrelated_{i}.bin")),
                vec![0xD0 + i; 3 * PIECE_LEN],
            )?;
        }

        let (stx, _srx) = mpsc::channel(32);
        let scan_res = catalog
            .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx)
            .await?;
        assert!(scan_res.errors.is_empty());
        assert_eq!(db.get_have_piece_indices(&hybrid_hash).await?, vec![1]);
        assert!(catalog.active_swarms.contains_key(&hybrid_hash));
        let view = catalog.active_swarms[&hybrid_hash].current_view();
        assert!(!view.serves(0) && view.serves(1) && !view.serves(2));

        // All 4 unrelated equal-size files were cached as deterministic index misses.
        assert_eq!(
            catalog.scan_miss_cache.len(),
            4,
            "unrelated equal-size files must be recorded in scan_miss_cache"
        );
        // Rescanning the same directory stays clean and keeps the miss cache populated.
        let (stx2, _srx2) = mpsc::channel(32);
        let rescan = catalog
            .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx2)
            .await?;
        assert!(rescan.errors.is_empty());
        assert_eq!(db.get_have_piece_indices(&hybrid_hash).await?, vec![1]);
        Ok(())
    }

    #[tokio::test]
    async fn scan_boundary_scoring_uses_same_scan_neighbor_and_partial_ties() -> Result<()> {
        use serde_bencode::value::Value;

        const PIECE_LEN: usize = 16_384;
        let tmp = TempDir::new()?;

        let make_entry = |name: &[u8], len: i64| {
            Value::Dict(HashMap::from([
                (b"length".to_vec(), Value::Int(len)),
                (
                    b"path".to_vec(),
                    Value::List(vec![Value::Bytes(name.to_vec())]),
                ),
            ]))
        };

        // 1. Both neighboring files initially unbound, discovered in the SAME scan.
        //    file0 = 20 KiB (piece 0 + 4 KiB of piece 1), file1 = 28 KiB (12 KiB of piece 1 + piece 2).
        let mut f0_good = vec![0x11u8; PIECE_LEN];
        f0_good.extend_from_slice(&[0x12u8; 4_096]);
        let mut f1_good = vec![0x21u8; 12_288];
        f1_good.extend_from_slice(&[0x22u8; PIECE_LEN]);
        let mut combined = f0_good.clone();
        combined.extend_from_slice(&f1_good);
        let pieces: Vec<u8> = combined.chunks(PIECE_LEN).flat_map(sha1_hash).collect();

        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"both_unbound".to_vec())),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (
                b"files".to_vec(),
                Value::List(vec![
                    make_entry(b"first.bin", f0_good.len() as i64),
                    make_entry(b"second.bin", f1_good.len() as i64),
                ]),
            ),
            (b"pieces".to_vec(), Value::Bytes(pieces)),
        ]);
        let t_path = tmp.path().join("both_unbound.torrent");
        std::fs::write(
            &t_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        let mut f0_bad = f0_good.clone();
        f0_bad[PIECE_LEN + 5] ^= 0xFF;

        for (idx, (bad_name, good_name)) in
            [("a_bad.bin", "z_good.bin"), ("z_bad.bin", "a_good.bin")]
                .into_iter()
                .enumerate()
        {
            let db = OwnDb::connect_in_memory().await?;
            let mut catalog = SeedCatalog::new(
                db.clone(),
                SwarmRoutes::new(None),
                [11u8; 20],
                None,
                Arc::new(TrackerClient::new()),
            );
            let (tx, _rx) = mpsc::channel(16);
            let added = catalog
                .add_torrent(t_path.to_string_lossy().as_ref(), None, tx)
                .await?;
            let hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
            assert_eq!(added.pieces_have, 0);

            let scan_dir = tmp.path().join(format!("same_scan_{idx}"));
            std::fs::create_dir_all(&scan_dir)?;
            std::fs::write(scan_dir.join(bad_name), &f0_bad)?;
            std::fs::write(scan_dir.join(good_name), &f0_good)?;
            std::fs::write(scan_dir.join("neighbor.dat"), &f1_good)?;

            let (stx, _srx) = mpsc::channel(16);
            let res = catalog
                .scan(&[scan_dir.to_string_lossy().into_owned()], false, &stx)
                .await?;
            assert!(res.errors.is_empty());
            assert_eq!(
                db.get_have_piece_indices(&hash).await?,
                vec![0, 1, 2],
                "case {idx}: same-scan neighbor must break tie for good tail"
            );
        }

        // 2. Partial-ranked tie with shared boundary:
        //    file0 = 36 KiB (piece 0, piece 1, 4 KiB of piece 2), file1 = 12 KiB (rest of piece 2).
        let mut p_f0 = vec![0x31u8; PIECE_LEN];
        p_f0.extend_from_slice(&[0x32u8; PIECE_LEN]);
        p_f0.extend_from_slice(&[0x33u8; 4_096]);
        let p_f1 = vec![0x44u8; 12_288];
        let mut p_stream = p_f0.clone();
        p_stream.extend_from_slice(&p_f1);
        let p_pieces: Vec<u8> = p_stream.chunks(PIECE_LEN).flat_map(sha1_hash).collect();
        let p_info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"partial_tie".to_vec())),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (
                b"files".to_vec(),
                Value::List(vec![
                    make_entry(b"a.bin", p_f0.len() as i64),
                    make_entry(b"b.bin", p_f1.len() as i64),
                ]),
            ),
            (b"pieces".to_vec(), Value::Bytes(p_pieces)),
        ]);
        let p_torrent = tmp.path().join("partial_tie.torrent");
        std::fs::write(
            &p_torrent,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(p_info),
            )])))?,
        )?;

        let db = OwnDb::connect_in_memory().await?;
        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [12u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let init_dir = tmp.path().join("p_init");
        std::fs::create_dir_all(init_dir.join("partial_tie"))?;
        std::fs::write(init_dir.join("partial_tie").join("b.bin"), &p_f1)?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(
                p_torrent.to_string_lossy().as_ref(),
                Some(init_dir.to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let p_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();

        // Two partial copies: both have piece 0 intact and piece 1 zeroed (Partial 1/2),
        // one has corrupt 4 KiB tail and one has good 4 KiB tail.
        let mut partial_bad_tail = p_f0.clone();
        partial_bad_tail[PIECE_LEN..2 * PIECE_LEN].fill(0);
        partial_bad_tail[2 * PIECE_LEN + 3] ^= 0xFF;

        let mut partial_good_tail = p_f0.clone();
        partial_good_tail[PIECE_LEN..2 * PIECE_LEN].fill(0);

        let p_scan = tmp.path().join("p_scan");
        std::fs::create_dir_all(&p_scan)?;
        std::fs::write(p_scan.join("a_corrupt_tail.part"), &partial_bad_tail)?;
        std::fs::write(p_scan.join("z_good_tail.part"), &partial_good_tail)?;

        let (stx, _srx) = mpsc::channel(16);
        let res = catalog
            .scan(&[p_scan.to_string_lossy().into_owned()], false, &stx)
            .await?;
        assert!(res.errors.is_empty());
        assert_eq!(
            db.get_have_piece_indices(&p_hash).await?,
            vec![0, 2],
            "Partial tie with shared boundary must pick the copy that verifies piece 2"
        );
        Ok(())
    }

    #[tokio::test]
    async fn attach_preserves_paused_slot_and_rejects_mismatched_hybrid_before_reset() -> Result<()>
    {
        use serde_bencode::value::Value;
        use sha2::{Digest, Sha256};

        const PIECE_LEN: usize = 16_384;
        let tmp = TempDir::new()?;

        // 1. Mismatched hybrid info_hash_v2: attach must fail BEFORE resetting existing credit!
        let data = vec![0x77u8; PIECE_LEN];
        let size = data.len() as i64;
        let orig_path = tmp.path().join("orig.bin");
        std::fs::write(&orig_path, &data)?;

        let mut h_info = HashMap::new();
        h_info.insert(b"name".to_vec(), Value::Bytes(b"orig.bin".to_vec()));
        h_info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
        h_info.insert(b"length".to_vec(), Value::Int(size));
        h_info.insert(b"pieces".to_vec(), Value::Bytes(sha1_hash(&data).to_vec()));
        h_info.insert(b"meta version".to_vec(), Value::Int(2));
        let info_bytes = serde_bencode::to_bytes(&Value::Dict(h_info))?;
        let hybrid_hash = sha1_hash(&info_bytes);

        let mut catalog = test_catalog().await;
        let db = catalog.db.clone();
        let wrong_v2 = Sha256::digest(b"wrong-v2");
        db.upsert_torrent(
            &hybrid_hash,
            "orig",
            PIECE_LEN as i64,
            size,
            &[],
            &[0; 20],
            0,
            Some(&info_bytes),
            Some(&wrong_v2),
            TorrentVersion::Hybrid,
        )
        .await?;
        db.insert_torrent_files(
            &hybrid_hash,
            &[TorrentFile {
                file_index: 0,
                path: "orig.bin".into(),
                size,
                disk_path: orig_path.to_string_lossy().into_owned(),
                is_padding: false,
            }],
        )
        .await?;
        db.insert_torrent_pieces(&hybrid_hash, &[sha1_hash(&data)])
            .await?;
        db.mark_pieces_have(&hybrid_hash, &[0]).await?;

        let err = match catalog
            .attach_paths(&hybrid_hash, &[tmp.path().to_string_lossy().into_owned()])
            .await
        {
            Ok(_) => panic!("expected hybrid validation conflict error"),
            Err(err) => err,
        };
        assert!(matches!(
            err.downcast_ref::<CatalogError>(),
            Some(CatalogError::Conflict(_))
        ));
        assert_eq!(
            db.get_have_piece_indices(&hybrid_hash).await?,
            vec![0],
            "failed hybrid validation in attach must preserve prior piece credit"
        );

        // 2. Paused complete v1 slot: attach on truncated copy must NOT overwrite it.
        let mut v1_real = vec![0x91u8; PIECE_LEN];
        v1_real.extend_from_slice(&[0x92u8; PIECE_LEN]);
        let v1_pieces: Vec<u8> = v1_real.chunks(PIECE_LEN).flat_map(sha1_hash).collect();
        let v1_info = HashMap::from([
            (
                b"name".to_vec(),
                Value::Bytes(b"paused_attach.bin".to_vec()),
            ),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (b"length".to_vec(), Value::Int(v1_real.len() as i64)),
            (b"pieces".to_vec(), Value::Bytes(v1_pieces)),
        ]);
        let v1_torrent = tmp.path().join("paused_attach.torrent");
        std::fs::write(
            &v1_torrent,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(v1_info),
            )])))?,
        )?;
        let full_dir = tmp.path().join("full");
        std::fs::create_dir_all(&full_dir)?;
        let full_path = full_dir.join("paused_attach.bin");
        std::fs::write(&full_path, &v1_real)?;

        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(
                v1_torrent.to_string_lossy().as_ref(),
                Some(full_dir.to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        let v1_hash: [u8; 20] = hex::decode(&added.info_hash)?.try_into().unwrap();
        let canonical_full = tokio::fs::canonicalize(&full_path).await?;
        catalog.stop_file(&canonical_full.to_string_lossy()).await?;

        let trunc_dir = tmp.path().join("trunc");
        std::fs::create_dir_all(&trunc_dir)?;
        std::fs::write(trunc_dir.join("trunc.part"), &v1_real[..PIECE_LEN])?;

        let att = catalog
            .attach_paths(&v1_hash, &[trunc_dir.to_string_lossy().into_owned()])
            .await?;
        assert_eq!(att.files_resolved, 0);
        assert_eq!(att.pieces_have, 0);

        let resumed = catalog
            .resume_file(&canonical_full.to_string_lossy())
            .await?;
        assert_eq!(resumed, vec![hex::encode(v1_hash)]);
        assert_eq!(db.get_have_piece_indices(&v1_hash).await?, vec![0, 1]);
        Ok(())
    }

    #[tokio::test]
    async fn merkle_unverified_explicit_fallback_stays_out_of_matched_files() -> Result<()> {
        use serde_bencode::value::Value;

        const PIECE_LEN: usize = 16_384;
        let db = OwnDb::connect_in_memory().await?;
        let tmp = TempDir::new()?;

        let real = vec![0x5Au8; PIECE_LEN];
        let root_hash = sha1_hash(&real);
        let info = HashMap::from([
            (b"name".to_vec(), Value::Bytes(b"merkle.bin".to_vec())),
            (b"piece length".to_vec(), Value::Int(PIECE_LEN as i64)),
            (b"length".to_vec(), Value::Int(real.len() as i64)),
            (b"root hash".to_vec(), Value::Bytes(root_hash.to_vec())),
        ]);
        let torrent_path = tmp.path().join("merkle.torrent");
        std::fs::write(
            &torrent_path,
            serde_bencode::to_bytes(&Value::Dict(HashMap::from([(
                b"info".to_vec(),
                Value::Dict(info),
            )])))?,
        )?;

        // Supply an unrelated same-size file under the expected name in data_directory.
        let dd = tmp.path().join("dd");
        std::fs::create_dir_all(&dd)?;
        std::fs::write(dd.join("merkle.bin"), vec![0xFFu8; PIECE_LEN])?;

        let mut catalog = SeedCatalog::new(
            db.clone(),
            SwarmRoutes::new(None),
            [13u8; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (tx, _rx) = mpsc::channel(16);
        let added = catalog
            .add_torrent(
                torrent_path.to_string_lossy().as_ref(),
                Some(dd.to_string_lossy().as_ref()),
                tx,
            )
            .await?;
        assert_eq!(added.pieces_have, 0);
        assert_eq!(
            db.count_matched_managed_files().await?,
            0,
            "unverified BEP 30 Merkle fallback must NOT appear in matched_files count"
        );
        assert!(
            db.list_matched_managed_files().await?.is_empty(),
            "unverified BEP 30 Merkle fallback must NOT appear in Matched Files listing"
        );
        Ok(())
    }
}
