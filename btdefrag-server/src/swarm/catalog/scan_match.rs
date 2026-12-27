//! File-driven matching. The catalog prepares the inputs and owns publication.
//! Only immutable evidence and a database handle go to the search task.
use super::*;
use crate::db::own::{
    MatchableTorrentFile,
    discovery::Refresh,
    matching::{ChangeTime, Neighbors, Rechecked, ScanCandidate, VerificationRead, WholeFile},
};
use std::collections::HashSet;

mod snapshot;
use snapshot::Snapshot;

type Topic = [u8; 20];

#[derive(Default, Clone, PartialEq, Eq)]
pub(super) struct Excluded(HashSet<PathBuf>);

impl Excluded {
    pub(super) fn contains(&self, path: &str) -> bool {
        std::path::Path::new(path)
            .ancestors()
            .any(|p| self.0.contains(p))
    }

    pub(super) async fn outstanding(db: &OwnDb) -> Result<HashMap<Topic, Arc<Self>>> {
        let mut by_topic = HashMap::<Topic, Self>::new();
        for (topic, path) in db.outstanding_detaches().await? {
            by_topic.entry(topic).or_default().0.insert(path.into());
        }
        Ok(by_topic
            .into_iter()
            .map(|(topic, paths)| (topic, Arc::new(paths)))
            .collect())
    }
}

/// A failed DB operation can leave a winner with no verification receipt.
/// Keep the original run in that case, but never retain it just because a
/// candidate disappeared, a binding lost a race or a proof did not match.
#[derive(Default)]
struct Interruption(Option<anyhow::Error>);

impl Interruption {
    fn infrastructure(&mut self, error: anyhow::Error) {
        if error.is::<sqlx::Error>() || error.is::<tokio::task::JoinError>() {
            self.0.get_or_insert(error);
        }
    }
}

pub(in crate::swarm) struct Reconciliation {
    seen: Arc<Vec<(i64, String)>>,
    interrupted: Interruption,
    result: ScanResult,
    early: bool,
    changed: Vec<Refresh>,
    detached: HashMap<Topic, Arc<Excluded>>,
}

impl Reconciliation {
    pub(in crate::swarm) async fn early(
        run: crate::db::own::discovery::Discovery,
        files: Vec<(i64, String)>,
    ) -> Result<Self> {
        let result = ScanResult {
            seen_files: files,
            pending: Some(run),
            ..Default::default()
        };
        Self::load(result, true).await
    }

    async fn load(mut result: ScanResult, early: bool) -> Result<Self> {
        let mut pass = Self {
            seen: Arc::new(std::mem::take(&mut result.seen_files)),
            result,
            early,
            interrupted: Default::default(),
            changed: Vec::new(),
            detached: HashMap::new(),
        };
        if let Some(run) = &pass.result.pending {
            for (topic, path) in run.detached_paths().await? {
                pass.detached(topic, [path]);
            }
        }
        Ok(pass)
    }
    // A topic-scoped detach can leave the same path in the shared library.
    // Exclude only that path/subtree for that topic, not its other candidates.
    pub(in crate::swarm) fn detached(
        &mut self,
        topic: Topic,
        paths: impl IntoIterator<Item = String>,
    ) {
        Arc::make_mut(self.detached.entry(topic).or_default())
            .0
            .extend(paths.into_iter().map(PathBuf::from));
    }
}

impl Evidence {
    pub(in crate::swarm) fn affected(&self, topics: &HashSet<Topic>) -> bool {
        !self.dependencies.is_disjoint(topics)
    }
}

struct TargetMeta {
    info_hash: Topic,
    slot: MatchableTorrentFile,
    excluded: Option<Arc<Excluded>>,
    proof: Arc<CandidateProof>,
    is_active_swarm: bool,
    has_shared_boundary: bool,
}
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

pub(in crate::swarm) struct Search {
    dependencies: HashSet<Topic>,
    db: OwnDb,
    candidates: Arc<Vec<ScanCandidate>>,
    metas: Arc<Vec<TargetMeta>>,
    indexed: Vec<IndexedTarget>,
    early: bool,
    cached_misses: Arc<HashMap<i64, u64>>,
    index_fingerprint: u64,
}

pub(in crate::swarm) struct Evidence {
    dependencies: HashSet<Topic>,
    interrupted: Interruption,
    candidates: Arc<Vec<ScanCandidate>>,
    metas: Arc<Vec<TargetMeta>>,
    winners: HashMap<usize, (usize, MatchOutcome)>,
    changes: HashMap<usize, ChangeTime>,
    neighbors: HashMap<Topic, Neighbors>,
    // Includes neighboring slots skipped by the index as already complete.
    boundaries: Vec<(usize, TorrentLayout)>,
    new_misses: Vec<i64>,
    index_fingerprint: u64,
    errors: Vec<String>,
}

impl Evidence {
    fn next_topic(&self) -> Option<Topic> {
        self.winners
            .keys()
            .min()
            .map(|&id| self.metas[id].info_hash)
    }

    async fn credit_topic(&mut self, db: &OwnDb, pass: &mut Reconciliation) -> Result<bool> {
        let Some(topic) = self.next_topic() else {
            return Ok(false);
        };
        let prior = self.neighbors.remove(&topic);
        let mut files = Vec::new();
        for (&id, &(index, outcome)) in &self.winners {
            let meta = &self.metas[id];
            if meta.info_hash != topic {
                continue;
            }
            if (prior.is_none()
                && (meta.is_active_swarm || meta.slot.torrent_state != TorrentState::Registered))
                || meta.slot.meta_version != TorrentVersion::V1Only
                || files.len() == 32
            {
                return Ok(false);
            }
            let candidate = &self.candidates[index];
            let Some(pieces) = meta
                .proof
                .whole_v1(meta.slot.file_offset, candidate.size, outcome)
            else {
                return Ok(false);
            };
            let Some(&before) = self.changes.get(&index) else {
                return Ok(false);
            };
            files.push(WholeFile {
                candidate,
                slot: &meta.slot,
                before,
                pieces,
            });
        }
        if !WholeFile::publish(db, pass.result.pending.as_ref(), &files, prior.as_ref()).await? {
            return Ok(false);
        }
        self.winners
            .retain(|&id, _| self.metas[id].info_hash != topic);
        pass.changed.push(Refresh::inline(topic));
        pass.result.errors.append(&mut self.errors);
        Ok(true)
    }

    pub(in crate::swarm) fn has_winners(&self) -> bool {
        !self.winners.is_empty()
    }
}

impl SeedCatalog {
    /// Match freshly-scanned `(file_id, canonical_path)` pairs against all unbound or
    /// currently-incomplete torrent files using `PieceIndex`.
    ///
    /// Already DB-complete bindings are skipped without disk I/O unless a scanned
    /// file matches the same `file_id` at a new location and the bound path is gone
    /// (relocated complete file). Paused slots and zero-byte entries are never
    /// auto-replaced. Per-torrent proof/validation/layout/binding errors are
    /// recorded once per torrent so healthy torrents continue matching and refreshing.
    pub(in crate::swarm) async fn prepare_scan_search(
        &self,
        pass: &mut Reconciliation,
    ) -> Result<Option<Search>> {
        let snapshot = self.scan_snapshot(pass).await?;
        self.prepare_snapshot(pass, snapshot).await
    }

    pub(in crate::swarm) fn scan_snapshot(
        &self,
        pass: &Reconciliation,
    ) -> impl Future<Output = Result<Snapshot>> + Send + 'static + use<> {
        let db = self.db.clone();
        let seen = Arc::clone(&pass.seen);
        let early = pass.early;
        async move { Snapshot::load(&db, &seen, early).await }
    }

    pub(in crate::swarm) async fn prepare_snapshot(
        &self,
        pass: &mut Reconciliation,
        snapshot: Snapshot,
    ) -> Result<Option<Search>> {
        let Snapshot {
            dependencies,
            candidates,
            relocations,
            targets,
            index_fingerprint,
            interrupted,
            errors: mut read_errors,
        } = snapshot;
        if let Some(error) = interrupted.0 {
            pass.interrupted.0.get_or_insert(error);
        }
        let changed_topics = &mut pass.changed;
        let errors = &mut pass.result.errors;
        errors.append(&mut read_errors);

        for (hash_arr, entry, index) in &relocations {
            let hash_arr = *hash_arr;
            let candidate = &candidates[*index];
            // Fast check: if the bound file_id was freshly scanned at a new path and
            // the previously bound location is confirmed absent on disk, rebind it
            // and remove the vanished location so Matched Files shows only live paths.
            if let (Some(bound_id), Some(cur_path)) =
                (entry.bound_file_id, entry.current_disk_path.as_deref())
                && !pass
                    .detached
                    .get(&hash_arr)
                    .is_some_and(|paths| paths.contains(&candidate.disk_path))
            {
                let new_path = &candidate.disk_path;
                match tokio::fs::try_exists(cur_path).await {
                    Ok(false) => {
                        match candidate
                            .bind(&self.db, entry, pass.result.pending.as_ref())
                            .await
                        {
                            Ok((refresh, _)) => {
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
                                if pass.result.pending.is_none() {
                                    changed_topics.push(refresh);
                                }
                            }
                            Err(e) => {
                                errors.push(format!(
                                    "{}: relocate binding failed for {}:{}: {e:#}",
                                    new_path,
                                    hex::encode(hash_arr),
                                    entry.file_index
                                ));
                                pass.interrupted.infrastructure(e);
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
        }

        let mut metas = Vec::with_capacity(targets.len());
        let mut indexed = Vec::with_capacity(targets.len());
        for target in targets {
            let entry = target.slot;
            let hash_arr = target.info_hash;
            let proof = target.proof;
            let target_id = metas.len();
            indexed.push(IndexedTarget {
                target_id,
                file_index: entry.file_index,
                file_offset: entry.file_offset,
                file_size: entry.size,
                proof: Arc::clone(&proof),
            });
            metas.push(TargetMeta {
                info_hash: hash_arr,
                is_active_swarm: self.active_swarms.contains_key(&hash_arr),
                has_shared_boundary: proof.has_shared_boundary(
                    entry.file_index,
                    entry.file_offset,
                    entry.size,
                ),
                slot: entry,
                excluded: pass.detached.get(&hash_arr).cloned(),
                proof,
            });
        }

        if indexed.is_empty() {
            return Ok(None);
        }

        // The worker already visits each candidate. Share the immutable
        // cache instead of building a second full-library set on the actor.
        let cached_misses = Arc::clone(&self.scan_miss_cache);

        Ok(Some(Search {
            dependencies,
            db: self.db.clone(),
            candidates: Arc::new(candidates),
            metas: Arc::new(metas),
            early: pass.early,
            indexed,
            cached_misses,
            index_fingerprint,
        }))
    }

    pub(in crate::swarm) fn search_current(
        &self,
        pass: &Reconciliation,
        evidence: Evidence,
    ) -> impl Future<Output = Result<Option<Evidence>>> + Send + 'static + use<> {
        let db = self.db.clone();
        let seen = Arc::clone(&pass.seen);
        async move {
            if !db
                .scanned_candidates_current(&seen, &evidence.candidates)
                .await?
            {
                return Ok(None);
            }
            for (index, before) in &evidence.boundaries {
                let target = &evidence.metas[*index];
                let now = db
                    .get_torrent_layout(
                        &target.info_hash,
                        target.slot.meta_version,
                        target.slot.piece_length,
                    )
                    .await?;
                if now.files != before.files {
                    return Ok(None);
                }
            }
            // Targets are grouped by topic, in layout order. The snapshot
            // may omit slots (padding, paused or complete), so compare by
            // actual file index rather than position in the target vector.
            for targets in evidence.metas.chunk_by(|a, b| a.info_hash == b.info_hash) {
                let slots = db.matchable_topic(&targets[0].slot).await?;
                let mut current = slots.iter();
                for target in targets {
                    if current.find(|slot| slot.file_index >= target.slot.file_index)
                        != Some(&target.slot)
                    {
                        return Ok(None);
                    }
                }
            }
            Ok(Some(evidence))
        }
    }

    pub(in crate::swarm) fn views_current(
        &self,
        pass: &Reconciliation,
        evidence: &Evidence,
    ) -> bool {
        evidence.metas.iter().all(|m| {
            pass.detached.get(&m.info_hash) == m.excluded.as_ref()
                && self.active_swarms.contains_key(&m.info_hash) == m.is_active_swarm
        })
    }

    // Keep the bind and refresh of one topic in the same actor turn.
    // Later topics remain entirely unbound if a command revokes the page.
    async fn apply_search(&mut self, pass: &mut Reconciliation, evidence: &mut Evidence) {
        let topic = if pass.early {
            evidence.next_topic()
        } else {
            None
        };
        let Evidence {
            candidates,
            metas,
            winners,
            new_misses,
            index_fingerprint,
            errors: read_errors,
            ..
        } = evidence;
        if let Some(error) = evidence.interrupted.0.take() {
            pass.interrupted.0.get_or_insert(error);
        }
        let changed_topics = &mut pass.changed;
        let errors = &mut pass.result.errors;
        errors.append(read_errors);
        if !pass.early && !new_misses.is_empty() {
            Arc::make_mut(&mut self.scan_miss_cache)
                .extend(new_misses.drain(..).map(|fid| (fid, *index_fingerprint)));
        }
        let mut downgraded = HashSet::new();
        for (target_id, (cand_idx, outcome)) in
            winners.extract_if(|&id, _| topic.is_none_or(|hash| metas[id].info_hash == hash))
        {
            let meta = &metas[target_id];
            let cand = &candidates[cand_idx];
            let actual_id = cand.file_id;
            // Only a downgrade committed by this pass changes the state
            // expected by subsequent winners of the same topic.
            let mut slot = std::borrow::Cow::Borrowed(&meta.slot);
            if downgraded.contains(&meta.info_hash) {
                slot.to_mut().torrent_state = TorrentState::Registered;
            }
            let refresh = match cand
                .bind(&self.db, &slot, pass.result.pending.as_ref())
                .await
            {
                Ok((refresh, empty)) => {
                    if empty {
                        downgraded.insert(meta.info_hash);
                    }
                    refresh
                }
                Err(e) => {
                    errors.push(format!(
                        "{}: binding failed for {}:{}: {e:#}",
                        cand.disk_path,
                        hex::encode(meta.info_hash),
                        meta.slot.file_index
                    ));
                    pass.interrupted.infrastructure(e);
                    continue;
                }
            };
            info!(
                "hash-matched ({:?}) file_id={} ({}) → {}:{}",
                outcome,
                actual_id,
                cand.disk_path,
                hex::encode(meta.info_hash),
                meta.slot.file_index
            );
            if pass.early {
                // One early turn handles exactly one topic. Only its newest
                // ticket may acknowledge the coalesced binding changes.
                changed_topics.clear();
                changed_topics.push(refresh);
            } else if pass.result.pending.is_none() {
                changed_topics.push(refresh);
            }
        }
    }
}

impl Search {
    pub(in crate::swarm) async fn evaluate(self) -> Result<Evidence> {
        let Self {
            dependencies,
            db,
            candidates,
            metas,
            indexed,
            early,
            cached_misses,
            index_fingerprint,
        } = self;
        let verify_specs = metas.clone();
        let cand_list = candidates.clone();
        let (selections, new_misses, io_errors, changes): (
            Vec<(usize, TargetSelection)>,
            Vec<i64>,
            Vec<String>,
            HashMap<usize, ChangeTime>,
        ) = tokio::task::spawn_blocking(move || {
            let mut changes = HashMap::new();
            let index = PieceIndex::build(&indexed);
            if index.is_empty() {
                return (Vec::new(), Vec::new(), Vec::new(), changes);
            }
            let mut current_ranks = HashMap::new();
            let mut best_by_target: HashMap<usize, ((u8, u32), Vec<(usize, MatchOutcome)>)> =
                HashMap::new();
            let mut tied_with_current: HashMap<usize, Vec<(usize, MatchOutcome)>> = HashMap::new();
            let mut refresh_same_path: HashMap<usize, (usize, MatchOutcome)> = HashMap::new();
            let mut new_misses: Vec<i64> = Vec::new();
            let mut io_errors: Vec<String> = Vec::new();

            for (cand_idx, cand) in cand_list.iter().enumerate() {
                if cached_misses.get(&cand.file_id) == Some(&index_fingerprint) {
                    continue;
                }
                match cand.check() {
                    Ok(before) => {
                        if early {
                            changes.insert(cand_idx, before);
                        }
                    }
                    Err(e) => {
                        io_errors.push(format!(
                            "{}: candidate verification failed: {e}",
                            cand.disk_path
                        ));
                        continue;
                    }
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
                    match cand.check() {
                        Ok(_) => new_misses.push(cand.file_id),
                        Err(e) => io_errors.push(format!(
                            "{}: candidate changed during probe: {e}",
                            cand.disk_path
                        )),
                    }
                    continue;
                }
                for target_id in hits {
                    let spec = &verify_specs[target_id];
                    if early && spec.slot.size != cand.size {
                        continue;
                    }
                    if spec
                        .excluded
                        .as_ref()
                        .is_some_and(|paths| paths.contains(&cand.disk_path))
                    {
                        continue;
                    }
                    let outcome = match spec.proof.try_verify_path_sync(
                        spec.slot.file_index,
                        spec.slot.file_offset,
                        spec.slot.size,
                        &path,
                    ) {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            io_errors.push(format!(
                                "{}: candidate verification failed: {error}",
                                cand.disk_path
                            ));
                            continue;
                        }
                    };
                    // A later page may contain a stronger partial or the
                    // neighboring bytes that decide a shared boundary.
                    if early && !outcome.is_complete() {
                        continue;
                    }
                    let Some(rank) = outcome.rank() else {
                        continue;
                    };
                    // A missing binding can be relocated. Any other failed
                    // read leaves its rank unknown, not worse than a partial.
                    let Ok(current_rank) = *current_ranks.entry(target_id).or_insert_with(|| {
                        let Some(path) = spec.slot.current_disk_path.as_deref() else {
                            return Ok(None);
                        };
                        match spec.proof.try_verify_path_sync(
                            spec.slot.file_index,
                            spec.slot.file_offset,
                            spec.slot.size,
                            std::path::Path::new(path),
                        ) {
                            Ok(outcome) => Ok(outcome.rank()),
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                            Err(e) => {
                                io_errors.push(format!(
                                    "{path}: bound candidate verification failed: {e}"
                                ));
                                Err(())
                            }
                        }
                    }) else {
                        continue;
                    };

                    if let Some(cur) = current_rank {
                        if rank < cur {
                            continue;
                        }
                        if rank == cur {
                            if spec.slot.current_disk_path.as_deref()
                                == Some(cand.disk_path.as_str())
                            {
                                // Same bound path became valid/repaired on disk while DB
                                // piece state or non-Stopped swarm state is stale.
                                if spec.slot.bound_file_id != Some(cand.file_id)
                                    || outcome.verified_pieces() > spec.slot.have_pieces
                                    || (!spec.is_active_swarm
                                        && spec.slot.torrent_state != TorrentState::Stopped)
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
                                && spec.slot.total_pieces > 0
                                && spec.slot.have_pieces < spec.slot.total_pieces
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
            (out, new_misses, io_errors, changes)
        })
        .await?;
        let mut errors = io_errors;
        let mut interrupted = Interruption::default();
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
        let mut boundaries = Vec::new();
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
                    match db
                        .get_torrent_layout(
                            &meta.info_hash,
                            meta.slot.meta_version,
                            meta.slot.piece_length,
                        )
                        .await
                    {
                        Ok(mut layout) => {
                            boundaries.push((target_id, layout.clone()));
                            for (&win_tid, &(win_cand_idx, _)) in &winners {
                                let win_meta = &metas[win_tid];
                                if win_meta.info_hash == meta.info_hash
                                    && let Ok(updated) = layout.with_disk_path(
                                        win_meta.slot.file_index,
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
                            interrupted.infrastructure(err);
                            continue;
                        }
                    }
                }
            };
            let min_required = if compare_against_current {
                let Some(cur_path) = meta.slot.current_disk_path.as_deref() else {
                    continue;
                };
                Some(
                    Self::count_verified_pieces_for_candidate(
                        layout,
                        &meta.proof,
                        meta.slot.file_index,
                        meta.slot.file_offset,
                        meta.slot.size,
                        meta.slot.piece_length,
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
                let score = Self::count_verified_pieces_for_candidate(
                    layout,
                    &meta.proof,
                    meta.slot.file_index,
                    meta.slot.file_offset,
                    meta.slot.size,
                    meta.slot.piece_length,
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
        // Check all previously bound files once per winning v1 topic. No
        // writer or actor borrow spans the read, including shared edges.
        let mut neighbors = HashMap::new();
        if early {
            let mut seen = HashSet::new();
            let mut incomplete = HashSet::new();
            for &id in winners.keys() {
                let meta = &metas[id];
                if meta.slot.meta_version != TorrentVersion::V1Only || !seen.insert(meta.info_hash)
                {
                    continue;
                }
                match Neighbors::verify(
                    &db,
                    meta.info_hash,
                    meta.slot.piece_length,
                    meta.proof.clone(),
                )
                .await
                {
                    Ok(Some(prior)) => {
                        neighbors.insert(meta.info_hash, prior);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        errors.push(format!(
                            "{}: neighbor verification failed: {error:#}",
                            hex::encode(meta.info_hash)
                        ));
                        incomplete.insert(meta.info_hash);
                    }
                }
            }
            // A failed read isn't a negative proof. Leave this topic to the
            // final pass without delaying healthy topics on the same page.
            winners.retain(|&id, _| !incomplete.contains(&metas[id].info_hash));
        }
        Ok(Evidence {
            dependencies,
            interrupted,
            neighbors,
            changes,
            boundaries,
            candidates,
            metas,
            winners,
            new_misses,
            index_fingerprint,
            errors,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn count_verified_pieces_for_candidate(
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
}

impl SeedCatalog {
    pub(in crate::swarm) async fn begin_reconciliation(
        &mut self,
        result: ScanResult,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<Reconciliation> {
        self.invalidate_scan_edits(&result.edited_paths).await?;

        let _ = progress_tx
            .send(ScanProgress::Reconciling {
                found: result.files_found,
                registered: result.files_registered,
                skipped: result.files_skipped,
            })
            .await;

        Reconciliation::load(result, false).await
    }
    pub(in crate::swarm) async fn publish_early(
        &mut self,
        pass: &mut Reconciliation,
        evidence: &mut Evidence,
    ) -> Result<bool> {
        let binding = std::time::Instant::now();
        let credited = evidence.credit_topic(&self.db, pass).await?;
        if !credited {
            self.apply_search(pass, evidence).await;
        }
        log::debug!("early binding_us={}", binding.elapsed().as_micros());
        for error in pass.result.errors.drain(..) {
            warn!("early scan match deferred to final reconciliation: {error}");
        }
        let started = std::time::Instant::now();
        let Some(refresh) = pass.changed.pop() else {
            return Ok(false);
        };
        debug_assert!(pass.changed.is_empty());
        let topic = refresh.topic;
        if credited {
            self.publish_credit(topic).await?;
        } else {
            refresh.before_fallback().await?;
            self.refresh_verified_torrent(topic).await?;
            refresh.acknowledge().await?;
        }
        log::debug!(
            "early topics=1 reused={credited} refresh_us={}",
            started.elapsed().as_micros()
        );
        Ok(true)
    }

    async fn publish_credit(&mut self, topic: Topic) -> Result<()> {
        let row = self
            .db
            .get_torrent_info(&topic)
            .await?
            .context("credited torrent removed")?;
        anyhow::ensure!(
            row.state == TorrentState::Seeding,
            "credited torrent stopped"
        );
        if let Some(swarm) = self.active_swarms.get(&topic) {
            let layout = self
                .db
                .get_torrent_layout(&topic, row.meta_version, row.piece_length)
                .await?;
            let indices = self.db.get_have_piece_indices(&topic).await?;
            let available = Bitfield::from_indices(layout.total_pieces, &indices);
            swarm
                .publish(Arc::new(SeedView::measured(layout, available)?))
                .await;
        } else {
            self.restore_swarm(row).await?;
        }

        Ok(())
    }

    pub(in crate::swarm) fn final_check(
        &self,
        topic: Topic,
    ) -> impl Future<Output = Result<Option<Rechecked>>> + Send + 'static + use<> {
        Rechecked::evaluate(self.db.clone(), topic)
    }

    pub(in crate::swarm) async fn publish_check(
        &mut self,
        refresh: &Refresh,
        checked: Option<Rechecked>,
    ) -> Result<VerificationRead> {
        let topic = refresh.topic;
        let Some(verified) = checked else {
            refresh.before_fallback().await?;
            self.refresh_verified_torrent(topic).await?;
            return Ok(VerificationRead::Complete);
        };
        let credit = verified.publish_for(&self.db, refresh).await?;
        if credit.seeding() {
            self.publish_credit(topic).await?;
        } else if let Some(old) = self.active_swarms.remove(&topic) {
            self.routes.unregister(&old.cancel()).await;
        }
        Ok(credit.completion())
    }

    pub(in crate::swarm) async fn finish_scan(
        &mut self,
        pass: Reconciliation,
        search: Result<Option<Evidence>>,
    ) -> Result<ScanResult> {
        let mut pending = self.apply_scan(pass, search).await;
        while let Some(check) = pending.next().await? {
            let outcome = async {
                let checked = check.evaluate(self).await?;
                self.publish_check(&check.refresh, checked).await
            }
            .await;
            pending.record(check, outcome).await?;
        }
        pending.finish()
    }

    pub(in crate::swarm) async fn apply_scan(
        &mut self,
        mut pass: Reconciliation,
        search: Result<Option<Evidence>>,
    ) -> FinalScan {
        match search {
            Ok(Some(mut evidence)) => {
                self.apply_search(&mut pass, &mut evidence).await;
            }
            Ok(None) => {}
            Err(e) => {
                warn!("post-scan hash-indexed matching failed: {e}");
                pass.result.errors.push(format!("matching failed: {e:#}"));
                pass.interrupted.0.get_or_insert(e);
            }
        }
        let Reconciliation {
            seen,
            mut result,
            changed: affected_topics,
            mut interrupted,
            ..
        } = pass;
        result.seen_files = Arc::unwrap_or_clone(seen);
        if let Err(e) = self.db.reconcile_memberships_by_disk_path().await {
            warn!("post-scan disk-path membership reconciliation failed: {e}");
            result
                .errors
                .push(format!("membership reconciliation failed: {e:#}"));
            interrupted.0.get_or_insert(e);
        }

        let mut seen = HashSet::new();
        let topics = affected_topics
            .into_iter()
            .filter(|refresh| seen.insert(refresh.topic))
            .collect::<Vec<_>>();
        FinalScan {
            interrupted,
            result,
            topics: topics.into_iter(),
            retries: Default::default(),
            exhausted: false,
            started: std::time::Instant::now(),
            count: 0,
            after: None,
        }
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn final_retry_queue_bounds_waiting_topics_and_drains_each_once() -> Result<()> {
    let mut pending = FinalScan {
        retries: Default::default(),
        exhausted: false,
        interrupted: Interruption::default(),
        result: ScanResult::default(),
        topics: (0..71)
            .map(|i| Refresh::inline([i; 20]))
            .collect::<Vec<_>>()
            .into_iter(),
        after: None,
        started: std::time::Instant::now(),
        count: 0,
    };
    let mut attempts = [0u8; 71];
    let start = tokio::time::Instant::now();
    let mut first = Vec::new();
    while let Some(check) = pending.next().await? {
        let i = check.refresh.topic[0] as usize;
        attempts[i] += 1;
        if let Some(when) = check.deadline {
            assert_eq!(attempts[i], 2);
            if i == 0 {
                assert_eq!(first, (0..33).collect::<Vec<_>>());
                assert_eq!(when - start, std::time::Duration::from_millis(250));
            }
            tokio::time::sleep_until(when).await;
        } else {
            assert_eq!(attempts[i], 1);
            first.push(i);
        }
        // One healthy first pass, one exhausted retry, everyone else
        // fails exactly once. No failed topic can starve its siblings.
        let outcome = if i == 1 || (attempts[i] == 2 && i != 70) {
            VerificationRead::Complete
        } else {
            VerificationRead::Interrupted
        };
        pending.record(check, Ok(outcome)).await?;
        assert!(pending.retries.len() <= 32);
    }
    assert_eq!(first, (0..71).collect::<Vec<_>>());
    assert!(
        attempts
            .iter()
            .enumerate()
            .all(|(i, n)| *n == if i == 1 { 1 } else { 2 })
    );
    assert_eq!(pending.count, 71);
    let done = pending.finish()?;
    assert_eq!(done.errors.len(), 1);
    assert!(done.errors[0].contains("failed twice"));
    Ok(())
}

pub(in crate::swarm) struct Check {
    pub(in crate::swarm) refresh: Refresh,
    deadline: Option<tokio::time::Instant>,
}
impl From<Refresh> for Check {
    fn from(refresh: Refresh) -> Self {
        Self {
            refresh,
            deadline: None,
        }
    }
}
impl Check {
    // Delay inside the worker, before any checkout or blocking read.
    pub(in crate::swarm) fn evaluate(
        &self,
        catalog: &SeedCatalog,
    ) -> impl Future<Output = Result<Option<Rechecked>>> + Send + 'static + use<> {
        let deadline = self.deadline;
        let read = catalog.final_check(self.refresh.topic);
        async move {
            if let Some(when) = deadline {
                tokio::time::sleep_until(when).await;
            }
            read.await
        }
    }
}

pub(in crate::swarm) struct FinalScan {
    retries: std::collections::VecDeque<(tokio::time::Instant, Refresh)>,
    exhausted: bool,
    interrupted: Interruption,
    result: ScanResult,
    topics: std::vec::IntoIter<Refresh>,
    after: Option<i64>,
    started: std::time::Instant,
    count: usize,
}

impl FinalScan {
    // First passes continue through receipt pages during backoff. At
    // capacity, wait for the oldest retry rather than growing the queue.
    pub(in crate::swarm) async fn next(&mut self) -> Result<Option<Check>> {
        if self.retries.len() == 32
            || self
                .retries
                .front()
                .is_some_and(|(when, _)| *when <= tokio::time::Instant::now())
        {
            return Ok(self.retry());
        }
        if self.topics.len() == 0
            && !self.exhausted
            && let Some(run) = &self.result.pending
        {
            let (after, page) = run.refresh_page(self.after).await?;
            self.exhausted = page.is_empty();
            self.after = after;
            self.topics = page.into_iter();
        }
        Ok(self.topics.next().map(Check::from).or_else(|| self.retry()))
    }

    fn retry(&mut self) -> Option<Check> {
        self.retries.pop_front().map(|(deadline, refresh)| Check {
            refresh,
            deadline: Some(deadline),
        })
    }

    pub(in crate::swarm) async fn record(
        &mut self,
        check: Check,
        outcome: Result<VerificationRead>,
    ) -> Result<()> {
        let Check { refresh, deadline } = check;
        let topic = refresh.topic;
        let error = match outcome {
            Ok(VerificationRead::Complete) => {
                refresh.acknowledge().await?;
                None
            }
            Ok(VerificationRead::Interrupted) if deadline.is_none() => {
                let retry_at = tokio::time::Instant::now() + std::time::Duration::from_millis(250);
                self.retries.push_back((retry_at, refresh));
                return Ok(());
            }
            Ok(VerificationRead::Interrupted) => Some(anyhow::anyhow!(
                "transient verification read failed twice; retry scan or restart"
            )),
            Err(error) => Some(error),
        };
        self.count += 1;
        if let Some(e) = error {
            let error = format!("refresh failed for {}: {e:#}", hex::encode(topic));
            warn!("post-scan {error}");
            self.result.errors.push(error);
        }
        Ok(())
    }
    pub(in crate::swarm) fn finish(self) -> Result<ScanResult> {
        log::debug!(
            "final topics={} refresh_us={}",
            self.count,
            self.started.elapsed().as_micros()
        );
        // Drain successful topics first. A failed search must not suppress
        // verification already owed by this run or a prior process.
        if self.result.pending.is_some()
            && let Some(error) = self.interrupted.0
        {
            return Err(error.context("scan matching interrupted; retry scan or restart"));
        }
        Ok(self.result)
    }
}
