//! File-driven matching. The catalog prepares the inputs and owns publication.
//! Only immutable evidence and a database handle go to the search task.
use super::*;
use crate::db::own::{
    MatchableTorrentFile,
    discovery::{Refresh, ScanSamples},
    matching::{
        ChangeTime, CheckedRanges, Confirmed, Deferred, Neighbors, Rechecked, Relocation,
        ScanCandidate, VerificationRead, WholeFile,
    },
};
use crate::storage::scan::MatchActivity;
use std::collections::HashSet;

mod boundary;
mod publication;
mod ranking;
mod snapshot;
pub(in crate::swarm) use snapshot::Snapshot;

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

pub(in crate::swarm) struct EarlyInput {
    pub(in crate::swarm) page: crate::db::own::discovery::MatchPage,
    pub(in crate::swarm) pass: Reconciliation,
    pub(in crate::swarm) snapshot: Snapshot,
    pub(in crate::swarm) paths: usize,
    pub(in crate::swarm) started: std::time::Instant,
}

pub(in crate::swarm) struct Reconciliation {
    pub(in crate::swarm) activity: crate::storage::scan::MatchActivity,
    seen: Arc<Vec<(i64, String)>>,
    interrupted: Interruption,
    result: ScanResult,
    early: bool,
    changed: Vec<Refresh>,
    samples: ScanSamples,
    detached: HashMap<Topic, Arc<Excluded>>,
}

impl Reconciliation {
    fn fast_run(&self) -> Option<i64> {
        let run = self.result.pending.as_ref()?;
        (run.fast && !self.early).then(|| run.progress().0)
    }

    pub(in crate::swarm) async fn early(
        run: crate::db::own::discovery::Discovery,
        files: Vec<(i64, String)>,
    ) -> Result<Self> {
        let result = ScanResult {
            seen_files: files,
            pending: Some(run),
            ..Default::default()
        };
        Self::load(result, true, Default::default()).await
    }

    async fn load(
        mut result: ScanResult,
        early: bool,
        activity: crate::storage::scan::MatchActivity,
    ) -> Result<Self> {
        let mut pass = Self {
            activity,
            seen: Arc::new(std::mem::take(&mut result.seen_files)),
            result,
            early,
            interrupted: Default::default(),
            changed: Vec::new(),
            samples: Default::default(),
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
    previous_path: Option<String>,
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
    capacity: IngestCapacity,
    activity: crate::storage::scan::MatchActivity,
    dependencies: HashSet<Topic>,
    db: OwnDb,
    candidates: Arc<Vec<ScanCandidate>>,
    metas: Arc<Vec<TargetMeta>>,
    indexed: Vec<IndexedTarget>,
    early: bool,
    fast: bool,
    cached_misses: Arc<HashMap<i64, u64>>,
    index_fingerprint: u64,
}

pub(in crate::swarm) struct ConfirmedTurn {
    evidence: Evidence,
    credit: Option<CheckedRanges>,
}

pub(in crate::swarm) struct Evidence {
    dependencies: HashSet<Topic>,
    interrupted: Interruption,
    candidates: Arc<Vec<ScanCandidate>>,
    metas: Arc<Vec<TargetMeta>>,
    winners: HashMap<usize, (usize, MatchOutcome)>,
    rechecks: HashMap<Topic, (usize, usize)>,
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

    pub(in crate::swarm) async fn confirm_topic(mut self) -> Result<ConfirmedTurn> {
        let credit = self.checked_ranges().await?;
        Ok(ConfirmedTurn {
            evidence: self,
            credit,
        })
    }

    async fn checked_ranges(&mut self) -> Result<Option<CheckedRanges>> {
        let Some(topic) = self.next_topic() else {
            return Ok(None);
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
                return Ok(None);
            }
            let candidate = &self.candidates[index];
            let Some(pieces) = meta
                .proof
                .whole_v1(meta.slot.file_offset, candidate.size, outcome)
            else {
                return Ok(None);
            };
            let Some(&before) = self.changes.get(&index) else {
                return Ok(None);
            };
            files.push(WholeFile {
                candidate,
                slot: &meta.slot,
                before,
                pieces,
            });
        }

        WholeFile::confirm(&files, prior).await
    }

    async fn credit_topic(
        &mut self,
        db: &OwnDb,
        pass: &mut Reconciliation,
        credit: Option<CheckedRanges>,
    ) -> Result<bool> {
        let Some(credit) = credit else {
            return Ok(false);
        };
        let topic = self.next_topic().context("missing confirmed topic")?;
        if !credit.publish(db, pass.result.pending.as_ref()).await? {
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
        let mut snapshot = self.scan_snapshot(pass).await?;
        while let Some(check) = snapshot.next_relocation(pass) {
            self.publish_relocation(pass, check.await?).await;
        }
        self.prepare_snapshot(pass, snapshot)
    }

    pub(in crate::swarm) async fn publish_relocation(
        &self,
        pass: &mut Reconciliation,
        checked: snapshot::CheckedMove,
    ) {
        let outcome = match checked {
            Ok(Some(moved)) => moved.publish(&self.db, pass.result.pending.as_ref()).await,
            Ok(None) => return,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(refresh) if pass.result.pending.is_none() => pass.changed.push(refresh),
            Ok(_) => {}
            Err(error) => {
                pass.result.errors.push(format!("{error:#}"));
                pass.interrupted.infrastructure(error);
            }
        }
    }

    pub(in crate::swarm) fn early_input(
        &self,
        run: crate::db::own::discovery::Discovery,
    ) -> impl Future<Output = Result<Option<EarlyInput>>> + Send + 'static + use<> {
        let db = self.db.clone();
        async move {
            let started = std::time::Instant::now();
            let Some(mut page) = run.match_page().await? else {
                return Ok(None);
            };
            let pass = Reconciliation::early(run, std::mem::take(&mut page.files)).await?;
            let snapshot = Snapshot::load(&db, &pass.seen, snapshot::Scope::Early).await?;
            let paths = pass.seen.len();
            Ok(Some(EarlyInput {
                page,
                pass,
                snapshot,
                paths,
                started,
            }))
        }
    }

    pub(in crate::swarm) fn scan_snapshot(
        &self,
        pass: &Reconciliation,
    ) -> impl Future<Output = Result<Snapshot>> + Send + 'static + use<> {
        let db = self.db.clone();
        let seen = Arc::clone(&pass.seen);
        let fast_run = pass.fast_run();
        let scope = if pass.early {
            snapshot::Scope::Early
        } else if let Some(run) = fast_run {
            snapshot::Scope::Fast(run)
        } else {
            snapshot::Scope::Exhaustive
        };
        async move {
            let inputs = db.scan_inputs(&seen, fast_run).await?;
            Snapshot::load(&db, &inputs, scope).await
        }
    }

    pub(in crate::swarm) fn prepare_snapshot(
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
        pass.result.errors.append(&mut read_errors);
        anyhow::ensure!(relocations.is_empty(), "unprocessed scan relocations");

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
                previous_path: target.previous_path,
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
            capacity: self.capacity.clone(),
            activity: pass.activity.clone(),
            dependencies,
            db: self.db.clone(),
            candidates: Arc::new(candidates),
            metas: Arc::new(metas),
            early: pass.early,
            fast: pass.result.pending.as_ref().is_some_and(|run| run.fast),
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
        let fast = pass.fast_run();
        async move {
            let inputs = db.scan_inputs(&seen, fast).await?;
            if !db
                .scanned_candidates_current(&inputs, &evidence.candidates)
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

    // Direct callers and the bounded early page share final publication
    // semantics. The command loop interleaves controls between final winners.
    pub(in crate::swarm) async fn apply_search(
        &mut self,
        pass: &mut Reconciliation,
        evidence: &mut Evidence,
    ) {
        if !pass.early
            && let Some(update) = self.update_misses(evidence)
        {
            match update.await {
                Ok(cache) => self.accept_misses(cache),
                Err(error) => pass.interrupted.infrastructure(error),
            }
        }
        let mut downgraded = HashSet::new();
        for winner in evidence.bindings(pass) {
            let checked = winner.check().await.and_then(|r| r);
            winner.publish(self, pass, checked, &mut downgraded).await;
        }
    }
}

impl Search {
    pub(in crate::swarm) async fn evaluate(self) -> Result<Evidence> {
        let (
            search,
            ranking::Report {
                selections,
                rechecks,
                new_misses,
                io_errors: mut errors,
                changes,
            },
        ) = self.rank().await?;
        let Self {
            dependencies,
            capacity,
            activity,
            db,
            candidates,
            metas,
            early,
            index_fingerprint,
            ..
        } = search;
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

        if !boundary_ties.is_empty() {
            activity.step(btdefrag_web_types::MatchStep::Boundaries);
        }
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
                Some(Self::score(&capacity, layout, meta, cur_path).await?)
            } else {
                None
            };

            let mut best_tied: Option<(usize, MatchOutcome, u32)> = None;
            for (cand_idx, outcome) in tied_cands {
                let cand = &candidates[cand_idx];
                let score = Self::score(&capacity, layout, meta, &cand.disk_path).await?;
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
                    &capacity,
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
            rechecks,
            new_misses,
            index_fingerprint,
            errors,
        })
    }

    async fn score(
        capacity: &IngestCapacity,
        layout: &TorrentLayout,
        meta: &TargetMeta,
        disk_path: &str,
    ) -> Result<u32> {
        let slot = &meta.slot;
        if slot.size <= 0 || slot.piece_length <= 0 {
            return Ok(0);
        }
        let Ok(candidate_layout) = layout.with_disk_path(slot.file_index, PathBuf::from(disk_path))
        else {
            return Ok(0);
        };
        let first = (slot.file_offset / slot.piece_length) as u32;
        let last = ((slot.file_offset + slot.size - 1) / slot.piece_length) as u32;
        boundary::verified(capacity, &candidate_layout, &meta.proof, first..=last).await
    }
}

impl SeedCatalog {
    pub(in crate::swarm) async fn begin_reconciliation(
        &mut self,
        result: ScanResult,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<Reconciliation> {
        self.invalidate_scan_edits(&result.edited_paths).await?;
        if let Some(run) = &result.pending {
            while let Some(topics) = run.settle_removed_edit(self.live.as_ref()).await? {
                self.sync_invalidated_swarms(&topics).await;
            }
        }

        let activity = crate::storage::scan::MatchActivity::default();
        activity.update(|p| p.fast = result.pending.as_ref().is_some_and(|run| run.fast));
        let _ = progress_tx
            .send(ScanProgress::Reconciling {
                matching: activity.clone(),
                matched_pages: result.pending.as_ref().map_or(0, |run| run.progress().1),
                found: result.files_found,
                registered: result.files_registered,
                skipped: result.files_skipped,
            })
            .await;

        Reconciliation::load(result, false, activity).await
    }
    pub(in crate::swarm) async fn publish_early(
        &mut self,
        pass: &mut Reconciliation,
        turn: ConfirmedTurn,
    ) -> Result<(bool, Evidence)> {
        let ConfirmedTurn {
            mut evidence,
            credit,
        } = turn;
        let binding = std::time::Instant::now();
        let credited = evidence.credit_topic(&self.db, pass, credit).await?;
        if !credited {
            self.apply_search(pass, &mut evidence).await;
        }
        log::debug!("early binding_us={}", binding.elapsed().as_micros());
        for error in pass.result.errors.drain(..) {
            warn!("early scan match deferred to final reconciliation: {error}");
        }
        let started = std::time::Instant::now();
        let Some(refresh) = pass.changed.pop() else {
            return Ok((false, evidence));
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
        Ok((true, evidence))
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
        refresh: &Refresh,
        activity: MatchActivity,
    ) -> impl Future<Output = Result<Option<Rechecked>>> + Send + 'static + use<> {
        Rechecked::track(
            self.db.clone(),
            refresh.topic,
            self.capacity.clone(),
            activity,
            refresh.files.clone(),
            refresh.samples.clone(),
        )
    }

    /// One read may finish while a foreground scan owns the catalog.
    /// The actor requests the final stamp check when ready to publish.
    pub(in crate::swarm) fn background_check(
        &self,
        wake: Arc<tokio::sync::Notify>,
    ) -> impl Future<Output = (Deferred, Result<Rechecked>)> + Send + 'static + use<> {
        let db = self.db.clone();
        let capacity = self.capacity.clone();
        async move {
            loop {
                match Deferred::wait(&db, &wake).await {
                    Ok(job) => return (job, job.read(db, capacity).await),
                    Err(error) => {
                        warn!("failed to load pending piece checks: {error:#}");
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    }
                }
            }
        }
    }

    pub(in crate::swarm) async fn publish_background(
        &mut self,
        (job, proof): (Deferred, Result<Confirmed>),
    ) -> Result<()> {
        let outcome = async {
            let refresh = Refresh::inline(job.topic);
            let read = self.publish_check(&refresh, Some(proof?)).await?;
            anyhow::ensure!(read == VerificationRead::Complete, "interrupted piece read");
            Ok(())
        }
        .await;
        job.record(&self.db, outcome.is_ok()).await?;
        outcome
    }

    pub(in crate::swarm) async fn publish_check(
        &mut self,
        refresh: &Refresh,
        checked: Option<Confirmed>,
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

    pub(in crate::swarm) fn membership_repairs(&self) -> crate::db::own::memberships::Repairs {
        self.db.membership_repairs()
    }

    pub(in crate::swarm) async fn finish_scan(
        &mut self,
        pass: Reconciliation,
        search: Result<()>,
    ) -> Result<ScanResult> {
        let activity = pass.activity.clone();
        let repairs = self.db.reconcile_memberships_by_disk_path().await;
        let mut pending = self.apply_scan(pass, search, repairs);
        while let Some(check) = pending.next().await? {
            let outcome = async {
                let checked = match check.evaluate(self, activity.clone()).await? {
                    Some(proof) => Some(proof.confirm().await?),
                    None => None,
                };
                self.publish_check(&check.refresh, checked).await
            }
            .await;
            pending.record(check, outcome).await?;
        }
        pending.finish()
    }

    pub(in crate::swarm) fn apply_scan(
        &self,
        mut pass: Reconciliation,
        search: Result<()>,
        repairs: Result<u64>,
    ) -> FinalScan {
        if let Err(e) = search {
            warn!("post-scan hash-indexed matching failed: {e}");
            pass.result.errors.push(format!("matching failed: {e:#}"));
            pass.interrupted.0.get_or_insert(e);
        }
        let Reconciliation {
            seen,
            mut result,
            changed: affected_topics,
            samples,
            mut interrupted,
            ..
        } = pass;
        result.seen_files = Arc::unwrap_or_clone(seen);
        if let Err(e) = repairs {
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
            samples,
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
        samples: Default::default(),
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
    pub(in crate::swarm) fn is_retry(&self) -> bool {
        self.deadline.is_some()
    }
    // Delay inside the worker, before any checkout or blocking read.
    pub(in crate::swarm) fn evaluate(
        &self,
        catalog: &SeedCatalog,
        activity: MatchActivity,
    ) -> impl Future<Output = Result<Option<Rechecked>>> + Send + 'static + use<> {
        let deadline = self.deadline;
        let read = catalog.final_check(&self.refresh, activity);
        async move {
            if let Some(when) = deadline {
                tokio::time::sleep_until(when).await;
            }
            read.await
        }
    }
}

pub(in crate::swarm) struct FinalScan {
    samples: ScanSamples,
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
            let (after, mut page) = run.refresh_page(self.after).await?;
            for refresh in &mut page {
                self.samples.attach(refresh);
            }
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
