//! Only owned input and database reads cross into candidate evaluation.
//! The catalog remains the only owner of binding and swarm mutations.
use super::*;
use crate::db::own::matching::Attempt;
use crate::storage::resolve::ReadFailures;

pub(in crate::swarm) struct ManifestSearch {
    candidates: ManagedCandidates,
    meta: Metainfo,
    attempt: Attempt,
    progress_tx: mpsc::Sender<AddTorrentProgress>,
}

pub(in crate::swarm) struct ResolvedManifest {
    pub(super) search: ManifestSearch,
    pub(super) proof: Arc<CandidateProof>,
    pub(super) exact_matches: HashMap<i32, (i64, String, MatchOutcome)>,
    pub(super) file_offsets: Vec<i64>,
}

pub(super) struct ManagedCandidates {
    db: OwnDb,
    scan_workers: Option<u8>,
    failures: Arc<ReadFailures>,
    scope: crate::db::own::candidates::Scope,
}

pub(in crate::swarm) struct InterruptedManifest {
    candidates: ManagedCandidates,
    topic: [u8; 20],
    attempt: Attempt,
}

impl InterruptedManifest {
    pub(in crate::swarm) async fn evaluate(self) -> Result<ResolvedManifest> {
        let Self {
            candidates,
            topic,
            attempt,
        } = self;
        let db = &candidates.db;
        let torrent = db
            .get_torrent_info(&topic)
            .await?
            .context("interrupted manifest removed")?;
        let files = db.download_layout(&topic).await?;
        let meta = db.restore_manifest(topic, torrent, &files).await?;
        // Only managed paths are authorized after restart. An explicit
        // directory import needs fresh user intent and mount validation.
        let (progress_tx, _) = mpsc::channel(1);
        ManifestSearch {
            candidates,
            meta,
            attempt,
            progress_tx,
        }
        .evaluate()
        .await
    }
}

impl SeedCatalog {
    pub(in crate::swarm) async fn interrupted_matches(&self) -> Result<Option<i64>> {
        self.db.interrupted_matches().await
    }

    pub(in crate::swarm) async fn reclaim_match(
        &self,
        through: i64,
    ) -> Result<Option<([u8; 20], InterruptedManifest)>> {
        Ok(self
            .db
            .reclaim_match(through)
            .await?
            .map(|(topic, attempt)| {
                (
                    topic,
                    InterruptedManifest {
                        topic,
                        attempt,
                        candidates: self.managed_candidates(),
                    },
                )
            }))
    }

    pub(super) fn managed_candidates(&self) -> ManagedCandidates {
        ManagedCandidates {
            db: self.db.clone(),
            scan_workers: self.scan_workers,
            failures: Arc::default(),
            scope: crate::db::own::candidates::Scope::Current,
        }
    }

    pub(in crate::swarm) async fn manifest_search(
        &self,
        meta: Metainfo,
        progress_tx: mpsc::Sender<AddTorrentProgress>,
    ) -> Result<ManifestSearch> {
        if self.active_swarms.contains_key(&meta.info_hash) {
            return Err(CatalogError::conflict("torrent already seeding").into());
        }
        let attempt = self.db.begin_matching(meta.info_hash).await?;
        Ok(ManifestSearch {
            candidates: self.managed_candidates(),
            meta,
            attempt,
            progress_tx,
        })
    }
}

impl ManifestSearch {
    pub(in crate::swarm) async fn evaluate(mut self) -> Result<ResolvedManifest> {
        self.candidates.scope = self.attempt.candidates();
        let meta = &self.meta;
        let progress_tx = &self.progress_tx;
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

        let hinted = self.candidates.db.seed_candidates(&meta.info_hash).await?;

        let proof = SeedCatalog::candidate_proof_for_metainfo(meta);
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
                .candidates
                .resolve_managed_candidate(
                    &proof,
                    fm.file_index,
                    current_offset,
                    fm.size,
                    Some((&hinted, &fm.path)),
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
            let ranged = self
                .candidates
                .resolve_non_exact_batch(&proof, &needs_range)
                .await?;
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

        Ok(ResolvedManifest {
            search: self,
            proof,
            exact_matches,
            file_offsets,
        })
    }

    pub(super) fn into_parts(
        self,
    ) -> (
        Metainfo,
        Attempt,
        mpsc::Sender<AddTorrentProgress>,
        Arc<ReadFailures>,
    ) {
        (
            self.meta,
            self.attempt,
            self.progress_tx,
            self.candidates.failures,
        )
    }
}

impl ManagedCandidates {
    /// Resolve a single torrent file against managed_files by:
    /// 1. Exact BEP 52 v2 Merkle root (O(1) indexed),
    /// 2. Exact file size (complete or sparse swiss-cheese),
    /// 3. Hinted unverifiable fallback. Non-exact matching runs once per torrent.
    pub(super) async fn resolve_managed_candidate(
        &self,
        proof: &Arc<CandidateProof>,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        hinted: Option<(&crate::db::own::hints::SeedCandidates, &str)>,
    ) -> Result<Option<(i64, String, MatchOutcome)>> {
        // 1. Exact BEP 52 v2 Merkle root (O(1) lookup, filename-independent).
        if let Some(root) = proof.v2_root(file_index) {
            let by_root = self.db.candidates_by_root(&root, self.scope).await?;
            if !by_root.is_empty() {
                let ordered: Vec<&(i64, String)> = by_root.iter().collect();
                if let Some(((id, path), outcome)) = proof
                    .select_reporting(
                        file_index,
                        file_offset,
                        file_size,
                        &ordered,
                        false,
                        self.failures.clone(),
                    )
                    .await?
                    && outcome.is_complete()
                {
                    return Ok(Some((*id, path.clone(), outcome)));
                }
            }
        }

        // 2. Exact-size candidates (complete v1/v2 or sparse/preallocated swiss-cheese).
        let exact_candidates = self.db.candidates_by_size(file_size, self.scope).await?;
        let ordered: Vec<&(i64, String)> = match hinted {
            Some((h, path_in_torrent)) => h.ordered(path_in_torrent, &exact_candidates),
            None => exact_candidates.iter().collect(),
        };
        let best: Option<(i64, String, MatchOutcome)> = proof
            .select_reporting(
                file_index,
                file_offset,
                file_size,
                &ordered,
                false,
                self.failures.clone(),
            )
            .await?
            .map(|((id, path), outcome)| (*id, path.clone(), outcome));

        if best.is_some() {
            return Ok(best);
        }

        // 3. Hinted unverifiable fallback (tiny multi-file v1 entry sharing a boundary piece).
        if let Some((h, _)) = hinted {
            let hinted_only: Vec<&(i64, String)> =
                ordered.into_iter().filter(|c| h.is_hinted(c)).collect();
            if let Some(((id, path), outcome)) = proof
                .select_reporting(
                    file_index,
                    file_offset,
                    file_size,
                    &hinted_only,
                    true,
                    self.failures.clone(),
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
    pub(super) async fn resolve_non_exact_batch(
        &self,
        proof: &Arc<CandidateProof>,
        targets: &[(i32, i64, i64)],
    ) -> Result<HashMap<i32, (i64, String, MatchOutcome)>> {
        // Until matching and hashing share permits, cap concurrent candidate
        // buffers (individual pieces can be 64 MiB). Respect single-worker scans.
        let workers = self
            .scan_workers
            .map(usize::from)
            .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from))
            .clamp(1, 2);
        let matching = candidates::resolve(
            &self.db,
            proof,
            targets,
            workers,
            self.scope,
            self.failures.clone(),
        );
        crate::storage::scan::observe_ingest("matching.non_exact", matching).await
    }
}
