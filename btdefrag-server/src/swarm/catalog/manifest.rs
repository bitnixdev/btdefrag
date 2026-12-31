//! Only owned input and database reads cross into candidate evaluation.
//! The catalog remains the only owner of binding and swarm mutations.
use super::*;
mod exact;
use crate::db::own::matching::{Attempt, Binding, CheckedBindings};

pub(in crate::swarm) struct PreparedManifest {
    pub(super) layout: ManifestLayout,
    pub(super) bindings: Vec<Binding>,
}

pub(in crate::swarm) struct ManifestLayout {
    pub(super) meta: Metainfo,
    pub(super) torrent_files: Vec<TorrentFile>,
    pub(super) provisional_merkle_indices: Vec<i32>,
    pub(super) progress_tx: mpsc::Sender<AddTorrentProgress>,
    pub(super) attempt: Attempt,
    pub(super) retry: bool,
}

pub(in crate::swarm) struct ConfirmedManifest {
    pub(super) layout: ManifestLayout,
    pub(super) bindings: CheckedBindings,
}

impl PreparedManifest {
    pub(in crate::swarm) async fn confirm(self) -> Result<ConfirmedManifest> {
        let Self { layout, bindings } = self;
        let meta = &layout.meta;
        let _ = layout
            .progress_tx
            .send(AddTorrentProgress {
                phase: "inserting".into(),
                pieces_total: meta.piece_count(),
                info_hash: hex::encode(meta.info_hash),
                name: meta.name.clone(),
                ..Default::default()
            })
            .await;
        Ok(ConfirmedManifest {
            layout,
            bindings: CheckedBindings::confirm(bindings).await?,
        })
    }
}
use crate::storage::resolve::CandidateReads;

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

impl ResolvedManifest {
    pub(in crate::swarm) fn report_waiting(&self) {
        let meta = &self.search.meta;
        // A slow progress consumer must not stall the publication queue.
        let _ = self.search.progress_tx.try_send(AddTorrentProgress {
            phase: "waiting".into(),
            pieces_total: meta.piece_count(),
            info_hash: hex::encode(meta.info_hash),
            name: meta.name.clone(),
            ..Default::default()
        });
    }
}

pub(super) struct ManagedCandidates {
    db: OwnDb,
    capacity: IngestCapacity,
    failures: Arc<CandidateReads>,
    excluded: Option<Arc<scan_match::Excluded>>,
    scope: crate::db::own::candidates::Scope,
}

pub(in crate::swarm) enum Recovery {
    Startup(i64),
    Delayed(Attempt),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::swarm) enum ReadTurn {
    Initial,
    Delayed,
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
        self.db.discard_interrupted_attachments().await?;
        self.db.interrupted_matches().await
    }

    pub(in crate::swarm) async fn reclaim_match(
        &self,
        source: Recovery,
    ) -> Result<Option<([u8; 20], InterruptedManifest)>> {
        let claimed = match source {
            Recovery::Startup(through) => self.db.reclaim_match(through).await?,
            Recovery::Delayed(attempt) => attempt.retry(&self.db).await?,
        };
        Ok(claimed.map(|(topic, attempt)| {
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
            capacity: self.capacity.clone(),
            failures: Arc::default(),
            scope: crate::db::own::candidates::Scope::Current,
            excluded: None,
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
    pub(in crate::swarm) fn can_overlap(&self) -> bool {
        self.candidates.capacity.probe_concurrency() > 1
    }

    pub(in crate::swarm) fn observe_reads(&self) -> Arc<CandidateReads> {
        self.candidates.failures.clone()
    }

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
            if fm.size == 0 || fm.is_padding() || fm.is_symlink() {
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
        Arc<CandidateReads>,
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
    pub(super) fn ensure_readable(&self) -> Result<()> {
        if self.failures.needs_retry() {
            bail!("attachment candidate temporarily unavailable; retry attach");
        }
        anyhow::ensure!(
            !self.failures.incomplete(),
            "attachment candidate unreadable"
        );
        Ok(())
    }

    pub(super) fn for_attachment(mut self, attempt: &Attempt) -> Self {
        self.scope = attempt.attachment_scope();
        self
    }

    pub(super) fn excluding(mut self, paths: Option<Arc<scan_match::Excluded>>) -> Self {
        self.excluded = paths;
        self
    }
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
        // Empty files have no distinguishing bytes. Only an explicit path
        // can bind one, never an arbitrary alias of the empty digest.
        if file_size == 0 || proof.is_synthetic(file_index) {
            return Ok(None);
        }
        let Some(range) = self
            .db
            .candidate_range(file_size, file_size, self.scope)
            .await?
        else {
            return Ok(None);
        };
        let target = exact::Target::new(proof, file_index, file_offset, file_size);
        if let Some(root) = proof.v2_root(file_index)
            && let Some(hit) = target.resolve(self, range.by_root(root), None).await?
            && hit.2.is_complete()
        {
            return Ok(Some(hit));
        }
        target.resolve(self, range, hinted).await
    }

    /// Batch non-exact-size matching across all incomplete/unresolved targets of a
    /// single torrent using ONE `PieceIndex` and ONE scan over managed candidates,
    /// avoiding N×M re-reads when adding or attaching multi-file torrents.
    pub(super) async fn resolve_non_exact_batch(
        &self,
        proof: &Arc<CandidateProof>,
        targets: &[(i32, i64, i64)],
    ) -> Result<HashMap<i32, (i64, String, MatchOutcome)>> {
        // Each search still has at most two candidate buffers (individual
        // pieces can be 64 MiB), even on hosts with many CPUs.
        let workers = self.capacity.concurrency()?.min(2);
        let matching = candidates::resolve(
            &self.db,
            proof,
            targets,
            workers,
            &self.capacity,
            self.scope,
            self.failures.clone(),
        );
        crate::storage::scan::observe_ingest("matching.non_exact", matching).await
    }
}
