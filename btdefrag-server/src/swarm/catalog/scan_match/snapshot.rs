//! Bulk reads and relocation checks run off the actor. Only the actor
//! publishes moves, after any overlapping controls have settled.
use super::*;
use crate::swarm::catalog::stored::Stored;
use std::collections::VecDeque;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    Early,
    Fast(i64),
    Exhaustive,
}

#[derive(Default)]
pub(in crate::swarm) struct Snapshot {
    pub(super) candidates: Vec<ScanCandidate>,
    pub(super) relocations: VecDeque<(Topic, MatchableTorrentFile, usize)>,
    pub(super) targets: Vec<Target>,
    pub(super) dependencies: HashSet<Topic>,
    pub(super) index_fingerprint: u64,
    pub(super) interrupted: Interruption,
    pub(super) errors: Vec<String>,
}

pub(super) struct Target {
    pub(super) info_hash: Topic,
    pub(super) slot: MatchableTorrentFile,
    pub(super) previous_path: Option<String>,
    pub(super) proof: Arc<CandidateProof>,
}
fn complete(entry: &MatchableTorrentFile) -> bool {
    entry.current_disk_path.is_some()
        && entry.bound_file_id.is_some()
        && entry.bound_file_size == Some(entry.size)
        && entry.total_pieces > 0
        && entry.have_pieces >= entry.total_pieces
}
// An inaccessible path is a per-file error. A failed blocking worker
// interrupts the scan instead, via the outer result returned to scan_work.
pub(in crate::swarm) type CheckedMove = Result<Option<Relocation>>;

impl Snapshot {
    /// One pair of filesystem checks per turn. Keep the rest of the
    /// snapshot local so a command can invalidate even the last check.
    pub(in crate::swarm) fn next_relocation(
        &mut self,
        pass: &Reconciliation,
    ) -> Option<impl Future<Output = Result<CheckedMove>> + Send + 'static + use<>> {
        while let Some((topic, slot, index)) = self.relocations.pop_front() {
            let candidate = &self.candidates[index];
            if pass
                .detached
                .get(&topic)
                .is_some_and(|paths| paths.contains(&candidate.disk_path))
            {
                continue;
            }
            let candidate = candidate.clone();
            return Some(async move {
                Ok(
                    tokio::task::spawn_blocking(move || Relocation::checked(candidate, slot))
                        .await?,
                )
            });
        }
        None
    }

    pub(in crate::swarm) fn affected(&self, topics: &HashSet<Topic>) -> bool {
        !self.dependencies.is_disjoint(topics)
    }

    pub(super) async fn load(
        db: &OwnDb,
        seen_files: &[(i64, String)],
        scope: Scope,
    ) -> Result<Self> {
        if seen_files.is_empty() {
            return Ok(Self::default());
        }
        let candidates = db.find_managed_files_for_scanned(seen_files).await?;
        if candidates.is_empty() {
            return Ok(Self::default());
        }
        let early = scope == Scope::Early;
        let mut previous = crate::db::own::PreviousPaths::default();
        let matchable = match scope {
            Scope::Early => {
                let sizes = candidates.iter().map(|c| c.size).collect::<Vec<_>>();
                db.matchable_files(Some(&sizes)).await?
            }
            Scope::Fast(run) => {
                previous = db.previous_paths(run).await?;
                db.fast_matchable_files(&candidates, &previous).await?
            }
            Scope::Exhaustive => db.list_matchable_torrent_files().await?,
        };
        if matchable.is_empty() {
            return Ok(Self::default());
        }

        let mut errors = Vec::new();
        let mut interrupted = Interruption::default();
        let stored = Stored::new(db);
        let mut proofs: HashMap<[u8; 20], Option<Arc<CandidateProof>>> = HashMap::new();

        for entry in &matchable {
            if entry.bound_paused || entry.size <= 0 {
                continue;
            }
            let Ok(hash_arr): Result<[u8; 20], _> = entry.info_hash.as_slice().try_into() else {
                continue;
            };
            if complete(entry) {
                continue;
            }
            if proofs.contains_key(&hash_arr) {
                continue;
            }
            let total_size = match db.get_torrent_file_sizes(&hash_arr).await {
                Ok(rows) => rows.iter().map(|(_, s)| *s).sum(),
                Err(err) => {
                    errors.push(format!(
                        "torrent {}: failed to load file sizes: {err:#}",
                        hex::encode(hash_arr)
                    ));
                    interrupted.infrastructure(err);
                    proofs.insert(hash_arr, None);
                    continue;
                }
            };
            let row = match db.get_torrent_info(&hash_arr).await {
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
                    interrupted.infrastructure(err);
                    proofs.insert(hash_arr, None);
                    continue;
                }
            };
            if entry.meta_version == TorrentVersion::Hybrid
                && let Err(err) = stored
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
                interrupted.infrastructure(err);
                proofs.insert(hash_arr, None);
                continue;
            }
            match stored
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
                    interrupted.infrastructure(err);
                    proofs.insert(hash_arr, None);
                }
            }
        }

        let mut targets = Vec::new();
        let mut relocations = VecDeque::new();
        let mut dependencies = HashSet::new();
        // Most pages have no complete relocation at all. Build the file
        // lookup lazily, preserving the last scanned path per content ID.
        let scanned = std::cell::OnceCell::new();
        for entry in matchable {
            if entry.bound_paused || entry.size <= 0 {
                continue;
            }
            let Ok(hash_arr): Result<Topic, _> = entry.info_hash.as_slice().try_into() else {
                continue;
            };
            // Starting Merkle or hybrid seeding can reverify existing
            // credit and make a previously complete slot matchable.
            if matches!(
                entry.meta_version,
                TorrentVersion::Merkle | TorrentVersion::Hybrid
            ) {
                dependencies.insert(hash_arr);
            }
            if complete(&entry) {
                let by_id = scanned.get_or_init(|| {
                    candidates
                        .iter()
                        .enumerate()
                        .map(|(i, c)| (c.file_id, i))
                        .collect::<HashMap<_, _>>()
                });
                if let Some(index) = entry.bound_file_id.and_then(|id| by_id.get(&id).copied())
                    && entry.current_disk_path.as_deref() != Some(&candidates[index].disk_path)
                {
                    dependencies.insert(hash_arr);
                    relocations.push_back((hash_arr, entry, index));
                }
                continue;
            }
            let Some(Some(proof)) = proofs.get(&hash_arr) else {
                continue;
            };
            if proof.is_synthetic(entry.file_index)
                || (early
                    && proof.has_shared_boundary(entry.file_index, entry.file_offset, entry.size))
            {
                continue;
            }

            dependencies.insert(hash_arr);
            targets.push(Target {
                info_hash: hash_arr,
                previous_path: previous.take(hash_arr, entry.file_index),
                slot: entry,
                proof: Arc::clone(proof),
            });
        }
        // Deterministic fingerprint of the active target set and authenticated proof
        // coverage (excluding `have_pieces` so unrelated piece credit changes do not
        // thrash cached misses, while newly learned BEP 30 proofs do invalidate them).
        let index_fingerprint = {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            for m in &targets {
                m.info_hash.hash(&mut hasher);
                m.slot.file_index.hash(&mut hasher);
                m.slot.size.hash(&mut hasher);
                m.slot.piece_length.hash(&mut hasher);
                (m.slot.meta_version as u8).hash(&mut hasher);
                m.proof
                    .authenticated_coverage_fingerprint(
                        m.slot.file_index,
                        m.slot.file_offset,
                        m.slot.size,
                    )
                    .hash(&mut hasher);
            }
            hasher.finish()
        };
        Ok(Self {
            candidates,
            relocations,
            dependencies,
            targets,
            index_fingerprint,
            interrupted,
            errors,
        })
    }
}
