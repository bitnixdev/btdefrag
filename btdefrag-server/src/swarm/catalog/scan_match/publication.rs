//! Consume a winner once. Only the filesystem check goes to a worker;
//! the actor retains guarded publication and every committed receipt.
use super::*;
use crate::db::own::matching::CheckedCandidate;

pub(in crate::swarm) struct Winner<'a> {
    meta: &'a TargetMeta,
    candidate: &'a ScanCandidate,
    outcome: Option<MatchOutcome>,
    before: Option<ChangeTime>,
    dependencies: &'a HashSet<Topic>,
}
impl Winner<'_> {
    pub(in crate::swarm) fn affected(&self, topics: &HashSet<Topic>) -> bool {
        !self.dependencies.is_disjoint(topics)
    }
    pub(in crate::swarm) fn check(
        &self,
    ) -> impl Future<Output = Result<Result<CheckedCandidate>>> + Send + 'static + use<> {
        let candidate = self.candidate.clone();
        async move { Ok(candidate.checked().await) }
    }
    pub(in crate::swarm) async fn publish(
        self,
        catalog: &SeedCatalog,
        pass: &mut Reconciliation,
        checked: Result<CheckedCandidate>,
        downgraded: &mut HashSet<Topic>,
    ) {
        let db = &catalog.db;
        let Self {
            meta,
            candidate: cand,
            outcome,
            before,
            ..
        } = self;
        let actual_id = cand.file_id;
        // Only a downgrade committed by this pass changes the state
        // expected by subsequent winners of the same topic.
        let mut slot = std::borrow::Cow::Borrowed(&meta.slot);
        if downgraded.contains(&meta.info_hash) {
            slot.to_mut().torrent_state = TorrentState::Registered;
        }
        let sample = match (outcome, before) {
            (Some(MatchOutcome::Sampled { piece }), Some(before)) => meta
                .proof
                .v1_or_merkle_piece_hash(piece)
                .and_then(|digest| cand.sample(&slot, before, piece, digest)),
            _ => None,
        };
        let result = match checked {
            Ok(location) if outcome.is_none() => location
                .recheck(db, &slot, pass.result.pending.as_ref())
                .await
                .map(|()| None),
            Ok(location) => location
                .bind(db, &slot, pass.result.pending.as_ref(), sample)
                .await
                .map(Some),
            Err(error) => Err(error),
        };
        let refresh = match result {
            Ok(None) => return,
            Ok(Some((refresh, empty))) => {
                if empty {
                    downgraded.insert(meta.info_hash);
                }
                refresh
            }
            Err(e) => {
                pass.result.errors.push(format!(
                    "{}: binding failed for {}:{}: {e:#}",
                    cand.disk_path,
                    hex::encode(meta.info_hash),
                    meta.slot.file_index
                ));
                pass.interrupted.infrastructure(e);
                return;
            }
        };
        if let Some(outcome) = outcome {
            info!(
                "hash-matched ({:?}) file_id={} ({}) → {}:{}",
                outcome,
                actual_id,
                cand.disk_path,
                hex::encode(meta.info_hash),
                meta.slot.file_index
            );
        }
        if pass.early {
            // One early turn handles exactly one topic. Only its newest
            // ticket may acknowledge the coalesced binding changes.
            pass.changed.clear();
            pass.changed.push(refresh);
        } else if pass.result.pending.is_none() {
            pass.changed.push(refresh);
        } else {
            pass.samples.record(&refresh, meta.slot.file_index);
        }
    }
}

impl Evidence {
    pub(in crate::swarm) fn bindings<'a>(
        &'a mut self,
        pass: &mut Reconciliation,
    ) -> impl Iterator<Item = Winner<'a>> + use<'a> {
        if let Some(error) = self.interrupted.0.take() {
            pass.interrupted.0.get_or_insert(error);
        }
        pass.result.errors.append(&mut self.errors);
        let topic = if pass.early { self.next_topic() } else { None };
        let metas = &self.metas;
        let candidates = &self.candidates;
        let changes = &self.changes;
        let dependencies = &self.dependencies;
        // A winning challenger can disappear before publication. Request
        // verification of the incumbent first. A successful replacement
        // supersedes that ticket in the same transaction as the binding.
        let winners = self
            .winners
            .extract_if(move |&id, _| topic.is_none_or(|hash| metas[id].info_hash == hash))
            .map(|(id, (index, outcome))| (id, index, Some(outcome)));
        self.rechecks
            .drain()
            .map(|(_, (id, index))| (id, index, None))
            .chain(winners)
            .map(move |(id, index, outcome)| Winner {
                dependencies,
                meta: &metas[id],
                candidate: &candidates[index],
                before: changes.get(&index).copied(),
                outcome,
            })
    }
}

impl SeedCatalog {
    // The final scan is the sole cache writer. Move rather than clone the
    // map. On interruption losing cached negatives just costs more probes.
    pub(in crate::swarm) fn update_misses(
        &mut self,
        evidence: &mut Evidence,
    ) -> Option<impl Future<Output = Result<Arc<HashMap<i64, u64>>>> + Send + 'static + use<>> {
        if evidence.new_misses.is_empty() {
            return None;
        }
        let mut cache = std::mem::take(&mut self.scan_miss_cache);
        let misses = std::mem::take(&mut evidence.new_misses);
        let fingerprint = evidence.index_fingerprint;
        Some(async move {
            Ok(tokio::task::spawn_blocking(move || {
                Arc::make_mut(&mut cache).extend(misses.into_iter().map(|id| (id, fingerprint)));
                cache
            })
            .await?)
        })
    }
    pub(in crate::swarm) fn accept_misses(&mut self, cache: Arc<HashMap<i64, u64>>) {
        self.scan_miss_cache = cache;
    }
}
