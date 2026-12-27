//! Non-exact candidate evaluation. No catalog, swarm or write access is
//! needed while reading pieces. Only the best evidence per target survives.
use super::{
    Arc, CandidateProof, HashMap, IndexedTarget, MatchOutcome, OwnDb, PieceIndex, Result,
    max_partial_candidate_size,
};
use crate::db::own::candidates::Candidate;
use crate::storage::resolve::ReadFailures;
use futures::{StreamExt, stream};
use std::cmp::Reverse;
use std::path::Path;

struct Search {
    index: PieceIndex,
    targets: Vec<IndexedTarget>,
    common_size: Option<i64>,
}

impl Search {
    fn build(proof: Arc<CandidateProof>, specs: Vec<(i32, i64, i64)>) -> Option<(Self, i64, i64)> {
        let mut targets = Vec::new();
        let mut min = i64::MAX;
        let mut max = 0;
        for (file_index, file_offset, file_size) in specs {
            let Some(lower) = proof.min_verifiable_size(file_index, file_offset, file_size) else {
                continue;
            };
            min = min.min(lower);
            max = max.max(max_partial_candidate_size(file_size, proof.piece_length()));
            targets.push(IndexedTarget {
                target_id: targets.len(),
                file_index,
                file_offset,
                file_size,
                proof: proof.clone(),
            });
        }
        let size = targets.first()?.file_size;
        let common_size = targets.iter().all(|t| t.file_size == size).then_some(size);
        let index = PieceIndex::build(&targets);
        (!index.is_empty() && min <= max).then_some((
            Self {
                index,
                targets,
                common_size,
            },
            min,
            max,
        ))
    }

    fn check(
        &self,
        candidate: Candidate,
        failures: &ReadFailures,
    ) -> (Arc<Candidate>, Vec<(i32, MatchOutcome)>) {
        let path = Path::new(&candidate.path);
        let mut matches = Vec::new();
        let hits = self.index.try_match_candidate_sync(
            path,
            candidate.size,
            candidate.v2_pieces_root.as_deref(),
        );
        let Some(hits) = failures.checked(path, hits) else {
            return (Arc::new(candidate), matches);
        };
        for id in hits {
            let t = &self.targets[id];
            if candidate.size == t.file_size {
                continue;
            }
            let Some(outcome) = failures.checked(
                path,
                t.proof
                    .try_verify_path_sync(t.file_index, t.file_offset, t.file_size, path),
            ) else {
                continue;
            };
            if outcome.rank().is_some() {
                matches.push((t.file_index, outcome));
            }
        }
        (Arc::new(candidate), matches)
    }
}

struct Winner {
    source: Arc<Candidate>,
    outcome: MatchOutcome,
}

impl Winner {
    // The old query sorted newest first, with equal timestamps visited
    // in size, managed id and location id order. Never use task finish order.
    fn priority(&self) -> impl Ord + '_ {
        let c = &self.source;
        (
            self.outcome.rank(),
            c.verified_at.as_str(),
            Reverse((c.size, c.file_id, c.location_id)),
        )
    }
}

pub(super) async fn resolve(
    db: &OwnDb,
    proof: &Arc<CandidateProof>,
    targets: &[(i32, i64, i64)],
    workers: usize,
    scope: crate::db::own::candidates::Scope,
    failures: Arc<ReadFailures>,
) -> Result<HashMap<i32, (i64, String, MatchOutcome)>> {
    let specs = targets.to_vec();
    let proof = proof.clone();
    let Some((search, min, max)) =
        tokio::task::spawn_blocking(move || Search::build(proof, specs)).await?
    else {
        return Ok(HashMap::new());
    };
    let Some(mut range) = db.candidate_range(min, max, scope).await? else {
        return Ok(HashMap::new());
    };
    let search = Arc::new(search);
    let mut winners = HashMap::<i32, Winner>::new();
    let mut checked = 0usize;
    loop {
        let page = range.page(db).await?;
        let Some(last) = page.last() else { break };
        range = range.after(last);
        // Exact sizes were already checked. A size exact for one target
        // might still be a truncated copy of another.
        let candidates = page
            .into_iter()
            .filter(|c| Some(c.size) != search.common_size);
        let mut work = stream::iter(candidates)
            .map(|candidate| {
                let search = search.clone();
                let failures = failures.clone();
                tokio::task::spawn_blocking(move || search.check(candidate, &failures))
            })
            .buffer_unordered(workers);
        while let Some(result) = work.next().await {
            let (source, hits) = result?;
            checked += 1;
            for (index, outcome) in hits {
                let next = Winner {
                    source: source.clone(),
                    outcome,
                };
                if winners
                    .get(&index)
                    .is_none_or(|prev| next.priority() > prev.priority())
                {
                    winners.insert(index, next);
                }
            }
        }
    }
    log::debug!(
        "ingest non_exact targets={} checked={checked} workers={workers}",
        search.targets.len()
    );
    Ok(winners
        .into_iter()
        .map(|(index, w)| (index, (w.source.file_id, w.source.path.clone(), w.outcome)))
        .collect())
}
