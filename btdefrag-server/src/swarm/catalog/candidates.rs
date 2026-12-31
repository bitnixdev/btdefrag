//! Non-exact evaluation. Only the best evidence per target survives.
mod checkpoint;
use super::{
    Arc, CandidateProof, HashMap, IndexedTarget, MatchOutcome, OwnDb, PieceIndex, Result,
    max_partial_candidate_size,
};
use crate::db::own::candidates::Candidate;
use crate::storage::resolve::CandidateReads;
use checkpoint::Prefix;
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
        candidate: Arc<Candidate>,
        failures: &CandidateReads,
    ) -> (Arc<Candidate>, Vec<(i32, MatchOutcome)>) {
        let path = Path::new(&candidate.path);
        let mut matches = Vec::new();
        let hits = self.index.try_match_candidate_sync(
            path,
            candidate.size,
            candidate.v2_pieces_root.as_deref(),
        );
        let Some(hits) = failures.checked(path, hits) else {
            return (candidate, matches);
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
        (candidate, matches)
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
    capacity: &crate::storage::capacity::IngestCapacity,
    scope: crate::db::own::candidates::Scope,
    failures: Arc<CandidateReads>,
) -> Result<HashMap<i32, (i64, String, MatchOutcome)>> {
    let specs = targets.to_vec();
    let proof = proof.clone();
    let Some((search, min, max)) = capacity.probe(move || Search::build(proof, specs)).await?
    else {
        return Ok(HashMap::new());
    };
    let Some(mut range) = db.candidate_range(min, max, scope).await? else {
        return Ok(HashMap::new());
    };
    let start = range;
    let mut prefix = if matches!(scope, crate::db::own::candidates::Scope::Admitted(..))
        && search.targets[0].proof.fixed_coverage()
        && !failures.incomplete()
    {
        Some(Prefix::new(&search, scope.checkpoint(db).await?))
    } else {
        None
    };
    let search = Arc::new(search);
    let mut winners = HashMap::<i32, Winner>::new();
    let mut checked = 0usize;
    loop {
        let page = range.page(db).await?;
        let replay = prefix.as_ref().is_some_and(Prefix::replaying);
        let Some(last) = page.last() else {
            if replay {
                prefix = Some(Prefix::new(&search, None));
                winners.clear();
                range = start;
                continue;
            }
            break;
        };
        let cursor = checkpoint::key(last);
        range = range.after(last);
        // Exact sizes were already checked. A size exact for one target
        // might still be a truncated copy of another.
        let page: Vec<_> = page.into_iter().map(Arc::new).collect();
        let before = if prefix.is_some() {
            checkpoint::stamp(&page).await?
        } else {
            None
        };
        let candidates = page
            .iter()
            .filter(|c| {
                Some(c.size) != search.common_size && prefix.as_ref().is_none_or(|p| p.probe(c))
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut work = stream::iter(candidates)
            .map(|candidate| {
                let search = search.clone();
                let failures = failures.clone();
                capacity.probe(move || search.check(candidate, &failures))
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
        drop(work);
        if let Some(progress) = &mut prefix {
            let valid = if let Some(stamp) = before
                && !failures.incomplete()
                && checkpoint::stamp(&page).await? == Some(stamp)
            {
                progress.accept(cursor, stamp, &winners)
            } else {
                false
            };
            if !valid {
                // Keep the previous durable prefix. Never checkpoint across
                // an unreadable page, even if a later page has healthy hits.
                prefix = None;
                if replay {
                    if !failures.incomplete() {
                        prefix = Some(Prefix::new(&search, None));
                    }
                    winners.clear();
                    range = start;
                }
            } else if !replay {
                scope.save(db, progress.saved(cursor, &winners)?).await?;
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
