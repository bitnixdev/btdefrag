//! Non-exact evaluation. Only the best evidence per target survives.
mod checkpoint;
use super::{
    Arc, CandidateProof, HashMap, IndexedTarget, MatchOutcome, OwnDb, PieceIndex, Result,
    max_partial_candidate_size,
};
use crate::db::own::candidates::{Candidate, Scope};
use crate::storage::resolve::CandidateReads;
use checkpoint::Prefix;
use futures::{StreamExt, stream};
use std::cmp::Reverse;
use std::path::Path;
use std::sync::Mutex;

#[derive(Default)]
struct Activity {
    phase: &'static str,
    pages: usize,
    paths: usize,
    checked: usize,
    active: usize,
    locations: std::collections::BTreeSet<i64>,
    winners: usize,
    replay: bool,
}

// The observer samples the async cursor and the blocking probes together.
// Keep only the location IDs of active workers, never a path per candidate.
#[derive(Clone)]
struct Progress {
    activity: Arc<Mutex<Activity>>,
    reads: Arc<CandidateReads>,
}

impl Progress {
    fn update(&self, change: impl FnOnce(&mut Activity)) {
        change(&mut self.activity.lock().unwrap());
    }

    fn working<T>(&self, location: Option<i64>, work: impl FnOnce() -> T) -> T {
        self.update(|a| {
            a.active += 1;
            if let Some(id) = location {
                a.locations.insert(id);
            }
        });
        let result = work();
        self.update(|a| {
            a.active -= 1;
            if let Some(id) = location {
                a.locations.remove(&id);
            }
        });
        result
    }

    fn sample(&self, targets: usize) -> String {
        let a = self.activity.lock().unwrap();
        format!(
            "phase={} targets={targets} pages={} paths={} checked={} active_workers={} location_ids={:?} read_bytes={} index_hash_bytes={} checks={} matches={} replay={}",
            a.phase,
            a.pages,
            a.paths,
            a.checked,
            a.active,
            a.locations,
            self.reads.bytes(),
            self.reads.index_hash_bytes(),
            self.reads.checks(),
            a.winners,
            a.replay
        )
    }
}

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
        let hits = self.index.match_reporting(
            path,
            candidate.size,
            candidate.v2_pieces_root.as_deref(),
            failures,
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
                    .verify_reporting(t.file_index, t.file_offset, t.file_size, path, failures),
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
    scope: Scope,
    failures: Arc<CandidateReads>,
) -> Result<HashMap<i32, (i64, String, MatchOutcome)>> {
    let progress = Progress {
        activity: Arc::new(Mutex::new(Activity {
            phase: "index",
            ..Activity::default()
        })),
        reads: failures,
    };
    let job = match scope {
        Scope::Admitted(_, id) => format!("attempt={id}"),
        Scope::Attachment(_) => "scope=attachment".to_owned(),
        Scope::Current => "scope=current".to_owned(),
    };
    let matching = search_pages(db, proof, targets, workers, capacity, scope, &progress);
    crate::storage::scan::observe_progress("matching.non_exact", matching, || {
        format!("{job} {}", progress.sample(targets.len()))
    })
    .await
}

async fn search_pages(
    db: &OwnDb,
    proof: &Arc<CandidateProof>,
    targets: &[(i32, i64, i64)],
    workers: usize,
    capacity: &crate::storage::capacity::IngestCapacity,
    scope: Scope,
    progress: &Progress,
) -> Result<HashMap<i32, (i64, String, MatchOutcome)>> {
    let failures = &progress.reads;
    let specs = targets.to_vec();
    let proof = proof.clone();
    let build = progress.clone();
    let Some((search, min, max)) = capacity
        .probe(move || build.working(None, || Search::build(proof, specs)))
        .await?
    else {
        return Ok(HashMap::new());
    };
    progress.update(|a| a.phase = "range");
    let Some(mut range) = db.candidate_range(min, max, scope).await? else {
        return Ok(HashMap::new());
    };
    let start = range;
    let mut prefix = if matches!(scope, Scope::Admitted(..))
        && search.targets[0].proof.fixed_coverage()
        && !failures.incomplete()
    {
        Some(Prefix::new(&search, scope.checkpoint(db).await?))
    } else {
        None
    };
    let search = Arc::new(search);
    let mut winners = HashMap::<i32, Winner>::new();
    loop {
        let replay = prefix.as_ref().is_some_and(Prefix::replaying);
        progress.update(|a| {
            a.phase = "page";
            a.replay = replay;
            a.winners = winners.len();
        });
        let page = range.page(db).await?;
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
        progress.update(|a| {
            a.phase = "stat";
            a.pages += 1;
            a.paths += page.len();
        });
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
        progress.update(|a| a.phase = "probe");
        let mut work = stream::iter(candidates)
            .map(|candidate| {
                let search = search.clone();
                let probe = progress.clone();
                capacity.probe(move || {
                    probe.working(Some(candidate.location_id), || {
                        search.check(candidate, &probe.reads)
                    })
                })
            })
            .buffer_unordered(workers);
        while let Some(result) = work.next().await {
            let (source, hits) = result?;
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
            progress.update(|a| {
                a.checked += 1;
                a.winners = winners.len();
            });
        }
        drop(work);
        if let Some(checkpoint) = &mut prefix {
            progress.update(|a| a.phase = "recheck");
            let valid = if let Some(stamp) = before
                && !failures.incomplete()
                && checkpoint::stamp(&page).await? == Some(stamp)
            {
                checkpoint.accept(cursor, stamp, &winners)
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
                progress.update(|a| a.phase = "checkpoint");
                scope.save(db, checkpoint.saved(cursor, &winners)?).await?;
            }
        }
    }
    progress.update(|a| a.phase = "done");
    log::debug!(
        "ingest non_exact workers={workers} {}",
        progress.sample(search.targets.len())
    );
    Ok(winners
        .into_iter()
        .map(|(index, w)| (index, (w.source.file_id, w.source.path.clone(), w.outcome)))
        .collect())
}
