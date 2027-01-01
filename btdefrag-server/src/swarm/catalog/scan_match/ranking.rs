//! Preserve incumbent ranks and every boundary tie across CPU turns.
//! No permits survive a turn. Limits are declared bytes, not physical
//! work: a single large candidate or a high fan-out hit can exceed them.
use super::*;
use crate::storage::scan::MatchActivity;
use futures::{StreamExt, stream};
use std::ops::Range;
use std::sync::{Mutex, OnceLock};

mod competition;
mod plan;
use competition::Competition;
use plan::Plan;

type Rank = (u8, u32);
type Hit = (usize, MatchOutcome);
type Incumbent = OnceLock<std::result::Result<Option<Rank>, ()>>;

struct Comparisons {
    search: Search,
    index: Plan,
    current_ranks: Vec<Incumbent>,
    ranking: Mutex<Ranking>,
}
#[derive(Default)]
struct Ranking {
    samples: HashMap<usize, Competition>,
    best_by_target: HashMap<usize, (Rank, Vec<Hit>)>,
    tied_with_current: HashMap<usize, Vec<Hit>>,
    refresh_same_path: HashMap<usize, Hit>,
}
#[derive(Default)]
pub(super) struct Report {
    pub(super) selections: Vec<(usize, TargetSelection)>,
    pub(super) rechecks: HashMap<Topic, (usize, usize)>,
    pub(super) new_misses: Vec<i64>,
    pub(super) io_errors: Vec<String>,
    pub(super) changes: HashMap<usize, ChangeTime>,
}

fn turn(sizes: impl Iterator<Item = i64>) -> usize {
    const BYTES: i64 = 16 * 1024 * 1024;
    let mut remaining = BYTES;
    let mut count = 0;
    for size in sizes.take(64) {
        if count != 0 && size > remaining {
            break;
        }
        count += 1;
        remaining = remaining.saturating_sub(size.max(0));
        if remaining <= 0 {
            break;
        }
    }
    count
}

// Advance as each turn completes. A large file must not hold up the
// other lanes or require buffering the rest of the library behind it.
async fn compare(
    capacity: &IngestCapacity,
    activity: &MatchActivity,
    turns: impl Iterator<Item = Range<usize>>,
    check: impl Fn(Range<usize>) -> Report + Clone + Send + 'static,
) -> Result<Report> {
    let mut work = stream::iter(turns)
        .map(|range| {
            let check = check.clone();
            let activity = activity.clone();
            capacity.probe(move || {
                let n = range.len() as u64;
                activity.update(|p| p.active_probes += 1);
                let report = check(range);
                activity.update(|p| {
                    p.active_probes -= 1;
                    p.candidates_checked += n;
                });
                report
            })
        })
        .buffer_unordered(capacity.probe_concurrency());
    let mut report = Report::default();
    while let Some(batch) = work.next().await {
        let batch = batch?;
        report.new_misses.extend(batch.new_misses);
        for (topic, hit) in batch.rechecks {
            report
                .rechecks
                .entry(topic)
                .and_modify(|old| *old = (*old).min(hit))
                .or_insert(hit);
        }
        report.io_errors.extend(batch.io_errors);
        report.changes.extend(batch.changes);
    }
    Ok(report)
}

impl Search {
    pub(super) async fn rank(mut self) -> Result<(Self, Report)> {
        let capacity = self.capacity.clone();
        let indexed = std::mem::take(&mut self.indexed);
        let metas = self.metas.clone();
        let candidates = self.candidates.clone();
        let early = self.early;
        let fast = self.fast;
        let index = capacity
            .probe(move || Plan::build(&indexed, &metas, &candidates, early, fast))
            .await?;
        let count = index.len(&self.candidates);
        if count == 0 {
            return Ok((self, Report::default()));
        }
        let candidates = self.candidates.clone();
        let activity = self.activity.clone();
        activity.update(|p| {
            p.step = btdefrag_web_types::MatchStep::Comparing;
            p.candidates_checked = 0;
            p.candidates_total = count as u64;
        });
        let comparisons = Arc::new(Comparisons {
            current_ranks: (0..self.metas.len()).map(|_| OnceLock::new()).collect(),
            search: self,
            index,
            ranking: Mutex::default(),
        });
        let mut start = 0;
        let turns = std::iter::from_fn(|| {
            if start == count {
                return None;
            }
            let end = start
                + turn((start..count).map(|i| candidates[comparisons.index.position(i)].size));
            let range = start..end;
            start = end;
            Some(range)
        });
        let shared = comparisons.clone();
        let mut report = compare(&capacity, &activity, turns, move |range| {
            shared.check(range)
        })
        .await?;
        capacity
            .probe(move || {
                let Comparisons {
                    search, ranking, ..
                } = Arc::into_inner(comparisons).expect("all comparison turns finished");
                report.selections = ranking.into_inner().expect("ranking poisoned").choose();
                (search, report)
            })
            .await
    }
}
impl Comparisons {
    fn check(&self, range: Range<usize>) -> Report {
        let Self { search, index, .. } = self;
        let mut report = Report::default();
        let Report {
            changes,
            new_misses,
            io_errors,
            rechecks,
            ..
        } = &mut report;
        let verify_specs = &search.metas;
        let early = search.early;
        for position in range {
            let cand_idx = index.position(position);
            let cand = &search.candidates[cand_idx];
            if index.exhaustive()
                && search.cached_misses.get(&cand.file_id) == Some(&search.index_fingerprint)
            {
                continue;
            }
            let before = match cand.check() {
                Ok(before) => {
                    if early {
                        changes.insert(cand_idx, before);
                    }
                    before
                }
                Err(e) => {
                    io_errors.push(format!(
                        "{}: candidate verification failed: {e}",
                        cand.disk_path
                    ));
                    continue;
                }
            };
            let hits = match index.hits(cand) {
                Ok(hits) => hits,
                Err(e) => {
                    io_errors.push(format!("{}: piece-index read failed: {e}", cand.disk_path));
                    continue;
                }
            };
            if hits.is_empty() {
                match cand.check() {
                    // A sample miss says nothing about later pieces. It
                    // must never suppress a subsequent exhaustive search.
                    Ok(_) if index.exhaustive() => new_misses.push(cand.file_id),
                    Ok(_) => {}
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
                // The v1 layout verifier can check a known path once,
                // including its neighbors. If another copy competes for
                // this slot, its comparison still measures the incumbent.
                if search.fast
                    && !early
                    && spec.slot.meta_version == TorrentVersion::V1Only
                    && spec.slot.bound_file_id == Some(cand.file_id)
                    && spec.slot.current_disk_path.as_deref() == Some(&cand.disk_path)
                {
                    // The same binding needs no ranking read. In particular,
                    // startup may have recovered just the two shared edges.
                    // One guarded layout check covers every such file.
                    if spec.slot.have_pieces == 0
                        || spec.slot.missing_interior
                        || (!spec.is_active_swarm
                            && spec.slot.torrent_state != TorrentState::Stopped)
                    {
                        rechecks
                            .entry(spec.info_hash)
                            .or_insert((target_id, cand_idx));
                    }
                    continue;
                }
                let due = if !early && let Some(piece) = index.locating_piece(target_id, &spec.slot)
                {
                    changes.insert(cand_idx, before);
                    self.ranking
                        .lock()
                        .expect("ranking poisoned")
                        .samples
                        .entry(target_id)
                        .or_default()
                        .hit(cand_idx, piece)
                } else {
                    [None, Some(cand_idx)]
                };
                for source in due.into_iter().flatten() {
                    // The first hit may be from an earlier worker. Recheck
                    // its location before opening it for a full comparison.
                    if source != cand_idx {
                        let first = &search.candidates[source];
                        if let Err(e) = first.check() {
                            io_errors.push(format!(
                                "{}: candidate verification failed: {e}",
                                first.disk_path
                            ));
                            continue;
                        }
                    }
                    self.verify_hit(target_id, source, io_errors);
                }
            }
        }
        report
    }

    fn verify_hit(&self, target_id: usize, cand_idx: usize, io_errors: &mut Vec<String>) {
        let spec = &self.search.metas[target_id];
        let cand = &self.search.candidates[cand_idx];
        let outcome = match spec.proof.try_verify_path_sync(
            spec.slot.file_index,
            spec.slot.file_offset,
            spec.slot.size,
            std::path::Path::new(&cand.disk_path),
        ) {
            Ok(outcome) => outcome,
            Err(error) => {
                io_errors.push(format!(
                    "{}: candidate verification failed: {error}",
                    cand.disk_path
                ));
                return;
            }
        };
        // A later page may contain a stronger partial or the
        // neighboring bytes that decide a shared boundary.
        if self.search.early && !outcome.is_complete() {
            return;
        }
        let Some(rank) = outcome.rank() else {
            return;
        };
        // A missing binding can be relocated. Any other failed
        // read leaves its rank unknown, not worse than a partial.
        let Ok(current_rank) = *self.current_ranks[target_id].get_or_init(|| {
            let Some(path) = spec.slot.current_disk_path.as_deref() else {
                return Ok(None);
            };
            if path == cand.disk_path {
                return Ok(Some(rank));
            }
            match spec.proof.try_verify_path_sync(
                spec.slot.file_index,
                spec.slot.file_offset,
                spec.slot.size,
                std::path::Path::new(path),
            ) {
                Ok(outcome) => Ok(outcome.rank()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => {
                    io_errors.push(format!("{path}: bound candidate verification failed: {e}"));
                    Err(())
                }
            }
        }) else {
            return;
        };

        // Only the in-memory decision is serialized. The incumbent
        // and candidate disk reads above run outside this lock.
        let mut ranking = self.ranking.lock().expect("ranking poisoned");
        if let Some(cur) = current_rank {
            if rank < cur {
                return;
            }
            if rank == cur {
                if spec.slot.current_disk_path.as_deref() == Some(cand.disk_path.as_str()) {
                    // Same bound path became valid/repaired on disk while DB
                    // piece state or non-Stopped swarm state is stale.
                    if spec.slot.bound_file_id != Some(cand.file_id)
                        || outcome.verified_pieces() > spec.slot.have_pieces
                        || (!spec.is_active_swarm
                            && spec.slot.torrent_state != TorrentState::Stopped)
                    {
                        ranking
                            .refresh_same_path
                            .entry(target_id)
                            .and_modify(|hit| {
                                if cand_idx < hit.0 {
                                    *hit = (cand_idx, outcome);
                                }
                            })
                            .or_insert((cand_idx, outcome));
                    }
                } else if spec.has_shared_boundary
                    && matches!(
                        outcome,
                        MatchOutcome::InteriorVerified { .. } | MatchOutcome::Partial { .. }
                    )
                    && spec.slot.total_pieces > 0
                    && spec.slot.have_pieces < spec.slot.total_pieces
                {
                    ranking
                        .tied_with_current
                        .entry(target_id)
                        .or_default()
                        .push((cand_idx, outcome));
                }
                return;
            }
        }

        ranking.consider(
            target_id,
            rank,
            (cand_idx, outcome),
            spec.has_shared_boundary,
        );
    }
}
impl Ranking {
    fn consider(
        &mut self,
        target_id: usize,
        rank: Rank,
        (cand_idx, outcome): Hit,
        shared_boundary: bool,
    ) {
        match self.best_by_target.entry(target_id) {
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert((rank, vec![(cand_idx, outcome)]));
            }
            std::collections::hash_map::Entry::Occupied(mut e) => {
                let (prev_rank, list) = e.get_mut();
                if rank > *prev_rank {
                    *prev_rank = rank;
                    *list = vec![(cand_idx, outcome)];
                } else if rank == *prev_rank
                    && shared_boundary
                    && matches!(
                        outcome,
                        MatchOutcome::InteriorVerified { .. } | MatchOutcome::Partial { .. }
                    )
                {
                    // Retain ALL equal-best boundary-bearing candidates so
                    // shared boundary pieces are scored before choosing one.
                    list.push((cand_idx, outcome));
                } else if rank == *prev_rank && cand_idx < list[0].0 {
                    list[0] = (cand_idx, outcome);
                }
            }
        }
    }
    fn choose(self) -> Vec<(usize, TargetSelection)> {
        let Self {
            samples,
            best_by_target,
            tied_with_current,
            refresh_same_path,
        } = self;
        let mut out: Vec<_> = samples
            .into_iter()
            .filter_map(|(id, contest)| Some((id, contest.single()?)))
            .collect();
        let mut seen_targets = std::collections::HashSet::new();

        for (target_id, (_rank, mut cands)) in best_by_target {
            seen_targets.insert(target_id);
            if cands.len() == 1 {
                let (cand_idx, outcome) = cands[0];
                out.push((target_id, TargetSelection::Direct { cand_idx, outcome }));
            } else {
                cands.sort_unstable_by_key(|hit| hit.0);
                out.push((
                    target_id,
                    TargetSelection::BoundaryTie {
                        compare_against_current: false,
                        candidates: cands,
                    },
                ));
            }
        }
        for (target_id, mut cands) in tied_with_current {
            if seen_targets.insert(target_id) {
                cands.sort_unstable_by_key(|hit| hit.0);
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

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn blocked_turns_share_capacity_and_only_finished_candidates_count() -> Result<()> {
        use tokio::sync::{mpsc, oneshot};
        use tokio::time::{Duration, timeout};
        for (workers, width) in [(1, 1), (2, 1), (3, 2), (4, 3), (5, 4), (24, 4)] {
            let capacity = IngestCapacity::configured(Some(workers));
            let activity = MatchActivity::default();
            let (started, mut turns) = mpsc::unbounded_channel();
            let ranges = (0..=width).map(|i| 2 * i..2 * i + 2);
            let work = compare(&capacity, &activity, ranges, move |range| {
                let (release, gate) = oneshot::channel::<()>();
                started.send((range.start, release)).unwrap();
                gate.blocking_recv().unwrap();
                Report {
                    new_misses: vec![range.start as i64],
                    ..Default::default()
                }
            });
            let observe = async {
                let mut running = Vec::new();
                for _ in 0..width {
                    running.push(turns.recv().await.unwrap());
                }
                let sample = activity.sample().1;
                assert_eq!(sample.active_probes as usize, width);
                assert_eq!(sample.candidates_checked, 0);
                running.sort_by_key(|t| t.0);
                // Finish the last dispatched turn. The next must start
                // even while every earlier turn is still blocked.
                running.pop().unwrap().1.send(()).unwrap();
                let next = turns.recv().await.unwrap();
                assert_eq!(next.0, width * 2);
                let sample = activity.sample().1;
                assert_eq!(sample.active_probes as usize, width);
                assert_eq!(sample.candidates_checked, 2);
                next.1.send(()).unwrap();
                for (_, release) in running {
                    release.send(()).unwrap();
                }
            };
            let mut report = timeout(Duration::from_secs(5), async {
                tokio::join!(work, observe).0
            })
            .await??;
            report.new_misses.sort_unstable();
            assert_eq!(
                report.new_misses,
                (0..=width as i64).map(|i| 2 * i).collect::<Vec<_>>()
            );
            let sample = activity.sample().1;
            assert_eq!(sample.active_probes, 0);
            assert_eq!(sample.candidates_checked, (width as u64 + 1) * 2);
        }
        Ok(())
    }

    #[test]
    fn candidate_priority_and_boundary_ties_ignore_completion_order() {
        let weaker = MatchOutcome::Partial {
            verified: 1,
            total: 3,
        };
        let stronger = MatchOutcome::InteriorVerified {
            verified: 2,
            total: 3,
        };
        for a in 0..3 {
            for b in (0..3).filter(|&b| b != a) {
                for shared in [false, true] {
                    let mut ranking = Ranking::default();
                    for i in [a, b, 3 - a - b] {
                        let outcome = if i == 1 { weaker } else { stronger };
                        ranking.consider(0, outcome.rank().unwrap(), (i, outcome), shared);
                    }
                    let picks = ranking.choose();
                    assert_eq!(picks.len(), 1);
                    match &picks[0].1 {
                        TargetSelection::Direct { cand_idx, outcome } => {
                            assert!(!shared);
                            assert_eq!((*cand_idx, *outcome), (0, stronger));
                        }
                        TargetSelection::BoundaryTie {
                            compare_against_current,
                            candidates,
                        } => {
                            assert!(shared && !compare_against_current);
                            assert_eq!(candidates, &[(0, stronger), (2, stronger)]);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn turns_always_advance_and_cover_the_original_order() {
        let mib = 1024 * 1024;
        for len in [0, 1, 63, 64, 65, 1025] {
            for cycle in [
                &[0][..],
                &[mib],
                &[15 * mib, mib, 9 * mib],
                &[1, i64::MAX, 0, 2 * mib, 10 * mib],
            ] {
                let sizes: Vec<i64> = cycle.iter().copied().cycle().take(len).collect();
                let mut offset = 0;
                while offset < len {
                    let n = turn(sizes[offset..].iter().copied());
                    assert!((1..=64).contains(&n));
                    let end = offset + n;
                    let bytes: i128 = sizes[offset..end].iter().map(|&x| i128::from(x)).sum();
                    assert!(n == 1 || bytes <= 16 * 1024 * 1024);
                    assert!(
                        end == len
                            || n == 64
                            || bytes >= 16 * 1024 * 1024
                            || bytes + i128::from(sizes[end]) > 16 * 1024 * 1024
                    );
                    offset = end;
                }
                assert_eq!(offset, len);
            }
        }
    }
}
