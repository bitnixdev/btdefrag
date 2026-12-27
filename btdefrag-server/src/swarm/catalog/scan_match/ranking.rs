//! Preserve incumbent ranks and every boundary tie across CPU turns.
//! No permits survive a turn. Limits are declared bytes, not physical
//! work: a single large candidate or a high fan-out hit can exceed them.
use super::*;

type Rank = (u8, u32);
type Hit = (usize, MatchOutcome);
#[derive(Default)]
struct Ranking {
    current_ranks: HashMap<usize, std::result::Result<Option<Rank>, ()>>,
    best_by_target: HashMap<usize, (Rank, Vec<Hit>)>,
    tied_with_current: HashMap<usize, Vec<Hit>>,
    refresh_same_path: HashMap<usize, Hit>,
}
#[derive(Default)]
pub(super) struct Report {
    pub(super) selections: Vec<(usize, TargetSelection)>,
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

impl Search {
    pub(super) async fn rank(mut self) -> Result<(Self, Report)> {
        let capacity = self.capacity.clone();
        let indexed = std::mem::take(&mut self.indexed);
        let index = capacity.probe(move || PieceIndex::build(&indexed)).await?;
        if index.is_empty() {
            return Ok((self, Report::default()));
        }
        let mut state = (self, index, Ranking::default(), Report::default());
        let mut start = 0;
        while start < state.0.candidates.len() {
            let end = start + turn(state.0.candidates[start..].iter().map(|c| c.size));
            state = capacity
                .probe(move || {
                    let (search, index, ranking, report) = &mut state;
                    ranking.check(search, index, report, start..end);
                    state
                })
                .await?;
            start = end;
        }
        capacity
            .probe(move || {
                let (search, index, ranking, mut report) = state;
                drop(index);
                report.selections = ranking.choose();
                (search, report)
            })
            .await
    }
}
impl Ranking {
    fn check(
        &mut self,
        search: &Search,
        index: &PieceIndex,
        report: &mut Report,
        range: std::ops::Range<usize>,
    ) {
        let Self {
            current_ranks,
            best_by_target,
            tied_with_current,
            refresh_same_path,
        } = self;
        let Report {
            changes,
            new_misses,
            io_errors,
            ..
        } = report;
        let verify_specs = &search.metas;
        let early = search.early;
        for cand_idx in range {
            let cand = &search.candidates[cand_idx];
            if search.cached_misses.get(&cand.file_id) == Some(&search.index_fingerprint) {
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
                            io_errors
                                .push(format!("{path}: bound candidate verification failed: {e}"));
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
                        if spec.slot.current_disk_path.as_deref() == Some(cand.disk_path.as_str()) {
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
    }
    fn choose(self) -> Vec<(usize, TargetSelection)> {
        let Self {
            best_by_target,
            tied_with_current,
            refresh_same_path,
            ..
        } = self;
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

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
