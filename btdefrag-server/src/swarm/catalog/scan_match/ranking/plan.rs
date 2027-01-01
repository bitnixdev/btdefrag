//! Preserve original positions for ranking, publication and boundary ties.
//! Filter before scheduling probes so unrelated files don't cost a stat
//! or a trip through the blocking pool.
use super::*;
use crate::storage::resolve::{CandidateReads, SampleIndex};
use std::collections::BTreeSet;

pub(super) enum Plan {
    Exhaustive(PieceIndex),
    Sampled {
        index: SampleIndex,
        paths: HashMap<String, Vec<usize>>,
        files: HashMap<i64, Vec<usize>>,
        positions: Vec<usize>,
    },
}

impl Plan {
    pub(super) fn build(
        targets: &[IndexedTarget],
        metas: &[TargetMeta],
        candidates: &[ScanCandidate],
        early: bool,
        fast: bool,
    ) -> Self {
        // Registration can only publish complete exact copies. Screening
        // those pages is safe even when the final pass is exhaustive.
        if !fast && !early {
            return Self::Exhaustive(PieceIndex::build(targets));
        }
        let index = SampleIndex::build(targets);
        let mut paths = HashMap::<_, Vec<_>>::new();
        let mut files = HashMap::<_, Vec<_>>::new();
        if !early {
            for (id, meta) in metas.iter().enumerate() {
                if let Some(path) = meta
                    .slot
                    .current_disk_path
                    .as_ref()
                    .or(meta.previous_path.as_ref())
                {
                    paths.entry(path.clone()).or_default().push(id);
                }
                if let Some(file_id) = meta.slot.bound_file_id {
                    files.entry(file_id).or_default().push(id);
                }
            }
        }
        let positions = candidates
            .iter()
            .enumerate()
            .filter_map(|(i, c)| {
                (index.contains_size(c.size)
                    || files.contains_key(&c.file_id)
                    || paths.contains_key(&c.disk_path))
                .then_some(i)
            })
            .collect();
        Self::Sampled {
            index,
            paths,
            files,
            positions,
        }
    }

    /// Only slots reached exclusively through the sample index qualify.
    /// A previous path can bypass the probe, so compare those copies in full.
    pub(super) fn locating_piece(&self, id: usize, meta: &TargetMeta) -> Option<u32> {
        let Self::Sampled { index, .. } = self else {
            return None;
        };
        let slot = &meta.slot;
        if slot.meta_version != TorrentVersion::V1Only
            || meta.previous_path.is_some()
            || slot.current_disk_path.is_some()
            || slot.bound_file_id.is_some()
            || slot.have_pieces != 0
            || slot.size <= crate::db::own::discovery::EARLY_BYTES
        {
            return None;
        }
        index.nonzero_piece(id)
    }

    pub(super) fn len(&self, candidates: &[ScanCandidate]) -> usize {
        match self {
            Self::Exhaustive(index) if index.is_empty() => 0,
            Self::Exhaustive(_) => candidates.len(),
            Self::Sampled { positions, .. } => positions.len(),
        }
    }

    pub(super) fn position(&self, i: usize) -> usize {
        match self {
            Self::Exhaustive(_) => i,
            Self::Sampled { positions, .. } => positions[i],
        }
    }

    pub(super) fn exhaustive(&self) -> bool {
        matches!(self, Self::Exhaustive(_))
    }

    pub(super) fn hits(&self, cand: &ScanCandidate) -> std::io::Result<Vec<usize>> {
        let path = std::path::Path::new(&cand.disk_path);
        let root = cand.v2_pieces_root.as_deref();
        match self {
            Self::Exhaustive(index) => index.try_match_candidate_sync(path, cand.size, root),
            Self::Sampled {
                index,
                files,
                paths,
                ..
            } => {
                let mut hits = BTreeSet::new();
                if let Some(ids) = files.get(&cand.file_id) {
                    hits.extend(ids);
                }
                if let Some(ids) = paths.get(&cand.disk_path) {
                    hits.extend(ids);
                }
                index.shortlist(path, cand.size, root, &mut hits, &CandidateReads::default())?;
                Ok(hits.into_iter().collect())
            }
        }
    }
}
