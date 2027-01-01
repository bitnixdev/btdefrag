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
        unique_sizes: HashSet<i64>,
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
                if let Some(path) = &meta.slot.current_disk_path {
                    paths.entry(path.clone()).or_default().push(id);
                }
                if let Some(file_id) = meta.slot.bound_file_id {
                    files.entry(file_id).or_default().push(id);
                }
            }
        }
        let mut unique_sizes = HashSet::new();
        let mut duplicates = HashSet::new();
        let positions = candidates
            .iter()
            .enumerate()
            .filter_map(|(i, c)| {
                if fast
                    && !early
                    && c.size > crate::db::own::discovery::EARLY_BYTES
                    && index.contains_size(c.size)
                    && !unique_sizes.insert(c.size)
                {
                    duplicates.insert(c.size);
                }
                (index.contains_size(c.size)
                    || files.contains_key(&c.file_id)
                    || paths.contains_key(&c.disk_path))
                .then_some(i)
            })
            .collect();
        unique_sizes.retain(|size| !duplicates.contains(size));
        Self::Sampled {
            index,
            paths,
            files,
            positions,
            unique_sizes,
        }
    }

    /// A new slot can only have reached hits() through the exact-size
    /// index. Never use a single piece to compare two possible sources.
    pub(super) fn uncontested(&self, id: usize, slot: &MatchableTorrentFile) -> Option<u32> {
        let Self::Sampled {
            index,
            unique_sizes,
            ..
        } = self
        else {
            return None;
        };
        if slot.meta_version != TorrentVersion::V1Only
            || slot.current_disk_path.is_some()
            || slot.bound_file_id.is_some()
            || slot.have_pieces != 0
            || !unique_sizes.contains(&slot.size)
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
