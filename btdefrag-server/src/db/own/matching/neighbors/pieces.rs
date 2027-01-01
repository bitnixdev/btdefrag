//! Disjoint, ordered intervals in v1 piece space. The compact evidence
//! arrays follow this order and have no entries for the gaps.
use super::*;

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Pieces {
    spans: Arc<[Range<u32>]>,
    // Indexed by piece, after checking that the registered source and
    // the offset still describe the bytes that the probe authenticated.
    pub(super) samples: Arc<std::collections::HashMap<u32, Sample>>,
    pub(super) resume: Option<u32>,
}

impl Pieces {
    pub(super) fn one(range: Range<u32>) -> Self {
        Self {
            spans: Arc::from([range]),
            samples: Default::default(),
            resume: None,
        }
    }

    pub(super) fn touching(
        slots: &[Slot],
        files: &[i32],
        probes: Option<&Samples>,
        count: u32,
        length: i64,
    ) -> Result<Self> {
        if files.is_empty() {
            return Ok(Self::one(0..count));
        }
        let mut spans: Vec<Range<u32>> = Vec::new();
        let mut samples = std::collections::HashMap::new();
        let mut resume = None;
        let mut requested = files.iter().copied().peekable();
        let mut offset = 0i64;
        for slot in slots {
            let end = offset
                .checked_add(slot.size)
                .context("slot extent overflow")?;
            ensure!(slot.size >= 0, "invalid slot extent");
            if requested.next_if_eq(&slot.file_index).is_some() {
                ensure!(slot.size > 0, "empty binding in refresh");
                let first = u32::try_from(offset / length)?;
                let after = u32::try_from(1 + (end - 1) / length)?;
                ensure!(after <= count, "binding outside layout");
                let (first, after) = if let Some(&sample) =
                    probes.and_then(|p| p.get(&slot.file_index))
                    && sample.applies(slot, offset, end, length)
                {
                    // The boundary before the sample also needs checking.
                    resume.get_or_insert(first);
                    samples.insert(sample.piece, sample);
                    (sample.piece, sample.piece + 1)
                } else {
                    (first, after)
                };
                if let Some(last) = spans.last_mut()
                    && first <= last.end
                {
                    last.end = after;
                } else {
                    spans.push(first..after);
                }
            }
            offset = end;
        }
        ensure!(requested.next().is_none(), "missing file in scan refresh");
        Ok(Self {
            spans: spans.into(),
            samples: Arc::new(samples),
            resume,
        })
    }

    pub(super) fn ranges(&self) -> &[Range<u32>] {
        &self.spans
    }

    pub(super) fn len(&self) -> usize {
        self.spans.iter().map(Range::len).sum()
    }

    pub(super) fn turns(&self, limit: u32) -> impl Iterator<Item = Range<u32>> {
        self.ranges().iter().flat_map(move |range| {
            range
                .clone()
                .step_by(limit as usize)
                .map(move |start| start..(start + limit).min(range.end))
        })
    }

    /// Capture both sides of shared boundaries, even when they are
    /// outside the selected files. Do not stat unrelated files in gaps.
    pub(super) fn sources(&self, layout: &TorrentLayout, length: i64) -> Arc<[usize]> {
        let mut indices = Vec::new();
        let mut through = 0;
        for range in self.ranges() {
            let first = i64::from(range.start) * length;
            let end = i64::from(range.end).saturating_mul(length);
            let start = layout
                .files
                .partition_point(|s| s.offset_in_torrent + s.size <= first);
            let until = layout.files.partition_point(|s| s.offset_in_torrent < end);
            indices.extend((start.max(through)..until).filter(|&i| layout.files[i].size > 0));
            through = until;
        }
        indices.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_selection_agrees_with_every_contributing_byte() -> Result<()> {
        // Exercise every subset of each layout, covering gaps, empty neighbors,
        // two requested files sharing one piece, and a short final piece.
        for length in 1..=7 {
            for sizes in [
                [1, 2, 7, 4, 1],
                [3, 0, 1, 0, 5],
                [1, 31, 1, 3, 14],
                [4, 4, 4, 4, 4],
            ] {
                let slots = sizes
                    .into_iter()
                    .enumerate()
                    .map(|(i, size)| Slot {
                        file_index: i as i32,
                        size,
                        disk_path: String::new(),
                        location: None,
                        file_id: None,
                        registered_size: None,
                        device: None,
                        inode: None,
                        mtime_ns: None,
                        eligible: true,
                    })
                    .collect::<Vec<_>>();
                let layout = TorrentLayout::from_resolved(
                    [5; 20],
                    length,
                    TorrentVersion::V1Only,
                    slots
                        .iter()
                        .map(|s| TorrentFile {
                            file_index: s.file_index,
                            size: s.size,
                            disk_path: String::new(),
                            path: String::new(),
                            is_padding: false,
                        })
                        .collect(),
                );
                let owners = slots
                    .iter()
                    .flat_map(|s| std::iter::repeat_n(s.file_index, s.size as usize))
                    .collect::<Vec<_>>();
                for mask in 0..1 << slots.len() {
                    let files = slots
                        .iter()
                        .filter(|s| s.size > 0 && mask & (1 << s.file_index) != 0)
                        .map(|s| s.file_index)
                        .collect::<Vec<_>>();
                    let pieces =
                        Pieces::touching(&slots, &files, None, layout.total_pieces, length)?;
                    let mut expected = Vec::new();
                    let mut sources = std::collections::BTreeSet::new();
                    for (i, bytes) in owners.chunks(length as usize).enumerate() {
                        if files.is_empty() || bytes.iter().any(|id| files.contains(id)) {
                            expected.push(i as u32);
                            sources.extend(bytes.iter().map(|id| *id as usize));
                        }
                    }
                    assert_eq!(
                        pieces
                            .ranges()
                            .iter()
                            .cloned()
                            .flatten()
                            .collect::<Vec<_>>(),
                        expected,
                        "sizes={sizes:?} length={length} files={files:?}"
                    );
                    assert!(pieces.ranges().windows(2).all(|p| p[0].end < p[1].start));
                    for limit in [1, 3, 64] {
                        assert!(pieces.turns(limit).all(|r| r.len() <= limit as usize));
                        assert_eq!(pieces.turns(limit).flatten().collect::<Vec<_>>(), expected);
                    }
                    assert_eq!(
                        &*pieces.sources(&layout, length),
                        sources.into_iter().collect::<Vec<_>>()
                    );
                }
                for bad in [vec![0, 0], vec![5], vec![-1], vec![4, 0]] {
                    assert!(
                        Pieces::touching(&slots, &bad, None, layout.total_pieces, length).is_err()
                    );
                }
            }
        }
        Ok(())
    }
}
