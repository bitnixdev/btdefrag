//! Shortlist exact-size candidates. Neither a stored root nor a sample
//! grants a binding or a piece. Each hit goes through the normal verifier.
use super::*;

#[derive(Default)]
pub(crate) struct SampleIndex {
    sizes: HashMap<i64, Samples>,
    // Targets authenticated by a whole, nonzero v1 piece (no root or hint).
    pieces: HashMap<usize, u32>,
}

type Digests = HashMap<[u8; 20], Vec<usize>>;

#[derive(Default)]
struct Samples {
    ranges: BTreeMap<(u64, usize), Digests>,
    roots: HashMap<[u8; 32], Vec<usize>>,
    verify: Vec<usize>,
}

impl SampleIndex {
    pub(crate) fn build(targets: &[IndexedTarget]) -> Self {
        let mut index = Self::default();
        let mut zeros = HashMap::new();
        for target in targets {
            let proof = &target.proof;
            let size = target.file_size;
            let length = proof.piece_length();
            if size <= 0
                || proof.is_synthetic(target.file_index)
                || !(1..=i64::from(MAX_PIECE)).contains(&length)
            {
                continue;
            }
            if let Some(root) = proof.v2_root(target.file_index) {
                index
                    .sizes
                    .entry(size)
                    .or_default()
                    .roots
                    .entry(root)
                    .or_default()
                    .push(target.target_id);
                continue;
            }

            // A v1 file's first bytes can be shared with its predecessor.
            // Skip known zero pieces when a more selective sample exists.
            let mut zero = None;
            let sample = proof
                .contained_pieces(target.file_offset, size)
                .find_map(|(piece, start, len)| {
                    let digest = proof.v1_or_merkle_piece_hash(piece)?;
                    if len as i64 == length
                        && digest == *zeros.entry(len).or_insert_with(|| zero_sha1(len))
                    {
                        zero.get_or_insert(((start, len), digest));
                        return None;
                    }
                    if len as i64 == length
                        && proof.v1_hashes.get(piece as usize) == Some(&digest)
                        && !proof.sha1_hints.contains_key(&target.file_index)
                    {
                        index.pieces.insert(target.target_id, piece);
                    }
                    Some(((start, len), digest))
                })
                .or(zero);
            if let Some((range, digest)) = sample {
                index
                    .sizes
                    .entry(size)
                    .or_default()
                    .ranges
                    .entry(range)
                    .or_default()
                    .entry(digest)
                    .or_default()
                    .push(target.target_id);
            } else if proof.sha1_hints.contains_key(&target.file_index)
                || (proof.merkle_tree.is_some()
                    && target.file_offset == 0
                    && size == proof.total_size)
            {
                // Per-file digests and a BEP 30 root can still verify.
                // A shared fragment alone cannot.
                index
                    .sizes
                    .entry(size)
                    .or_default()
                    .verify
                    .push(target.target_id);
            }
        }
        index
    }

    pub(crate) fn contains_size(&self, size: i64) -> bool {
        self.sizes.contains_key(&size)
    }

    pub(crate) fn nonzero_piece(&self, target: usize) -> Option<u32> {
        self.pieces.get(&target).copied()
    }

    /// Preselected bindings bypass the sample even when their size changed.
    pub(crate) fn shortlist(
        &self,
        path: &Path,
        size: i64,
        root: Option<&[u8]>,
        hits: &mut BTreeSet<usize>,
        reads: &CandidateReads,
    ) -> std::io::Result<()> {
        let Some(samples) = self.sizes.get(&size) else {
            return Ok(());
        };
        hits.extend(&samples.verify);
        if let Some(root) = root.and_then(|raw| <[u8; 32]>::try_from(raw).ok()) {
            if let Some(ids) = samples.roots.get(&root) {
                hits.extend(ids);
            }
        } else {
            // Older registrations may lack a persisted v2 root.
            hits.extend(samples.roots.values().flatten());
        }

        let mut file = None;
        for (&(start, len), digests) in &samples.ranges {
            if !hits.is_empty() && digests.values().flatten().all(|id| hits.contains(id)) {
                continue;
            }
            let file = match &mut file {
                Some(f) => f,
                None => file.insert(reads.opened(path)?),
            };
            file.seek(SeekFrom::Start(start))?;
            let digest = file_sha1(file.take(len as u64), len as u64)?;
            CandidateCost::default().hash_input(reads, len);
            if let Some(ids) = digests.get(&digest) {
                hits.extend(ids);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(id: usize, offset: i64, size: i64, proof: &Arc<CandidateProof>) -> IndexedTarget {
        IndexedTarget {
            target_id: id,
            file_index: 0,
            file_offset: offset,
            file_size: size,
            proof: proof.clone(),
        }
    }

    #[test]
    fn every_verifiable_v1_copy_survives_screening_at_all_alignments() -> Result<()> {
        // Exhaust small layouts in increasing size, including a short last
        // piece, files with two shared edges, and an initial run of zeros.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("copy");
        for length in 1..=8 {
            let data: Vec<_> = (0..(4 * length + 1))
                .map(|i| if i < length { 0 } else { i as u8 })
                .collect();
            let proof = Arc::new(CandidateProof::v1(
                length as i64,
                data.len() as i64,
                data.chunks(length)
                    .map(|p| Sha1::digest(p).into())
                    .collect(),
            ));
            for size in 1..=data.len() {
                for offset in 0..=data.len() - size {
                    let bytes = &data[offset..offset + size];
                    let name = (length, offset, size);
                    let item = target(7, offset as i64, size as i64, &proof);
                    let index = SampleIndex::build(&[item]);
                    let reads = CandidateReads::default();
                    let mut hits = BTreeSet::new();
                    std::fs::write(&path, bytes)?;
                    index.shortlist(&path, size as i64, None, &mut hits, &reads)?;
                    let outcome =
                        proof.try_verify_path_sync(0, offset as i64, size as i64, &path)?;
                    if outcome.rank().is_some() {
                        assert_eq!(hits, BTreeSet::from([7]), "layout {name:?}, {outcome:?}");
                    }
                    // Independent oracle: no part of a neighboring file
                    // can appear in a sample, even at the short final piece.
                    let contained: Vec<_> = data
                        .chunks(length)
                        .enumerate()
                        .filter_map(|(i, piece)| {
                            let start = i * length;
                            (start >= offset && start + piece.len() <= offset + size)
                                .then(|| (i as u32, (start - offset) as u64, piece.len()))
                        })
                        .collect();
                    let actual = proof.contained_pieces(offset as i64, size as i64);
                    assert_eq!(actual.len(), contained.len(), "layout {name:?}");
                    assert_eq!(actual.collect::<Vec<_>>(), contained, "layout {name:?}");
                    assert_eq!(
                        index.contains_size(size as i64),
                        !contained.is_empty(),
                        "layout {name:?}"
                    );
                    assert!(reads.bytes() <= length as u64, "layout {name:?}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn shared_ranges_are_read_once_and_known_bindings_bypass_the_sample() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("candidate");
        let proof = Arc::new(CandidateProof::v1(
            4,
            16,
            [b"head", &[0; 4], b"data", b"tail"]
                .map(|x| Sha1::digest(x).into())
                .to_vec(),
        ));
        let index = SampleIndex::build(&[target(2, 1, 15, &proof), target(8, 1, 15, &proof)]);
        let reads = CandidateReads::default();
        let mut hits = BTreeSet::new();
        index.shortlist(&path, 14, None, &mut hits, &reads)?;
        assert!(hits.is_empty());
        std::fs::write(&path, b"ead\0\0\0\0dataoops")?;
        index.shortlist(&path, 15, None, &mut hits, &reads)?;
        assert_eq!(hits, BTreeSet::from([2, 8]));
        assert_eq!(reads.bytes(), 4);
        assert_eq!(reads.index_hash_bytes(), 4);
        assert!(matches!(
            proof.try_verify_path_sync(0, 1, 15, &path)?,
            MatchOutcome::Partial {
                verified: 2,
                total: 3
            }
        ));
        std::fs::remove_file(&path)?;
        index.shortlist(&path, 15, None, &mut hits, &reads)?;
        assert_eq!(reads.bytes(), 4);
        assert!(
            index
                .shortlist(&path, 15, None, &mut BTreeSet::new(), &reads)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn v2_roots_only_shortlist_and_hybrid_still_requires_both_proofs() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("untrusted");
        let root = MerkleTree::from_data(b"body", 16384, 4).root();
        let proof = Arc::new(
            CandidateProof::v1(16384, 4, vec![Sha1::digest(b"oops").into()])
                .with_v2_file(0, 4, root, None),
        );
        let index = SampleIndex::build(&[target(1, 0, 4, &proof)]);
        let reads = CandidateReads::default();
        for (digest, expected) in [
            (Some(&root[..]), true),
            (None, true),
            (Some(&[9; 32][..]), false),
        ] {
            let mut hits = BTreeSet::new();
            index.shortlist(&path, 4, digest, &mut hits, &reads)?;
            assert_eq!(hits.contains(&1), expected);
        }
        assert_eq!(reads.bytes(), 0);
        std::fs::write(&path, b"body")?;
        assert_eq!(
            proof.try_verify_path_sync(0, 0, 4, &path)?,
            MatchOutcome::Mismatch
        );
        Ok(())
    }

    #[test]
    fn thousands_of_offsets_cost_one_piece_for_an_exact_size_miss() -> Result<()> {
        // Scale the pieces down from 16 MiB to 16 KiB while preserving
        // a 4.25-piece file and 2,250 distinct v1 alignments.
        const L: i64 = 16384;
        const SIZE: i64 = L * 17 / 4;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("miss");
        std::fs::write(&path, vec![7; SIZE as usize])?;
        let proof = Arc::new(CandidateProof::v1(L, L * 8, vec![[99; 20]; 8]));
        let targets: Vec<_> = (0..2250)
            .map(|i| target(i, i as i64 * 7, SIZE + i as i64, &proof))
            .collect();
        let exhaustive = PieceIndex::build(&targets);
        let sampled = SampleIndex::build(&targets);
        let full = CandidateReads::default();
        let fast = CandidateReads::default();
        let start = std::time::Instant::now();
        assert!(
            exhaustive
                .match_reporting(&path, SIZE, None, &full)?
                .is_empty()
        );
        let exhaustive_time = start.elapsed();
        let start = std::time::Instant::now();
        let mut hits = BTreeSet::new();
        sampled.shortlist(&path, SIZE, None, &mut hits, &fast)?;
        let sampled_time = start.elapsed();
        assert!(hits.is_empty());
        assert_eq!(fast.bytes(), L as u64);
        assert_eq!(fast.index_hash_bytes(), L as u64);
        assert!(full.index_hash_bytes() > 6000 * fast.index_hash_bytes());
        eprintln!(
            "exhaustive {} SHA-1 bytes in {exhaustive_time:?}, fast {} in {sampled_time:?}",
            full.index_hash_bytes(),
            fast.index_hash_bytes()
        );
        Ok(())
    }
}
