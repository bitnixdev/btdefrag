//! A boundary tie can span an entire large file. Read and hash together
//! off the executor; release both buffer and permit before the next piece.
use super::*;

pub(super) async fn verified(
    capacity: &IngestCapacity,
    layout: &TorrentLayout,
    proof: &CandidateProof,
    pieces: std::ops::RangeInclusive<u32>,
) -> Result<u32> {
    let mut verified = 0;
    for index in pieces {
        let Some(expected) = proof.v1_or_merkle_piece_hash(index) else {
            continue;
        };
        let layout = layout.clone();
        // As before, a hole or unavailable neighbor contributes no credit.
        // A failed worker, in contrast, must interrupt reconciliation.
        if capacity
            .probe(move || {
                layout
                    .read_piece_sync(index)
                    .is_ok_and(|bytes| PieceHash::from(expected).matches(&bytes))
            })
            .await?
        {
            verified += 1;
        }
    }
    Ok(verified)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::layout::TorrentFile;
    use sha1::{Digest, Sha1};

    #[tokio::test]
    async fn scoring_waits_for_capacity_and_counts_only_readable_matching_edges() -> Result<()> {
        let tmp = tempfile::TempDir::new()?;
        let file = |i, size| TorrentFile {
            file_index: i,
            path: format!("{i}"),
            size,
            disk_path: tmp.path().join(format!("{i}")).display().to_string(),
            is_padding: false,
        };
        let layout = TorrentLayout::from_resolved(
            [7; 20],
            4,
            TorrentVersion::V1Only,
            vec![file(0, 1), file(1, 8), file(2, 2)],
        );
        let proof = CandidateProof::v1(
            4,
            11,
            [&b"abcd"[..], b"efgh", b"ijk"]
                .into_iter()
                .map(|s| Sha1::digest(s).into())
                .collect(),
        );
        let capacity = IngestCapacity::configured(Some(2));
        let one = capacity.hash().await?;
        let two = capacity.hash().await?;
        let mut score = Box::pin(verified(&capacity, &layout, &proof, 0..=2));
        assert!(futures::poll!(&mut score).is_pending());
        // No reads before admission. The missing last neighbor withholds
        // only the short final piece, not the readable leading edge.
        std::fs::write(tmp.path().join("0"), b"a")?;
        std::fs::write(tmp.path().join("1"), b"bcdefghi")?;
        drop(one);
        assert_eq!(score.await?, 2);
        drop(two);
        std::fs::write(tmp.path().join("2"), b"jk")?;
        assert_eq!(verified(&capacity, &layout, &proof, 0..=2).await?, 3);
        std::fs::write(tmp.path().join("0"), b"x")?;
        assert_eq!(verified(&capacity, &layout, &proof, 0..=2).await?, 2);
        assert_eq!(verified(&capacity, &layout, &proof, 0..=0).await?, 0);
        Ok(())
    }
}
