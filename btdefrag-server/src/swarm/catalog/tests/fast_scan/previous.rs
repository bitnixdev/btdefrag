//! A changed content ID invalidates the old binding before matching.
//! Only the previous path can bypass sampling for this slot in this run.
use super::*;

pub(super) async fn edited() -> Result<Vec<Value>> {
    let mut trace = Vec::new();
    for exact in [true, false] {
        for verified in [true, false] {
            let mut catalog = fixture().await?;
            let tmp = TempDir::new()?;
            let dir = tmp.path().canonicalize()?;
            let roots = [dir.display().to_string()];
            let path = dir.join("renamed");
            std::fs::write(&path, b"bcdefghijkl")?;
            let initial = edits::register_with_mode(&mut catalog, &roots, true).await?;
            reconcile(&mut catalog, initial).await?;
            let db = catalog.db.clone();
            assert_eq!(db.get_have_piece_indices(&TOPIC).await?, [1, 2]);

            // The unbound decoy has a valid second piece too. A former
            // path must never turn into a blanket exception for its size.
            std::fs::write(dir.join("decoy"), b"bcd----ijkl")?;
            let mut data = b"bcdXXXXijkl".to_vec();
            if !verified {
                data[7..].fill(b'Y');
            }
            if !exact {
                data.extend_from_slice(b"tail");
            }
            std::fs::write(&path, data)?;
            let mut next = edits::register_with_mode(&mut catalog, &roots, true).await?;
            assert!(db.get_have_piece_indices(&TOPIC).await?.is_empty());
            // Exercise both the large-library and metadata filters after
            // the original content ID and binding have been removed.
            next.seen_files
                .extend((0..4096).map(|i| (-1, format!("/absent/{i}"))));
            let stats = reconcile(&mut catalog, next).await?;
            assert_eq!(stats.candidates_total, 2);
            let pieces = db.get_have_piece_indices(&TOPIC).await?;
            let slot = db.list_matchable_torrent_files().await?.remove(1);
            let selected = slot.current_disk_path.is_some();
            assert_eq!(
                slot.current_disk_path.as_deref(),
                verified.then(|| path.to_str().unwrap())
            );
            assert_eq!(pieces, if verified { vec![2] } else { vec![] });
            trace.push(json!({"action":"compare","args":[true,false,true,exact,false,verified],
                "state":{"inspected":true,"selected":selected,"verified":verified,"credited":pieces.contains(&2)}}));
            if !verified {
                // The next scan must forget the old path, even when it
                // later acquires a good piece outside the sample.
                std::fs::write(&path, b"bcd????ijkl")?;
                let later = edits::register_with_mode(&mut catalog, &roots, true).await?;
                reconcile(&mut catalog, later).await?;
                assert!(db.get_have_piece_indices(&TOPIC).await?.is_empty());
            }
        }
    }
    Ok(trace)
}

#[tokio::test]
async fn edits_can_recover_an_unsampled_piece_only_for_the_former_binding() -> Result<()> {
    edited().await?;
    Ok(())
}
