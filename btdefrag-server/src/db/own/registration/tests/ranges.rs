use super::*;
use crate::db::own::matching::WholeFile;
use crate::storage::{
    file_store::{FileStore, RegisterResult},
    resolve::{CandidateProof, MatchOutcome},
};

const SHIFT_EDGE: &str =
    "UPDATE torrent_files SET size=CASE file_index WHEN 1 THEN 16382 WHEN 2 THEN 2 ELSE size END";
const P: usize = 16384;

// Pieces 0, 2, 3 and the short tail belong to independent files. Piece
// 1 crosses two files and must never get credit from just one side.
fn stream() -> Vec<u8> {
    (0..4 * P + 291).map(|n| (n / P + 1) as u8).collect()
}
fn torrent() -> Vec<u8> {
    let mut raw = b"d4:infod5:filesl".to_vec();
    for (i, size) in [P, P - 1, 1, 2 * P, 291].into_iter().enumerate() {
        raw.extend(format!("d6:lengthi{size}e4:pathl1:{i}ee").as_bytes());
    }
    raw.extend(b"e4:name1:x12:piece lengthi16384e6:pieces100:");
    for piece in stream().chunks(P) {
        raw.extend(Sha1::digest(piece));
    }
    raw.extend(b"ee");
    raw
}

#[tokio::test]
async fn independent_ranges_commit_together_or_leave_no_offers() -> Result<()> {
    let raw = torrent();
    let topic = Metainfo::parse(&raw)?.info_hash;
    let data = stream();
    let hashes = data.chunks(P).map(|p| Sha1::digest(p).into()).collect();
    let proof = CandidateProof::v1(P as i64, data.len() as i64, hashes);
    for mutation in [
        "CREATE TRIGGER fail_second BEFORE INSERT ON torrent_memberships WHEN (SELECT count(*) FROM torrent_memberships)=1 BEGIN SELECT RAISE(ABORT,'second binding failed'); END",
        "UPDATE torrent_pieces SET sha1_hash=zeroblob(20) WHERE piece_index=4",
        "UPDATE torrent_files SET size=CASE file_index WHEN 2 THEN 2 WHEN 4 THEN 290 ELSE size END",
        SHIFT_EDGE,
        "neighbor",
        "intact",
    ] {
        let db = OwnDb::connect_in_memory().await?;
        seed(&db, &raw).await?;
        let dir = tempfile::tempdir()?;
        let store = FileStore::new(db.clone());
        let slots = db.list_matchable_torrent_files().await?;
        let mut seen = Vec::new();
        for slot in &slots {
            let path = dir
                .path()
                .canonicalize()?
                .join(format!("renamed-{}", slot.file_index));
            let start = slot.file_offset as usize;
            std::fs::write(&path, &data[start..start + slot.size as usize])?;
            let RegisterResult::Registered(id) = store.register_file(&path).await? else {
                panic!()
            };
            seen.push((id, path.display().to_string()));
        }
        let candidates = db.find_managed_files_for_scanned(&seen).await?;
        let mut files = Vec::new();
        for slot in &slots {
            let cand = candidates
                .iter()
                .find(|c| c.file_id == seen[slot.file_index as usize].0)
                .unwrap();
            let before = cand.check()?;
            let outcome = proof.try_verify_path_sync(
                slot.file_index,
                slot.file_offset,
                slot.size,
                std::path::Path::new(&cand.disk_path),
            )?;
            if matches!(slot.file_index, 1 | 2) {
                assert!(
                    proof
                        .whole_v1(
                            slot.file_offset,
                            slot.size,
                            MatchOutcome::Complete {
                                verified: 1,
                                total: 1
                            }
                        )
                        .is_none()
                );
                continue;
            }
            let pieces = proof
                .whole_v1(slot.file_offset, slot.size, outcome)
                .unwrap();
            files.push(WholeFile {
                slot,
                candidate: cand,
                before,
                pieces,
            });
        }
        assert_eq!(files.len(), 3);
        match mutation {
            "intact" => {}
            "neighbor" => db.mark_pieces_have(&topic, &[1]).await?,
            sql => {
                sqlx::raw_sql(sql).execute(&db.pool).await?;
            }
        }
        let result = WholeFile::publish(&db, None, &files).await;
        let have = db.get_have_piece_indices(&topic).await?;
        let memberships: i64 = sqlx::query_scalar("SELECT count(*) FROM torrent_memberships")
            .fetch_one(&db.pool)
            .await?;
        match mutation {
            // Moving the boundary *within* the untouched piece does not
            // affect any of the three proven ranges.
            "intact" | SHIFT_EDGE => {
                assert!(result?);
                assert_eq!(have, vec![0, 2, 3, 4]);
                assert_eq!(memberships, 3);
                assert_eq!(db.get_seeding_torrents().await?.len(), 1);
            }
            "neighbor" => {
                assert!(!result?);
                assert_eq!(have, vec![1]);
                assert_eq!(memberships, 0);
            }
            _ => {
                assert!(result.is_err(), "{mutation}");
                assert!(have.is_empty(), "{mutation}");
                assert_eq!(memberships, 0);
                assert!(db.get_seeding_torrents().await?.is_empty());
                let bound: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM torrent_files WHERE COALESCE(disk_path,'')<>''",
                )
                .fetch_one(&db.pool)
                .await?;
                assert_eq!(bound, 0);
            }
        }
    }
    Ok(())
}
