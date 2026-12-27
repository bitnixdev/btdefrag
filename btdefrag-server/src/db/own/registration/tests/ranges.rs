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

/// Even a higher-ranked replacement may verify a disjoint set of pieces.
/// Both sides of a shared edge must lose the old claim, not their siblings.
#[tokio::test]
async fn replacement_withholds_exactly_the_previous_slot_extent() -> Result<()> {
    use crate::db::own::TorrentState;
    let raw = torrent();
    let topic = Metainfo::parse(&raw)?.info_hash;
    let data = stream();
    for (i, expected) in [
        (0, vec![1, 2, 3, 4]),
        (1, vec![0, 2, 3, 4]),
        (2, vec![0, 2, 3, 4]),
        (3, vec![0, 1, 4]),
        (4, vec![0, 1, 2, 3]),
    ] {
        let db = OwnDb::connect_in_memory().await?;
        seed(&db, &raw).await?;
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let store = FileStore::new(db.clone());
        let slot = db.list_matchable_torrent_files().await?.remove(i);
        let offset = slot.file_offset as usize;
        let original = root.join("original");
        std::fs::write(&original, &data[offset..offset + slot.size as usize])?;
        let RegisterResult::Registered(id) = store.register_file(&original).await? else {
            panic!()
        };
        db.replace_torrent_file_binding(
            &topic,
            slot.file_index,
            id,
            original.to_str().unwrap(),
            &slot.path_in_torrent,
        )
        .await?;
        db.mark_pieces_have(&topic, &[0, 1, 2, 3, 4]).await?;
        db.update_torrent_state(&topic, TorrentState::Seeding)
            .await?;
        for same in [true, false] {
            let path = root.join(if same { "alias" } else { "replacement" });
            if same {
                std::fs::hard_link(&original, &path)?;
            } else {
                std::fs::write(&path, vec![42; slot.size as usize])?;
            }
            let file = match store.register_file(&path).await? {
                RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
            };
            let candidate = db
                .find_managed_files_for_scanned(&[(file, path.display().to_string())])
                .await?
                .pop()
                .unwrap();
            let before = db.list_matchable_torrent_files().await?.remove(i);
            let (_, empty) = candidate.bind(&db, &before, None).await?;
            assert!(!empty);
            let actual = db.get_have_piece_indices(&topic).await?;
            if same {
                assert_eq!(actual, vec![0, 1, 2, 3, 4]);
            } else {
                assert_eq!(actual, expected);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn final_verification_fences_shared_edges_and_replaces_credit_atomically() -> Result<()> {
    use crate::db::own::{TorrentState, matching::Rechecked};
    let raw = torrent();
    let topic = Metainfo::parse(&raw)?.info_hash;
    let data = stream();
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let wal = root.join("catalog.db");
    let db = OwnDb::connect(&wal).await?;
    seed(&db, &raw).await?;
    let store = FileStore::new(db.clone());
    let path = |i: i32| root.join(format!("part-{i}"));
    for slot in db.list_matchable_torrent_files().await? {
        let i = slot.file_index;
        let start = slot.file_offset as usize;
        std::fs::write(path(i), &data[start..start + slot.size as usize])?;
        let RegisterResult::Registered(id) = store.register_file(&path(i)).await? else {
            panic!()
        };
        db.replace_torrent_file_binding(
            &topic,
            i,
            id,
            path(i).to_str().unwrap(),
            &slot.path_in_torrent,
        )
        .await?;
    }
    let capacity = crate::storage::capacity::IngestCapacity::configured(Some(2));
    let check = || Rechecked::evaluate(db.clone(), topic, capacity.clone());
    db.mark_pieces_have(&topic, &[0, 1, 2, 3, 4]).await?;
    db.update_torrent_state(&topic, TorrentState::Seeding)
        .await?;
    let old = check().await?.unwrap();
    std::fs::remove_file(path(2))?;
    assert!(old.publish(&db).await.is_err());
    let missing = check().await?.unwrap();
    std::fs::write(path(2), [2])?;
    assert!(missing.publish(&db).await.is_err());
    std::fs::write(path(2), [7])?;
    std::fs::write(path(3), &data[2 * P..3 * P])?;
    let stopped = check().await?.unwrap();
    db.update_torrent_state(&topic, TorrentState::Stopped)
        .await?;
    assert!(stopped.publish(&db).await.is_err());
    assert_eq!(db.count_have_pieces(&topic).await?.0, 5);
    assert_eq!(
        check().await?.unwrap().publish(&db).await?,
        TorrentState::Stopped
    );
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 2, 4]);
    let stale = check().await?.unwrap();
    db.mark_pieces_have(&topic, &[1]).await?;
    assert!(stale.publish(&db).await.is_err());
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 1, 2, 4]);
    std::fs::remove_file(path(2))?;
    db.update_torrent_state(&topic, TorrentState::Registered)
        .await?;
    db.execute_raw(
        "CREATE TRIGGER reject_seed BEFORE UPDATE OF state ON torrents
        WHEN NEW.state='seeding' BEGIN SELECT RAISE(ABORT,'promotion rejected'); END",
    )
    .await?;
    let error = check().await?.unwrap().publish(&db).await.unwrap_err();
    assert!(format!("{error:#}").contains("promotion rejected"));
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 1, 2, 4]);
    db.execute_raw("DROP TRIGGER reject_seed").await?;
    assert_eq!(
        check().await?.unwrap().publish(&db).await?,
        TorrentState::Seeding
    );
    drop(store);
    drop(db);
    let db = OwnDb::connect(&wal).await?;
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 2, 4]);
    // A non-regular replacement cannot satisfy a piece even when
    // following it would produce the original bytes.
    let alternate = root.join("elsewhere");
    std::fs::rename(path(0), &alternate)?;
    std::os::unix::fs::symlink(alternate, path(0))?;
    Rechecked::evaluate(db.clone(), topic, capacity.clone())
        .await?
        .unwrap()
        .publish(&db)
        .await?;
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![2, 4]);
    for i in [3, 4] {
        std::fs::remove_file(path(i))?;
    }
    assert_eq!(
        Rechecked::evaluate(db.clone(), topic, capacity.clone())
            .await?
            .unwrap()
            .publish(&db)
            .await?,
        TorrentState::Registered
    );
    assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
    Ok(())
}

#[tokio::test]
async fn active_ranges_recheck_shared_edges_and_fence_late_changes() -> Result<()> {
    use crate::db::own::{TorrentState, matching::Neighbors};
    let raw = torrent();
    let topic = Metainfo::parse(&raw)?.info_hash;
    let data = stream();
    let proof = Arc::new(CandidateProof::v1(
        P as i64,
        data.len() as i64,
        data.chunks(P).map(|p| Sha1::digest(p).into()).collect(),
    ));
    for change in [
        "intact",
        "edge mismatch",
        "short",
        "late edit",
        "moved edge",
        "changed hash",
        "changed membership",
        "paused",
        "stopped",
        "late rollback",
        "missing",
        "availability",
    ] {
        let dir = tempfile::tempdir()?;
        let wal = dir.path().join("index.db");
        let db = OwnDb::connect(&wal).await?;
        seed(&db, &raw).await?;
        let store = FileStore::new(db.clone());
        let path = |i: i32| dir.path().canonicalize().unwrap().join(format!("part-{i}"));
        let mut fresh = None;
        for slot in db.list_matchable_torrent_files().await? {
            let i = slot.file_index;
            let start = slot.file_offset as usize;
            let file = path(i);
            std::fs::write(&file, &data[start..start + slot.size as usize])?;
            let RegisterResult::Registered(id) = store.register_file(&file).await? else {
                panic!()
            };
            if i == 4 {
                fresh = db
                    .find_managed_files_for_scanned(&[(id, file.display().to_string())])
                    .await?
                    .pop();
            } else {
                db.replace_torrent_file_binding(
                    &topic,
                    i,
                    id,
                    file.to_str().unwrap(),
                    &slot.path_in_torrent,
                )
                .await?;
            }
        }
        db.mark_pieces_have(&topic, &[0, 1, 2, 3]).await?;
        db.update_torrent_state(&topic, TorrentState::Seeding)
            .await?;
        let slot = db.matchable_files(Some(&[291])).await?.remove(0);
        let cand = fresh.unwrap();
        let before = cand.check()?;
        let result = proof.try_verify_path_sync(4, slot.file_offset, 291, &path(4))?;
        let file = WholeFile {
            candidate: &cand,
            slot: &slot,
            before,
            pieces: proof.whole_v1(slot.file_offset, 291, result).unwrap(),
        };
        match change {
            "edge mismatch" => std::fs::write(path(2), [7])?,
            "late rollback" => std::fs::write(path(2), [9])?,
            "short" => std::fs::write(path(3), &data[2 * P..3 * P])?,
            "missing" => std::fs::remove_file(path(2))?,
            _ => {}
        }
        let checked = Neighbors::verify(
            &db,
            topic,
            P as i64,
            proof.clone(),
            &crate::storage::capacity::IngestCapacity::configured(Some(2)),
        )
        .await;
        if change == "missing" {
            assert!(checked.is_err());
            assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 1, 2, 3]);
            continue;
        }
        let prior = checked?.unwrap();
        let mutation = match change {
            "late edit" => {
                std::fs::write(path(2), [8])?;
                None
            }
            "moved edge" => Some(SHIFT_EDGE),
            "changed hash" => {
                Some("UPDATE torrent_pieces SET sha1_hash=zeroblob(20) WHERE piece_index=1")
            }
            "changed membership" => Some("DELETE FROM torrent_memberships WHERE file_index=2"),
            "paused" => Some(
                "UPDATE managed_files SET paused=1 WHERE id IN (SELECT file_id FROM torrent_memberships WHERE file_index=1)",
            ),
            "stopped" => Some("UPDATE torrents SET state='stopped'"),
            "availability" => Some("UPDATE torrent_pieces SET have=0 WHERE piece_index=1"),
            "late rollback" => Some(
                "CREATE TRIGGER deny_tail BEFORE INSERT ON torrent_memberships BEGIN SELECT RAISE(ABORT,'reject'); END",
            ),
            _ => None,
        };
        if let Some(sql) = mutation {
            sqlx::raw_sql(sql).execute(&db.pool).await?;
        }
        let old = db.get_have_piece_indices(&topic).await?;
        let published = WholeFile::publish(&db, None, &[file], Some(&prior)).await;
        let expected = match change {
            "intact" => vec![0, 1, 2, 3, 4],
            "edge mismatch" => vec![0, 2, 3, 4],
            "short" => vec![0, 1, 2, 4],
            _ => {
                assert!(published.is_err(), "{change}");
                assert_eq!(db.get_have_piece_indices(&topic).await?, old, "{change}");
                assert!(
                    db.find_torrents_by_disk_path(path(4).to_str().unwrap())
                        .await?
                        .is_empty()
                );
                continue;
            }
        };
        assert!(published?);
        db.pool.close().await;
        let reopened = OwnDb::connect(&wal).await?;
        assert_eq!(
            reopened.get_have_piece_indices(&topic).await?,
            expected,
            "{change}"
        );
        assert_eq!(
            reopened
                .find_torrents_by_disk_path(path(4).to_str().unwrap())
                .await?
                .len(),
            1
        );
    }
    Ok(())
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
        let result = WholeFile::publish(&db, None, &files, None).await;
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
