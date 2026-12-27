use super::{Metainfo, OwnDb, Result, torrent};
use crate::storage::file_store::{FileStore, RegisterResult};

#[tokio::test]
async fn attachment_replacement_rolls_back_and_never_consumes_recovery() -> Result<()> {
    use crate::db::own::TorrentState;
    let db = OwnDb::connect_in_memory().await?;
    let store = FileStore::new(db.clone());
    let meta = Metainfo::parse(&torrent(0, false)?)?;
    let topic = meta.info_hash;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    let tmp = tempfile::tempdir()?;
    let mut files = vec![];
    for name in ["x", "y"] {
        let path = tmp.path().canonicalize()?.join(name);
        std::fs::write(&path, name)?;
        let RegisterResult::Registered(id) = store.register_file(&path).await? else {
            panic!()
        };
        files.push((id, path.display().to_string()));
    }
    db.replace_torrent_file_binding(&topic, 0, files[0].0, &files[0].1, "asset")
        .await?;
    db.mark_pieces_have(&topic, &[0]).await?;
    db.update_torrent_state(&topic, TorrentState::Seeding)
        .await?;
    let attempt = db.begin_attachment(topic, TorrentState::Seeding).await?;
    let (binding, _) = store
        .refresh_match(&attempt, 0, &files[1].1, Some(files[1].0))
        .await?;
    sqlx::query("CREATE TRIGGER reject_attach BEFORE INSERT ON torrent_memberships BEGIN SELECT RAISE(ABORT,'rollback'); END").execute(&db.pool).await?;
    assert!(
        attempt
            .attach(&db, std::slice::from_ref(&binding))
            .await
            .is_err()
    );
    let current = || {
        sqlx::query_as::<_,(i64,String)>("SELECT tm.file_id,tf.disk_path FROM torrent_memberships tm JOIN torrent_files tf USING(info_hash,file_index)").fetch_one(&db.pool)
    };
    assert_eq!(current().await?, files[0]);
    assert_eq!(db.count_have_pieces(&topic).await?.0, 1);
    sqlx::query("DROP TRIGGER reject_attach")
        .execute(&db.pool)
        .await?;
    attempt.attach(&db, &[binding]).await?;
    assert_eq!(current().await?, files[1]);
    assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
    db.update_torrent_state(&topic, TorrentState::Registered)
        .await?;
    let interrupted = db.begin_attachment(topic, TorrentState::Registered).await?;
    assert!(db.interrupted_matches().await?.is_none());
    db.discard_interrupted_attachments().await?;
    assert!(interrupted.attach(&db, &[]).await.is_err());
    let stale = db.begin_attachment(topic, TorrentState::Registered).await?;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    stale.cancel_attachment(&db).await?;
    assert!(
        db.begin_attachment(topic, TorrentState::Registered)
            .await
            .is_err()
    );
    db.discard_interrupted_attachments().await?;
    assert!(db.interrupted_matches().await?.is_some());
    Ok(())
}

#[tokio::test]
async fn scan_binding_rejects_stale_candidates_and_slots_without_importing() -> Result<()> {
    for mutation in [
        "UPDATE torrents SET state='stopped'",
        "UPDATE torrent_files SET disk_path='other'",
        "INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent) SELECT 1,info_hash,0,'asset' FROM torrents",
        "UPDATE managed_files SET paused=1",
        "UPDATE file_locations SET mtime_ns=mtime_ns+1",
        "UPDATE file_locations SET id=id+1",
        "DELETE FROM file_locations",
        "CREATE TRIGGER deny_membership BEFORE INSERT ON torrent_memberships BEGIN SELECT RAISE(ABORT,'membership rejected'); END",
        "overwrite",
        "unchanged",
    ] {
        let db = OwnDb::connect_in_memory().await?;
        let meta = Metainfo::parse(&torrent(0, false)?)?;
        db.register_manifest(&meta, &[3; 20], None, None).await?;
        let tmp = tempfile::NamedTempFile::new()?;
        let path = tmp.path().canonicalize()?;
        std::fs::write(&path, b"x")?;
        let RegisterResult::Registered(id) =
            FileStore::new(db.clone()).register_file(&path).await?
        else {
            panic!()
        };
        let candidate = db
            .find_managed_files_for_scanned(&[(id, path.display().to_string())])
            .await?
            .pop()
            .unwrap();
        let slot = db.list_matchable_torrent_files().await?.remove(0);
        match mutation {
            "overwrite" => std::fs::write(&path, b"changed")?,
            "unchanged" => {}
            sql => {
                sqlx::raw_sql(sql).execute(&db.pool).await?;
            }
        }
        let state = || async {
            sqlx::query_as::<_,(Option<String>,i64,i64)>("SELECT disk_path,(SELECT count(*) FROM torrent_memberships),(SELECT count(*) FROM file_locations) FROM torrent_files WHERE file_index=0").fetch_one(&db.pool).await
        };
        let before = state().await?;
        let result = candidate.bind(&db, &slot, None).await;
        if mutation == "unchanged" {
            result?;
            assert_eq!(state().await?, (Some(path.display().to_string()), 1, 1));
        } else {
            assert!(result.is_err(), "{mutation}");
            assert_eq!(state().await?, before, "{mutation}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn complete_scan_credit_is_atomic_and_requires_every_original_piece() -> Result<()> {
    use crate::db::own::matching::WholeFile;
    use crate::storage::resolve::{CandidateProof, MatchOutcome};
    use sha1::{Digest, Sha1};
    const PIECE: usize = 16384;
    let bytes: Vec<_> = (0..2 * PIECE + 17).map(|i| (i / PIECE + 1) as u8).collect();
    let pieces: Vec<[u8; 20]> = bytes
        .chunks(PIECE)
        .map(|chunk| Sha1::digest(chunk).into())
        .collect();
    let mut raw = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{PIECE}e6:pieces60:",
        bytes.len()
    )
    .into_bytes();
    raw.extend_from_slice(pieces.as_flattened());
    raw.extend(b"ee");
    let topic = Metainfo::parse(&raw)?.info_hash;
    let proof = CandidateProof::v1(PIECE as i64, bytes.len() as i64, pieces);
    for mutation in [
        "UPDATE torrent_pieces SET sha1_hash=zeroblob(20) WHERE piece_index=0",
        "UPDATE torrent_pieces SET sha1_hash=zeroblob(20) WHERE piece_index=1",
        "UPDATE torrent_pieces SET sha1_hash=zeroblob(20) WHERE piece_index=2",
        "UPDATE torrent_pieces SET piece_index=3 WHERE piece_index=1",
        "DELETE FROM torrent_pieces WHERE piece_index=2",
        "UPDATE torrents SET piece_length=32768",
        "UPDATE torrents SET meta_version=2",
        "UPDATE torrents SET state='stopped'",
        "CREATE TRIGGER deny_binding BEFORE INSERT ON torrent_memberships BEGIN SELECT RAISE(ABORT,'rejected'); END",
        "restored mtime",
        "intact",
    ] {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().canonicalize()?.join("renamed");
        std::fs::write(&path, &bytes)?;
        let wal = tmp.path().join("library.db");
        let db = OwnDb::connect(&wal).await?;
        super::seed(&db, &raw).await?;
        let RegisterResult::Registered(id) =
            FileStore::new(db.clone()).register_file(&path).await?
        else {
            panic!()
        };
        let candidate = db
            .find_managed_files_for_scanned(&[(id, path.display().to_string())])
            .await?
            .pop()
            .unwrap();
        let slot = db.list_matchable_torrent_files().await?.remove(0);
        let before = candidate.check()?;
        let outcome = proof.try_verify_path_sync(0, 0, slot.size, &path)?;
        let hashes = proof.whole_v1(0, slot.size, outcome).unwrap();
        assert_eq!(hashes.len(), 3);
        assert!(
            proof
                .whole_v1(
                    0,
                    slot.size,
                    MatchOutcome::Complete {
                        verified: 1,
                        total: 1
                    }
                )
                .is_none()
        );
        match mutation {
            "intact" => {}
            "restored mtime" => {
                let old = std::fs::metadata(&path)?.modified()?;
                std::fs::write(&path, vec![4; bytes.len()])?;
                std::fs::File::options()
                    .write(true)
                    .open(&path)?
                    .set_modified(old)?;
                assert!(candidate.check()? != before);
            }
            sql => {
                sqlx::raw_sql(sql).execute(&db.pool).await?;
            }
        }
        let result = WholeFile::publish(
            &db,
            None,
            &[WholeFile {
                candidate: &candidate,
                slot: &slot,
                before,
                pieces: hashes,
            }],
            None,
        )
        .await;
        if mutation == "intact" {
            assert!(result?);
            db.pool.close().await;
            let reopened = OwnDb::connect(&wal).await?;
            assert_eq!(reopened.get_seeding_torrents().await?.len(), 1);
            assert_eq!(reopened.count_have_pieces(&topic).await?, (3, 3));
            assert_eq!(
                reopened
                    .find_torrents_by_disk_path(path.to_str().unwrap())
                    .await?
                    .len(),
                1
            );
        } else {
            assert!(result.is_err(), "{mutation}");
            assert_eq!(db.count_have_pieces(&topic).await?.0, 0, "{mutation}");
            assert!(db.get_seeding_torrents().await?.is_empty());
            assert!(
                db.find_torrents_by_disk_path(path.to_str().unwrap())
                    .await?
                    .is_empty()
            );
            let memberships: i64 = sqlx::query_scalar("SELECT count(*) FROM torrent_memberships")
                .fetch_one(&db.pool)
                .await?;
            assert_eq!(memberships, 0, "{mutation}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn stale_manifest_results_cannot_publish_or_overwrite_current_state() -> Result<()> {
    for mutation in [
        "UPDATE torrents SET state='stopped'",
        "UPDATE torrents SET state='verifying'; UPDATE torrents SET state='registered'",
        "UPDATE torrent_files SET disk_path='other'",
        "UPDATE torrent_files SET disk_path='other'; UPDATE torrent_files SET disk_path=NULL",
        "INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent) SELECT 1,info_hash,0,'asset' FROM torrents",
        "UPDATE managed_files SET paused=1",
        "UPDATE file_locations SET mtime_ns=mtime_ns+1",
        "DELETE FROM file_locations",
        "CREATE TRIGGER deny_membership BEFORE INSERT ON torrent_memberships BEGIN SELECT RAISE(ABORT,'membership rejected'); END",
        "supersede",
        "recreate",
        "overwrite",
        "unchanged",
    ] {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let meta = Metainfo::parse(&torrent(0, false)?)?;
        db.register_manifest(&meta, &[3; 20], None, None).await?;
        let tmp = tempfile::NamedTempFile::new()?;
        let path = tmp.path().canonicalize()?;
        std::fs::write(&path, b"x")?;
        let RegisterResult::Registered(id) = store.register_file(&path).await? else {
            panic!()
        };
        let attempt = db.begin_matching(meta.info_hash).await?;
        let (binding, _) = store
            .refresh_match(&attempt, 0, path.to_str().unwrap(), Some(id))
            .await?;
        match mutation {
            "supersede" => {
                db.begin_matching(meta.info_hash).await?;
            }
            "recreate" => {
                sqlx::query("DELETE FROM torrents")
                    .execute(&db.pool)
                    .await?;
                db.register_manifest(&meta, &[3; 20], None, None).await?;
            }
            "overwrite" => {
                std::fs::write(&path, b"different")?;
            }
            "unchanged" => {}
            sql => {
                sqlx::raw_sql(sql).execute(&db.pool).await?;
            }
        }
        let snapshot = || async {
            sqlx::query_as::<_, (String, Option<String>, i64)>(
                "SELECT state,disk_path,(SELECT count(*) FROM torrent_memberships)
            FROM torrents JOIN torrent_files USING(info_hash)",
            )
            .fetch_one(&db.pool)
            .await
        };
        let before = snapshot().await?;
        let result = attempt.publish(&db, &[binding]).await;
        if mutation == "unchanged" {
            result?;
            assert_eq!(
                snapshot().await?,
                ("verifying".into(), Some(path.to_str().unwrap().into()), 1)
            );
        } else {
            assert!(result.is_err(), "accepted {mutation}");
            assert_eq!(snapshot().await?, before, "{mutation}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn managed_refresh_cannot_recreate_or_claim_a_detached_alias() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let store = FileStore::new(db.clone());
    let meta = Metainfo::parse(&torrent(0, false)?)?;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?.join("asset");
    let alias = dir.path().join("copy");
    std::fs::write(&path, b"x")?;
    std::fs::hard_link(&path, &alias)?;
    let RegisterResult::Registered(id) = store.register_file(&path).await? else {
        panic!()
    };
    store.register_file(&alias).await?;
    let attempt = db.begin_matching(meta.info_hash).await?;
    let name = path.to_str().unwrap();
    assert!(db.delete_file_location_by_path(id, name).await?);
    assert!(
        store
            .refresh_match(&attempt, 0, name, Some(id))
            .await
            .is_err()
    );
    assert_eq!(db.file_location_paths_for_id(id).await?.len(), 1);
    store.register_file(&path).await?;
    assert!(
        store
            .refresh_match(&attempt, 0, name, Some(id))
            .await
            .is_err()
    );
    let current = db.begin_matching(meta.info_hash).await?;
    let (binding, _) = store.refresh_match(&current, 0, name, Some(id)).await?;
    current.publish(&db, &[binding]).await?;
    Ok(())
}
