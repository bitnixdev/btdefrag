use super::{Metainfo, OwnDb, Result, torrent};
use crate::storage::file_store::{FileStore, RegisterResult};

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
