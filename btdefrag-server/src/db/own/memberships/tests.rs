use super::*;
use std::time::Duration;

async fn fixture(db: OwnDb) -> Result<OwnDb> {
    sqlx::raw_sql("
        INSERT INTO managed_files(id,content_sha256,size) VALUES (1,randomblob(32),7),(2,randomblob(32),7);
        INSERT INTO file_locations(file_id,path,inode,device) VALUES (1,'copy',1,1),(1,'alias',2,1),(2,'other',3,1);
        INSERT INTO torrents(info_hash,name,piece_length,total_size,private,tracker_urls)
          VALUES (zeroblob(20),'a',16384,2100,0,'[]'),(x'01','b',16384,7,0,'[]');
        WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<299)
        INSERT INTO torrent_files(info_hash,file_index,path,size,disk_path)
          SELECT zeroblob(20),i,printf('file-%03d',i),7,'copy' FROM n;
        INSERT INTO torrent_files(info_hash,file_index,path,size,disk_path) VALUES (x'01',0,'copy',7,'alias');
    ").execute(&db.pool).await?;
    Ok(db)
}
async fn count(db: &OwnDb) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM torrent_memberships")
            .fetch_one(&db.pool)
            .await?,
    )
}

#[tokio::test]
async fn pages_cross_topics_and_rollback_only_the_failed_batch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("catalog.db");
    let db = fixture(OwnDb::connect(&path).await?).await?;
    db.execute_raw("CREATE TRIGGER reject_middle BEFORE INSERT ON torrent_memberships WHEN NEW.file_index=201 BEGIN SELECT RAISE(ABORT,'middle'); END").await?;
    assert!(db.reconcile_memberships_by_disk_path().await.is_err());
    assert_eq!(count(&db).await?, PAGE as i64);
    db.pool.close().await;
    let db = OwnDb::connect(&path).await?;
    db.execute_raw("DROP TRIGGER reject_middle").await?;
    assert_eq!(
        db.reconcile_memberships_by_disk_path().await?,
        301 - PAGE as u64
    );
    assert_eq!(count(&db).await?, 301);
    let bad:i64=sqlx::query_scalar("SELECT count(*) FROM torrent_memberships m JOIN torrent_files tf USING(info_hash,file_index)
      WHERE m.path_in_torrent<>tf.path OR m.file_id<>1").fetch_one(&db.pool).await?;
    assert_eq!(bad, 0);
    // A no-op must neither queue for admission nor take a SQLite write
    // lock. A second connection sees the committed, already repaired rows.
    let _turn = db.scan_writes.lock().await;
    let mut held = db.begin_scan_batch().await?;
    sqlx::query("DELETE FROM torrent_memberships")
        .execute(&mut *held)
        .await?;
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(3),
            db.reconcile_memberships_by_disk_path()
        )
        .await??,
        0
    );
    held.rollback().await?;
    assert_eq!(count(&db).await?, 301);
    Ok(())
}

#[tokio::test]
async fn stale_repairs_cannot_bypass_live_eligibility_or_chase_new_topics() -> Result<()> {
    let db = fixture(OwnDb::connect_in_memory().await?).await?;
    let first = db.membership_repairs().page().await?.unwrap();
    assert_eq!(first.missing.len(), PAGE);
    sqlx::raw_sql("
        UPDATE torrent_files SET disk_path='' WHERE file_index=1;
        UPDATE torrent_files SET disk_path='alias' WHERE file_index=2;
        INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent) VALUES(2,zeroblob(20),3,'prior');
        INSERT INTO torrents(info_hash,name,piece_length,total_size,private,tracker_urls) VALUES(x'02','later',16384,7,0,'[]');
        INSERT INTO torrent_files(info_hash,file_index,path,size,disk_path) VALUES(x'02',0,'later',7,'copy');
    ").execute(&db.pool).await?;
    let (added, next) = first.commit().await?;
    assert_eq!(added, PAGE as u64 - 3);
    let second = next.unwrap().page().await?.unwrap();
    db.execute_raw("UPDATE managed_files SET paused=1 WHERE id=1")
        .await?;
    let (added, next) = second.commit().await?;
    assert_eq!(added, 0);
    db.execute_raw("UPDATE managed_files SET paused=0 WHERE id=1")
        .await?;
    let last = next.unwrap().page().await?.unwrap();
    assert_eq!(last.missing.len(), 301 - 2 * PAGE);
    sqlx::raw_sql("
        INSERT INTO downloads(id,target_path,target_size,state) VALUES(1,'download',7,'pending');
        INSERT INTO download_sources(download_id,info_hash,file_index,file_offset_in_torrent) VALUES(1,zeroblob(20),0,0);
        UPDATE file_locations SET file_id=2 WHERE path='alias';
    ").execute(&db.pool).await?;
    assert_eq!(last.commit().await?.0, 0);
    assert_eq!(db.reconcile_memberships_by_disk_path().await?, 2);
    db.execute_raw("UPDATE downloads SET state='downloading'")
        .await?;
    assert_eq!(db.reconcile_memberships_by_disk_path().await?, 0);
    db.execute_raw("DELETE FROM downloads").await?;
    db.reconcile_memberships_by_disk_path().await?;
    assert_eq!(count(&db).await?, 301);
    let prior: Vec<i64> = sqlx::query_scalar(
        "SELECT file_id FROM torrent_memberships WHERE info_hash=zeroblob(20) AND file_index=3",
    )
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(prior, vec![2]);
    Ok(())
}
