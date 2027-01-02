use super::*;
use sqlx::SqlitePool;

#[tokio::test]
async fn upgrade_and_reopen_preserve_the_legacy_totals_without_inventing_dates() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("torrents.db");
    let old = SqlitePool::connect(&format!("sqlite:{}?mode=rwc", path.display())).await?;
    let mut migrations = sqlx::migrate!("./migrations");
    migrations
        .migrations
        .to_mut()
        .retain(|m| m.version < 20270102000001);
    migrations.run(&old).await?;
    let hash = [9_u8; 20];
    sqlx::query("INSERT INTO torrents(info_hash,name,piece_length,total_size,uploaded,downloaded,info_hash_v2)
                 VALUES(?,'archive',16384,4096,8589934592,1024,?)")
        .bind(&hash[..]).bind(&[6_u8; 32][..]).execute(&old).await?;
    old.close().await;

    let db = OwnDb::connect(&path).await?;
    let before = db.get_torrent_info(&hash).await?.unwrap();
    assert_eq!((before.uploaded, before.downloaded), (8589934592, 1024));
    assert_eq!(
        (
            before.last_seeder_seen_at,
            before.last_upload_at,
            before.last_download_at
        ),
        (None, None, None)
    );
    let mut totals = TorrentActivity::default();
    let at = "2027-01-02T00:41:38.750Z".parse()?;
    totals.downloaded.record(4294967297, at);
    totals.uploaded.record(0, at);
    totals
        .save(&db, &hash, &mut TorrentActivity::default())
        .await?;
    db.pool.close().await;

    let db = OwnDb::connect(&path).await?;
    let after = db.get_torrent_info_by_wire_hash(&[6; 20]).await?.unwrap();
    assert_eq!(after.info_hash, hash);
    assert_eq!((after.uploaded, after.downloaded), (8589934592, 4294968321));
    assert_eq!(
        after.last_download_at.as_deref(),
        Some("2027-01-02T00:41:38.750Z")
    );
    assert_eq!(
        (after.last_seeder_seen_at, after.last_upload_at),
        (None, None)
    );
    Ok(())
}

#[tokio::test]
async fn failed_and_reordered_batches_preserve_each_payload_and_latest_observation() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let hash = [17_u8; 20];
    sqlx::query("INSERT INTO torrents(info_hash,name,piece_length,total_size) VALUES(?,'live',65536,987654)")
        .bind(&hash[..]).execute(&db.pool).await?;
    let earlier = "2027-01-01T23:59:59.995Z".parse()?;
    let later = "2027-01-02T00:00:00.001Z".parse()?;
    let mut seed = TorrentActivity::default();
    seed.uploaded.record(16384, earlier);
    seed.last_seeder_seen_at = Some(later);
    let mut leech = TorrentActivity::default();
    leech.uploaded.record(4096, later);
    leech.downloaded.record(12288, earlier);
    leech.last_seeder_seen_at = Some(earlier);
    let mut a = TorrentActivity::default();
    let mut b = TorrentActivity::default();
    sqlx::query(
        "CREATE TRIGGER reject_activity BEFORE UPDATE OF uploaded ON torrents
                 BEGIN SELECT RAISE(ABORT, 'write unavailable'); END",
    )
    .execute(&db.pool)
    .await?;
    assert!(leech.save(&db, &hash, &mut b).await.is_err());
    sqlx::query("DROP TRIGGER reject_activity")
        .execute(&db.pool)
        .await?;
    leech.downloaded.record(4096, later);
    leech.save(&db, &hash, &mut b).await?;
    seed.save(&db, &hash, &mut a).await?;
    // The earlier session's clock lags, but the bytes are new.
    seed.uploaded.record(512, earlier);
    seed.save(&db, &hash, &mut a).await?;
    leech.uploaded.record(2048, earlier);
    leech.save(&db, &hash, &mut b).await?;
    leech.save(&db, &hash, &mut b).await?;
    let row = db.get_all_torrents().await?.remove(0);
    assert_eq!((row.uploaded, row.downloaded), (23040, 16384));
    for at in [
        row.last_upload_at,
        row.last_download_at,
        row.last_seeder_seen_at,
    ] {
        assert_eq!(at.as_deref(), Some("2027-01-02T00:00:00.001Z"));
    }
    Ok(())
}
