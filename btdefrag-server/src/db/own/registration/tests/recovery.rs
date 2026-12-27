use super::*;
use crate::storage::file_store::{FileStore, RegisterResult};
use crate::swarm::{command_loop::SeedingLoop, inbound::SwarmRoutes};
use tokio::sync::{broadcast, mpsc};

async fn boot(db: &OwnDb) -> Result<()> {
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [3; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let (tx, rx) = mpsc::channel(1);
    let (events, _) = broadcast::channel(4);
    drop(tx);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        SeedingLoop::new(catalog, rx, events).run(),
    )
    .await?;
    Ok(())
}

fn partial(name: &str) -> Result<Metainfo> {
    let digest = Sha1::digest([7; 16384]);
    let info = Dict(HashMap::from([
        (b"name".to_vec(), Bytes(name.as_bytes().to_vec())),
        (b"length".to_vec(), Int(32768)),
        (b"piece length".to_vec(), Int(16384)),
        (b"pieces".to_vec(), Bytes(digest.repeat(2))),
    ]));
    Metainfo::parse(&serde_bencode::to_bytes(&Dict(
        [(b"info".to_vec(), info)].into(),
    ))?)
}

#[tokio::test]
async fn interrupted_matches_resume_from_wal_without_commands_or_original_torrent_files()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("catalog.sqlite");
    let data = dir.path().join("renamed");
    std::fs::write(&data, [7; 16384])?;
    let db = OwnDb::connect(&path).await?;
    FileStore::new(db.clone()).register_file(&data).await?;
    let damaged = Metainfo::parse(&torrent(3, false)?)?;
    db.register_manifest(&damaged, &[3; 20], None, None).await?;
    sqlx::query("UPDATE torrents SET info_hash_v2=zeroblob(32)")
        .execute(&db.pool)
        .await?;
    let first = partial("before-dispatch")?;
    let second = partial("during-search")?;
    for meta in [&first, &second] {
        db.register_manifest(meta, &[3; 20], None, Some(meta.info_hash))
            .await?;
    }
    let old = db.begin_matching(second.info_hash).await?;
    db.pool.close().await;
    let db = OwnDb::connect(&path).await?;
    boot(&db).await?;
    for meta in [&first, &second] {
        assert_eq!(db.count_have_pieces(&meta.info_hash).await?, (1, 2));
        assert!(
            db.location_stat_matches(&meta.info_hash, 0, data.canonicalize()?.to_str().unwrap())
                .await?
        );
        assert_eq!(
            db.get_torrent_preferred_topic(&meta.info_hash).await?,
            Some(meta.info_hash)
        );
    }
    assert!(old.publish(&db, &[]).await.is_err());
    // An invalid restore is retained, not retried forever or allowed to
    // prevent later jobs from publishing.
    let pending: Vec<Vec<u8>> = sqlx::query_scalar("SELECT info_hash FROM manifest_matches")
        .fetch_all(&db.pool)
        .await?;
    assert_eq!(pending, vec![damaged.info_hash.to_vec()]);
    assert_eq!(db.count_have_pieces(&damaged.info_hash).await?.0, 0);
    Ok(())
}

#[tokio::test]
async fn interrupted_matches_preserve_location_fence_and_exclude_live_admissions() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?.join("copy");
    std::fs::write(&path, [7; 16384])?;
    let alias = dir.path().join("alias");
    std::fs::hard_link(&path, &alias)?;
    let store = FileStore::new(db.clone());
    let RegisterResult::Registered(id) = store.register_file(&path).await? else {
        panic!()
    };
    store.register_file(&alias).await?;
    let meta = partial("old")?;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    let prior = db.begin_matching(meta.info_hash).await?;
    let through = db.interrupted_matches().await?.unwrap();
    db.register_manifest(&partial("live")?, &[3; 20], None, None)
        .await?;
    let name = path.to_str().unwrap();
    db.delete_file_location_by_path(id, name).await?;
    store.register_file(&path).await?;
    let (topic, current) = db.reclaim_match(through).await?.unwrap();
    assert_eq!(topic, meta.info_hash);
    assert!(db.reclaim_match(through).await?.is_none());
    assert!(prior.publish(&db, &[]).await.is_err());
    assert!(
        store
            .refresh_match(&current, 0, name, Some(id))
            .await
            .is_err()
    );
    let expected = alias.canonicalize()?.to_string_lossy().into_owned();
    let scope = current.candidates();
    assert_eq!(
        db.candidates_by_size(16384, scope).await?,
        vec![(id, expected.clone())]
    );
    let range = db.candidate_range(1, 32768, scope).await?.unwrap();
    let page = range.page(&db).await?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].path, expected);
    let (binding, _) = store
        .refresh_match(
            &current,
            0,
            alias.canonicalize()?.to_str().unwrap(),
            Some(id),
        )
        .await?;
    current.publish(&db, &[binding]).await?;
    Ok(())
}

#[tokio::test]
async fn candidate_read_retries_survive_restart_without_blocking_healthy_copies() -> Result<()> {
    for length in [16384, 32768] {
        let dir = tempfile::tempdir()?;
        let database = dir.path().join("own.sqlite");
        let path = dir.path().join("candidate");
        let offline = dir.path().join("offline");
        let db = OwnDb::connect(&database).await?;
        std::fs::write(&path, vec![7; length])?;
        FileStore::new(db.clone()).register_file(&path).await?;
        std::fs::rename(&path, &offline)?;
        let meta = partial("recover")?;
        db.register_manifest(&meta, &[3; 20], None, None).await?;
        boot(&db).await?;
        assert_eq!(db.count_have_pieces(&meta.info_hash).await?.0, 0);
        assert!(db.interrupted_matches().await?.is_some());
        db.pool.close().await;
        std::fs::rename(&offline, &path)?;
        let db = OwnDb::connect(&database).await?;
        boot(&db).await?;
        assert_eq!(
            db.count_have_pieces(&meta.info_hash).await?.0,
            length as u32 / 16384
        );
        assert!(db.interrupted_matches().await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn candidate_read_retries_are_bounded_and_decoys_finish_immediately() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("candidate");
    let db = OwnDb::connect_in_memory().await?;
    let store = FileStore::new(db.clone());
    let meta = partial("budget")?;
    std::fs::write(&path, [8; 16384])?;
    store.register_file(&path).await?;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    boot(&db).await?;
    assert!(db.interrupted_matches().await?.is_none());
    std::fs::remove_file(&path)?;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    for retries in 1..=3 {
        boot(&db).await?;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT read_retries FROM manifest_matches")
                .fetch_one(&db.pool)
                .await?,
            retries
        );
    }
    boot(&db).await?;
    assert!(db.interrupted_matches().await?.is_none());
    let good = dir.path().join("good");
    std::fs::write(&good, [7; 16384])?;
    store.register_file(&good).await?;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    boot(&db).await?;
    assert_eq!(db.count_have_pieces(&meta.info_hash).await?, (1, 2));
    assert!(db.interrupted_matches().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn interrupted_matches_are_atomic_and_skip_active_downloads() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let meta = Metainfo::parse(&torrent(0, false)?)?;
    sqlx::query("CREATE TRIGGER deny_queue BEFORE INSERT ON manifest_matches BEGIN SELECT RAISE(ABORT,'queue rejected'); END").execute(&db.pool).await?;
    assert!(
        db.register_manifest(&meta, &[3; 20], None, None)
            .await
            .is_err()
    );
    assert!(db.get_torrent_info(&meta.info_hash).await?.is_none());
    sqlx::query("DROP TRIGGER deny_queue")
        .execute(&db.pool)
        .await?;
    db.register_manifest(&meta, &[3; 20], None, None).await?;
    download(&db, meta, false).await?;
    let through = db.interrupted_matches().await?.unwrap();
    assert!(db.reclaim_match(through).await?.is_none());
    assert_eq!(db.interrupted_matches().await?, Some(through));
    Ok(())
}
