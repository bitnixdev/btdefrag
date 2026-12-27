use super::*;
use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
use crate::tracker::TrackerClient;
use crate::web::ScanTracker;

/// No HTTP listener and no submitted commands: all work must come from SQLite.
async fn boot(db: &OwnDb) -> Result<btdefrag_web_types::ScanStatusSummary> {
    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::default(),
        [1; 20],
        None,
        std::sync::Arc::new(TrackerClient::new()),
    );
    let (tx, rx) = mpsc::channel(4);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let tracker = ScanTracker::default();
    let actor = SeedingLoop::new(catalog, rx, events)
        .with_scan_recovery(db, tracker.clone())
        .await?;
    assert!(tracker.snapshot().unwrap().active);
    assert!(tracker.try_start("duplicate".into()).is_err());
    drop(tx);
    timeout(Duration::from_secs(10), actor.run()).await?;
    let result = tracker.snapshot().unwrap();
    assert!(!result.active);
    Ok(result)
}

#[tokio::test]
async fn crash_after_registration_keeps_reconciliation_pending_without_receipts() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let root = tmp.path().join("library");
    fs::create_dir(&root)?;
    fs::write(root.join("file"), [19; 32768])?;
    let db = OwnDb::connect(&database).await?;
    let scan = DirectoryScan::new(FileStore::new(db.clone()));
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    let result = scan
        .run(
            &[root.display().to_string()],
            false,
            &progress,
            Some(tx),
            false,
        )
        .await?;
    assert_eq!(result.files_registered, 1);
    drop(result); // no reconciliation acknowledgement
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scan_ready")
            .fetch_one(&db.pool)
            .await?,
        0
    );
    db.pool.close().await;
    let db = OwnDb::connect(&database).await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.files_found, 1);
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 1);
    assert!(db.interrupted_scans().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn failed_addition_rolls_back_receipt_and_restarts_without_rehash() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let root = tmp.path().join("library");
    fs::create_dir(&root)?;
    fs::write(root.join("file"), [7; 8192])?;
    let db = OwnDb::connect(&database).await?;
    sqlx::query(
        "CREATE TRIGGER fail_location BEFORE INSERT ON file_locations
                 BEGIN SELECT RAISE(ABORT,'location fault'); END",
    )
    .execute(&db.pool)
    .await?;
    let scan = DirectoryScan::new(FileStore::new(db.clone()));
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    let Err(error) = scan
        .run(
            &[root.display().to_string()],
            false,
            &progress,
            Some(tx),
            false,
        )
        .await
    else {
        panic!("injected fault was ignored");
    };
    assert!(format!("{error:#}").contains("location fault"), "{error:#}");
    db.pool.close().await;
    let db = OwnDb::connect(&database).await?;
    assert_eq!(db.count_managed_files().await?, 0);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scan_ready JOIN scan_inputs USING(path) WHERE sha256 IS NOT NULL",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(count, 1);
    sqlx::query("DROP TRIGGER fail_location")
        .execute(&db.pool)
        .await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.files_registered, 1);
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}

#[tokio::test]
async fn restart_resumes_unwalked_and_prepared_runs_without_a_command() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("index.db");
    let first = tmp.path().join("incomplete");
    let second = tmp.path().join("ready");
    fs::create_dir(&first)?;
    fs::create_dir(&second)?;
    fs::write(first.join(".hidden"), b"dotfile input")?;
    fs::write(second.join("prepared"), [4; 65536])?;
    let db = OwnDb::connect(&database).await?;
    db.discovery(&[first.display().to_string()], true).await?;
    let queued = interrupt(&db, &second, false).await?;
    assert_eq!(queued.hashed_bytes(), 65536);
    db.pool.close().await;
    // A fresh traversal would also find this file.
    fs::write(second.join("not-in-checkpoint"), b"new")?;
    let db = OwnDb::connect(&database).await?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.path, second.display().to_string());
    assert_eq!(status.files_found, 1);
    assert_eq!(status.files_registered, 1);
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 2);
    assert!(db.interrupted_scans().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn missing_or_replaced_mount_retains_work_until_original_returns() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("mount");
    let offline = tmp.path().join("offline");
    fs::create_dir(&root)?;
    fs::write(root.join("movie"), [9; 1024])?;
    let db = OwnDb::connect_in_memory().await?;
    interrupt(&db, &root, false).await?;
    fs::rename(&root, &offline)?;
    for replaced in [false, true] {
        if replaced {
            fs::create_dir(&root)?;
            fs::write(root.join("movie"), b"other device")?;
        }
        let status = boot(&db).await?;
        assert_eq!(status.phase, "error");
        assert!(status.error.unwrap().contains("retained"));
        assert_eq!(db.count_managed_files().await?, 0);
        assert_eq!(db.interrupted_scans().await?.len(), 1);
    }
    fs::rename(&root, tmp.path().join("replacement"))?;
    fs::rename(&offline, &root)?;
    let status = boot(&db).await?;
    assert_eq!(status.phase, "done");
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert_eq!(db.count_managed_files().await?, 1);
    Ok(())
}
