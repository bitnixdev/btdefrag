use super::*;
use crate::storage::file_store::FileDigest;

#[tokio::test]
async fn read_retry_intent_survives_interrupted_reset_and_only_applies_once() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let database = tmp.path().join("queue.db");
    let root = tmp.path().join("files");
    fs::create_dir(&root)?;
    for i in 0..(PAGE * 2 + 3) {
        fs::write(root.join(i.to_string()), b"repair")?;
    }
    let db = OwnDb::connect(&database).await?;
    let run = db.discovery(&[root.display().to_string()], false).await?;
    let rows = run.start().1.try_collect::<Vec<_>>().await?;
    assert_eq!(rows.len(), PAGE * 2 + 3);
    // Two nonterminal failures: one sleeping, one interrupted after claim.
    sqlx::query("UPDATE scan_observations SET failures=4,terminal_error='offline' WHERE id>2")
        .execute(&db.pool)
        .await?;
    sqlx::query("UPDATE scan_observations SET failures=1,retry_at_ms=CASE WHEN id=1 THEN 123 END WHERE id<=2")
        .execute(&db.pool).await?;
    assert!(run.pause(run.id, run.lease()).await?);
    let saved = db.unfinished_scans(None, None).await?.runs.remove(0);
    assert!(saved.paused && saved.exhausted_reads);
    let resumed = db
        .saved_scan(saved.id, saved.lease)
        .await?
        .unwrap()
        .reopen()
        .await?;
    resumed.prepare_retries().await?;
    let saved = db.unfinished_scans(None, None).await?.runs.remove(0);
    assert!(saved.exhausted_reads);
    let retry = db
        .saved_scan(saved.id, saved.lease)
        .await?
        .unwrap()
        .with_read_retry()
        .reopen()
        .await?;
    assert!(resumed.reset_retry_page().await.is_err());
    assert!(retry.reset_retry_page().await?);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM scan_observations WHERE terminal_error IS NOT NULL"
        )
        .fetch_one(&db.pool)
        .await?,
        PAGE as i64 + 1
    );
    db.pool.close().await;
    let db = OwnDb::connect(&database).await?;
    let recovered = db.interrupted_scans().await?.remove(0).reopen().await?;
    let replay = recovered.start().1.try_collect::<Vec<_>>().await?;
    assert_eq!(replay.len(), rows.len());
    assert!(!db.unfinished_scans(None, None).await?.runs[0].exhausted_reads);
    let budgets = sqlx::query_as::<_, (i64, Option<i64>)>(
        "SELECT failures,retry_at_ms FROM scan_observations ORDER BY id",
    )
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(&budgets[..2], &[(1, Some(123)), (1, None)]);
    assert!(budgets[2..].iter().all(|&pair| pair == (0, None)));
    sqlx::query("UPDATE scan_observations SET failures=4,terminal_error='new failure' WHERE id=3")
        .execute(&db.pool)
        .await?;
    recovered.prepare_retries().await?;
    assert!(db.unfinished_scans(None, None).await?.runs[0].exhausted_reads);
    Ok(())
}

#[tokio::test]
async fn missing_first_path_releases_only_slot_and_returns_with_new_bytes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    fs::write(tmp.path().join("a"), b"old")?;
    fs::write(tmp.path().join("b"), b"old")?;
    let roots = [tmp.path().display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    let run = db.discovery(&roots, false).await?;
    let paths: Vec<_> = run.start().1.map_ok(|(p, _, _)| p).try_collect().await?;
    fs::remove_file(&paths[0])?;
    let store = FileStore::new(db.clone());
    let scan = DirectoryScan::new(store.clone()).with_workers(Some(1));
    let (progress, mut events) = mpsc::channel(16);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let catalog = async {
        timeout(Duration::from_secs(3), async {
            while db.count_managed_files().await? == 0 {
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let pending: (String, i64) = sqlx::query_as(
            "SELECT path,failures FROM scan_observations WHERE failures>0 AND terminal_error IS NULL",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(pending, (paths[0].display().to_string(), 1));
        fs::write(&paths[0], b"replaced while scanning")?;
        while let Some(batch) = rx.recv().await {
            let _ = batch.reply.send(store.commit_batch(batch.files).await);
        }
        Ok::<_, anyhow::Error>(())
    };
    let (result, ()) =
        tokio::try_join!(scan.run(&roots, false, &progress, Some(tx), true), catalog)?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.files_registered, 2);
    drop(progress);
    let mut final_sample = None;
    while let Some(event) = events.recv().await {
        if let crate::storage::scan::ScanProgress::Registering { activity, .. } = event {
            final_sample = Some(activity);
        }
    }
    let sample = final_sample.unwrap();
    assert_eq!(
        (
            sample.retries,
            sample.waiting,
            sample.prepared,
            sample.active
        ),
        (1, 0, 2, 0)
    );
    assert!(sample.registration_complete);
    assert_eq!(sample.failures.total(), 0);
    assert!(sample.examples.is_empty());
    assert_eq!(result.files_found, 2);
    let mut actual: Vec<Vec<u8>> = sqlx::query_scalar("SELECT content_sha256 FROM managed_files")
        .fetch_all(&db.pool)
        .await?;
    for path in paths {
        let digest = FileDigest::new(&path).hashes_checked()?.0;
        let pos = actual
            .iter()
            .position(|sha| sha == &digest)
            .context("missing replacement")?;
        actual.remove(pos);
    }
    Ok(())
}

#[tokio::test]
async fn replay_separates_exhausted_reads_from_walk_errors_before_retirement() -> Result<()> {
    use crate::storage::scan::ScanProgress;
    let dir = tempfile::tempdir()?;
    for i in 0..8 {
        fs::write(dir.path().join(i.to_string()), b"file")?;
    }
    let roots = [
        dir.path().display().to_string(),
        dir.path().join("absent").display().to_string(),
    ];
    let db = OwnDb::connect_in_memory().await?;
    let run = db.discovery(&roots, false).await?;
    let (totals, paths) = run.start();
    assert_eq!(paths.try_collect::<Vec<_>>().await?.len(), 8);
    assert_eq!(totals.borrow().walk_errors, 1);
    // A persisted message is diagnostic text, not a machine-readable tag.
    sqlx::query("UPDATE scan_observations SET failures=4,terminal_error='unavailable'")
        .execute(&db.pool)
        .await?;
    let (tx, _rx) = mpsc::channel(1);
    let (progress, mut events) = mpsc::channel(16);
    let result = DirectoryScan::new(FileStore::new(db.clone()))
        .run(&roots, false, &progress, Some(tx), false)
        .await?;
    drop(progress);
    let mut drained = false;
    while let Some(event) = events.recv().await {
        if let ScanProgress::Registering { activity: a, .. } = event
            && a.registration_complete
        {
            assert_eq!(
                (
                    a.failures.discovery,
                    a.failures.exhausted_reads,
                    a.failures.total()
                ),
                (1, 8, 9)
            );
            assert_eq!((a.retries, a.waiting), (0, 0));
            assert_eq!(a.examples.len(), 5);
            assert!(a.examples.iter().all(|e| e.contains("unavailable")));
            assert!(
                db.walk_error_example(a.run_id.unwrap(), a.lease.unwrap())
                    .await?
                    .unwrap()
                    .contains("absent")
            );
            assert_eq!(db.walk_error_example(run.id, run.lease).await?, None);
            drained = true;
        }
    }
    assert!(drained);
    assert_eq!(result.reconciled().await?.errors.len(), 9);
    Ok(())
}

#[tokio::test]
async fn retries_reopen_with_deadline_and_exhaust_once_even_after_interrupted_claim() -> Result<()>
{
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("input");
    fs::write(&path, b"content")?;
    let roots = [path.display().to_string()];
    let database = tmp.path().join("index.db");
    let error = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::TimedOut));
    for failure in 0..=4 {
        let db = OwnDb::connect(&database).await?;
        let run = db.discovery(&roots, false).await?;
        let mut queue = RetryQueue::new(run.clone());
        let rows: Vec<_> = run.start().1.try_collect().await?;
        assert_eq!(rows.len(), 1);
        let row = rows.into_iter().next().unwrap().2.unwrap();
        let mut state = queue.observe(&row);
        if failure == 4 {
            let Retry::Exhausted(message) = state else {
                panic!("budget reset on reopen")
            };
            assert!(message.contains("retry limit reached"));
            assert!(queue.deadline().is_none());
            break;
        }
        if failure > 0 {
            assert!(matches!(state, Retry::Waiting));
            assert!(queue.deadline().is_some());
            // Simulate the deadline passing on disk, then a crash between
            // acquiring the retry and submitting the read.
            sqlx::query("UPDATE scan_observations SET retry_at_ms=1")
                .execute(&db.pool)
                .await?;
            let mut resumed = RetryQueue::new(run.clone());
            let row = run.page(0, 1).await?.pop().unwrap();
            assert!(matches!(resumed.observe(&row), Retry::Waiting));
            assert!(resumed.deadline().unwrap() <= tokio::time::Instant::now());
            resumed.claim_due().await?;
            let mut restarted = RetryQueue::new(run.clone());
            state = restarted.observe(&run.page(0, 1).await?.pop().unwrap());
            queue = restarted;
        }
        let Retry::Dispatch(attempt) = state else {
            panic!("expected runnable attempt")
        };
        assert_eq!(queue.failed(attempt, &error).await?, failure < 3);
        db.pool.close().await;
    }
    Ok(())
}
