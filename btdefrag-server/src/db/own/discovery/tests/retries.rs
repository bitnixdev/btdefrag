use super::*;
use crate::storage::file_store::FileDigest;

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
