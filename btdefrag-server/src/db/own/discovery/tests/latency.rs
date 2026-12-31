mod aliases;
use super::*;
use crate::storage::file_store::RegistrationSample;
use std::time::Instant;
use tokio::sync::watch;

struct Sweep {
    pages: Vec<RegistrationSample>,
    elapsed: Duration,
    additions: Duration,
    holds: usize,
}

impl Sweep {
    fn report(&self, case: &str) {
        fn distribution(mut times: Vec<Duration>) -> String {
            if times.is_empty() {
                return "-".into();
            }
            times.sort_unstable();
            [50, 95, 100]
                .map(|p| {
                    times[(p * times.len()).div_ceil(100) - 1]
                        .as_micros()
                        .to_string()
                })
                .join("/")
        }
        eprintln!(
            "case={case} additions_ms={} total_ms={} conflicting_transactions={}",
            self.additions.as_millis(),
            self.elapsed.as_millis(),
            self.holds
        );
        for phase in ["staging", "registration", "edits"] {
            let pages: Vec<_> = self.pages.iter().filter(|s| s.stage == phase).collect();
            eprintln!(
                "{phase} pages={} p50/p95/max_us oldest={} pool={} begin={} writer={} commit={} admission={} total_wait={}",
                pages.len(),
                distribution(pages.iter().filter_map(|s| s.oldest).collect()),
                distribution(pages.iter().map(|s| s.pool).collect()),
                distribution(pages.iter().map(|s| s.begin).collect()),
                distribution(pages.iter().map(|s| s.writer).collect()),
                distribution(pages.iter().map(|s| s.commit).collect()),
                distribution(pages.iter().map(|s| s.admission).collect()),
                distribution(
                    pages
                        .iter()
                        .map(|s| s.admission + s.pool + s.begin)
                        .collect()
                )
            );
        }
    }
}

/// Real WAL connection pool, durable scan, and edit transaction. One in eight
/// paths replaces existing content. No torrent fixtures or final reconciliation.
async fn sweep(count: usize, hold: Option<Duration>, contend: bool) -> Result<Sweep> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("library");
    fs::create_dir(&root)?;
    let db = OwnDb::connect(&tmp.path().join("catalog.db")).await?;
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(mode, "wal");
    let store = FileStore::new(db.clone());
    for n in 0..count {
        let path = root.join(format!("{n:05}"));
        if n % 8 == 0 {
            fs::write(&path, b"old")?;
            store.register_file(&path).await?;
        }
        let mut data = [0x5a; 32768];
        data[..8].copy_from_slice(&(n as u64).to_le_bytes());
        fs::write(path, data)?;
    }
    let (events, mut samples) = mpsc::unbounded_channel();
    let (processed, mut progress) = watch::channel(0usize);
    let store = store.with_report(move |sample| {
        if sample.stage == "registration" {
            processed.send_modify(|n| *n += sample.rows);
        }
        events.send((Instant::now(), sample)).unwrap();
    });
    let scan = DirectoryScan::new(store.clone()).with_workers(Some(20));
    let roots = [root.display().to_string()];
    let (notifications, _) = mpsc::channel(1);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let start = Instant::now();
    let catalog = async {
        if let Some(delay) = hold {
            // Keep the receiver entirely unpolled until the independent lane
            // has consumed the entire input, then extend the stall deliberately.
            progress.wait_for(|n| *n == count).await?;
            assert_eq!(
                db.count_managed_files().await?,
                (count - count.div_ceil(8) + 1) as u64
            );
            tokio::time::sleep(delay).await;
        }
        while let Some(batch) = rx.recv().await {
            let paths = store.edit_paths(&batch.files).await?;
            let result = store
                .commit_edits(batch.files, &paths)
                .await
                .map(|(rows, _)| rows);
            let _ = batch.reply.send(result);
        }
        Ok::<_, anyhow::Error>(())
    };
    let mut holds = 0;
    let contender = async {
        if !contend {
            return std::future::pending::<Result<()>>().await;
        }
        loop {
            // Independent SQLite client: must not join the scan FIFO.
            let writer = db.pool.begin_with("BEGIN IMMEDIATE").await?;
            tokio::time::sleep(Duration::from_millis(3)).await;
            writer.commit().await?;
            holds += 1;
            tokio::time::sleep(Duration::from_millis(12)).await;
        }
    };
    let run = async {
        let (result, ()) = tokio::try_join!(
            scan.run(&roots, false, &notifications, Some(tx), false),
            catalog
        )?;
        Ok::<_, anyhow::Error>(result)
    };
    let result = tokio::select! {
        result=run=>result?,
        failure=contender=>{failure?;anyhow::bail!("writer stopped");}
    };
    let elapsed = start.elapsed();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.files_registered, count as u64);
    let mut pages = Vec::new();
    let mut additions = None;
    while let Ok((end, sample)) = samples.try_recv() {
        if sample.stage == "registration" {
            additions = Some(end - start);
        }
        pages.push(sample);
    }
    let additions = additions.context("no registration samples")?;
    for (stage, expected) in [
        ("registration", count),
        ("staging", count),
        ("edits", count.div_ceil(8)),
    ] {
        assert_eq!(
            pages
                .iter()
                .filter(|s| s.stage == stage)
                .map(|s| s.rows)
                .sum::<usize>(),
            expected
        );
    }
    assert!(
        pages
            .iter()
            .all(|s| s.writer >= s.commit && (s.oldest.is_none() == (s.stage == "staging")))
    );
    if let Some(delay) = hold {
        assert!(
            pages
                .iter()
                .filter(|s| s.stage == "edits")
                .all(|s| s.oldest.unwrap() >= delay)
        );
    }
    Ok(Sweep {
        pages,
        elapsed,
        additions,
        holds,
    })
}

#[tokio::test]
async fn queued_writers_yield_to_readers_and_survive_cancellation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = OwnDb::connect(&dir.path().join("writer.db")).await?;
    let id = db.upsert_managed_file(&[8; 32], 1).await?;
    let clone = db.clone();
    let mut active = db.scan_writer().await?;
    let mut tx = active.begin().await?;
    sqlx::query("INSERT INTO scan_runs(request) VALUES ('uncommitted')")
        .execute(&mut *tx)
        .await?;

    let mut first = Box::pin(clone.scan_writer());
    let mut cancelled = Box::pin(db.scan_writer());
    let mut control = Box::pin(db.unregister_file_by_id(id));
    let mut last = Box::pin(db.scan_writer());
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut cancelled).is_pending());
    assert!(futures::poll!(&mut control).is_pending());
    assert!(futures::poll!(&mut last).is_pending());
    drop(cancelled);

    // Readers still see the prior WAL snapshot. Dropping the active
    // transaction must roll it back without leaking the turn.
    let visible: i64 = timeout(
        Duration::from_secs(2),
        sqlx::query_scalar("SELECT count(*) FROM scan_runs").fetch_one(&db.pool),
    )
    .await??;
    assert_eq!(visible, 0);
    drop(tx);
    drop(active);
    assert!(futures::poll!(&mut last).is_pending());
    let mut next = timeout(Duration::from_secs(2), first).await??;
    let mut tx = next.begin().await?;
    let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM scan_runs")
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(visible, 0);
    tx.commit().await?;
    drop(next);
    // Deliberately don't poll the queued control: the following scan page
    // must not leapfrog it even though SQLite and the pool are available.
    assert!(timeout(Duration::from_millis(50), &mut last).await.is_err());
    assert!(timeout(Duration::from_secs(2), control).await??);
    let mut final_writer = timeout(Duration::from_secs(2), last).await??;
    final_writer.begin().await?.commit().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receipt_age_separates_catalog_delay_from_writer_hold() -> Result<()> {
    let run = timeout(
        Duration::from_secs(10),
        sweep(96, Some(Duration::from_millis(50)), false),
    )
    .await??;
    assert!(run.elapsed >= run.additions + Duration::from_millis(50));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual release WAL contention and catalog backlog measurements"]
async fn registration_latency() -> Result<()> {
    let hold = Some(Duration::from_millis(250));
    for (case, delay, contend) in [
        ("open", None, false),
        ("blocked", hold, false),
        ("blocked+writer", hold, true),
    ] {
        let run = timeout(Duration::from_secs(60), sweep(2048, delay, contend)).await??;
        run.report(case);
    }
    Ok(())
}
