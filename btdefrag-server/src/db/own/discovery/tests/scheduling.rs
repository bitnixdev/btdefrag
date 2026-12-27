use super::super::schedule::Jobs;
use super::*;
use std::collections::BTreeSet;

async fn append(run: &Discovery, totals: &mut Totals, n: usize, meta: &Metadata) -> Result<()> {
    let files = (0..n)
        .map(|i| {
            (
                format!("/batch/{:06}", totals.files + i as u64),
                meta.clone(),
            )
        })
        .collect();
    let added = run
        .persist(
            Batch {
                files,
                ..Batch::default()
            },
            None,
        )
        .await?;
    totals.latest = added.latest;
    totals.files += added.files;
    totals.bytes += added.bytes;
    Ok(())
}

#[tokio::test]
async fn new_arrivals_preempt_a_buffered_page_without_starving_oldest_or_replaying_jobs()
-> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let roots = [tmp.path().display().to_string()];
    let meta = tmp.path().metadata()?;
    let run = db.discovery(&roots, false).await?;
    let mut totals = Totals::default();
    let mut jobs = Jobs::new(run.clone());
    let mut seen = BTreeSet::new();
    append(&run, &mut totals, 2, &meta).await?;
    assert!(seen.insert(jobs.next(totals).await?.unwrap().cursor));
    // Cross FIFO refills while the expedited lane is nonempty, including
    // cases where the reader catches up to the producer.
    for (i, n) in [8, 4, 1, PAGE + 1, 3, 2 * PAGE, 1, 1]
        .into_iter()
        .cycle()
        .take(47)
        .enumerate()
    {
        append(&run, &mut totals, n, &meta).await?;
        let next = jobs.next(totals).await?.unwrap().cursor;
        if i == 0 {
            assert_eq!(Some(next), totals.latest);
        }
        assert!(seen.insert(next), "duplicate priority job {next}");

        let bulk = jobs.next(totals).await?.unwrap().cursor;
        assert!(seen.insert(bulk), "duplicate bulk job {bulk}");
        // At most eight earlier IDs can be reserved in the fast lane.
        for oldest in 1..=(i as i64 + 2 - 8) {
            assert!(seen.contains(&oldest), "oldest job {oldest} starved");
        }
    }
    while let Some(row) = jobs.next(totals).await? {
        assert!(seen.insert(row.cursor), "duplicate after lane drain");
    }
    assert_eq!(seen.len() as u64, totals.files);
    let resumed = db.discovery(&roots, false).await?;
    let mut replay = Jobs::new(resumed);
    while let Some(row) = replay.next(totals).await? {
        assert!(seen.remove(&row.cursor));
    }
    assert!(seen.is_empty());
    Ok(())
}

#[tokio::test]
async fn takeover_fences_old_discovery_retries_and_retirement() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let roots = [tmp.path().display().to_string()];
    let old = db.discovery(&roots, false).await?;
    let mut totals = Totals::default();
    append(&old, &mut totals, 1, &tmp.path().metadata()?).await?;
    let mut queue = RetryQueue::new(old.clone());
    let Retry::Dispatch(attempt) = queue.observe(&old.page(0, 1).await?.remove(0)) else {
        panic!()
    };
    let pending = db.interrupted_scans().await?.remove(0);
    let current = db.discovery(&roots, false).await?;
    assert!(pending.reopen().await.is_err());
    assert!(old.persist(Batch::default(), None).await.is_err());
    assert!(
        queue
            .failed(attempt, &anyhow::anyhow!("late timeout"))
            .await
            .is_err()
    );
    assert!(old.finish().await.is_err());
    assert_eq!(current.page(0, 1).await?.remove(0).failures, 0);
    current.finish().await?;
    Ok(())
}
