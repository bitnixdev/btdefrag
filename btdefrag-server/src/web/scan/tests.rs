use super::*;
use crate::storage::scan::{ScanActivity, ScanRates};

fn sample(found: u64, prepared: u64, registered: u64) -> ScanProgress {
    ScanProgress::Registering {
        found,
        registered,
        skipped: 0,
        current: "example".into(),
        rates: ScanRates {
            hashed: prepared * 100,
            remaining: (found - prepared) * 100,
            processed: prepared * 100,
            elapsed: Duration::from_secs(prepared),
        },
        activity: ScanActivity {
            run_id: Some(28),
            prepared,
            active: 1,
            pending_registration: prepared - registered,
            pending_edits: true,
            ..Default::default()
        },
    }
}

#[tokio::test(start_paused = true)]
async fn new_input_does_not_hide_stalled_consumers() {
    let tracker = ScanTracker::new();
    tracker.try_start("root".into()).unwrap();
    tracker.record_progress(sample(12, 3, 1));
    tokio::time::advance(Duration::from_secs(7)).await;
    tracker.record_progress(sample(15, 3, 1));
    let p = tracker.snapshot().unwrap().pipeline.unwrap();
    assert_eq!(
        (
            p.discovery_idle_ms,
            p.preparation_idle_ms,
            p.registration_idle_ms
        ),
        (0, 7000, 7000)
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    tracker.record_progress(sample(15, 6, 1));
    let p = tracker.snapshot().unwrap().pipeline.unwrap();
    assert_eq!(
        (
            p.discovery_idle_ms,
            p.preparation_idle_ms,
            p.registration_idle_ms
        ),
        (2000, 0, 9000)
    );
    assert_eq!(p.pending_registration, 5);
    tracker.record_progress(sample(15, 6, 2));
    tokio::time::advance(Duration::from_secs(1)).await;
    tracker.record_progress(sample(15, 6, 2));
    let p = tracker.snapshot().unwrap().pipeline.unwrap();
    assert_eq!(
        (p.elapsed_ms, p.last_progress_ms_ago, p.registration_idle_ms),
        (10000, 1000, 1000)
    );
    tracker.interrupted(&anyhow::anyhow!("interrupted"));
    let frozen = tracker.snapshot();
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(tracker.snapshot(), frozen);
    tracker.advance("other".into(), 29);
    assert_eq!(
        tracker.snapshot().unwrap().pipeline,
        Some(ScanPipeline {
            run_id: Some(29),
            ..Default::default()
        })
    );
}

#[tokio::test(start_paused = true)]
async fn writer_wait_is_not_discovery_progress_but_an_empty_page_is() {
    use btdefrag_web_types::DiscoveryStep;
    let tracker = ScanTracker::new();
    tracker.try_start("root".into()).unwrap();
    let report = |pages, step| {
        let mut event = sample(0, 0, 0);
        let ScanProgress::Registering { activity, .. } = &mut event else {
            unreachable!()
        };
        activity.discovery_pages = pages;
        activity.discovery_step = Some(step);
        tracker.record_progress(event);
    };
    report(0, DiscoveryStep::Enumerating);
    tokio::time::advance(Duration::from_secs(7)).await;
    report(0, DiscoveryStep::WaitingForWriter);
    let p = tracker.snapshot().unwrap().pipeline.unwrap();
    assert_eq!(p.discovery_idle_ms, 7000);
    assert_eq!(p.discovery_step, Some(DiscoveryStep::WaitingForWriter));
    report(1, DiscoveryStep::Enumerating);
    assert_eq!(
        tracker
            .snapshot()
            .unwrap()
            .pipeline
            .unwrap()
            .discovery_idle_ms,
        0
    );
}

#[tokio::test(start_paused = true)]
async fn dispatch_age_is_not_output_or_idle_time() {
    let tracker = ScanTracker::new();
    tracker.try_start("root".into()).unwrap();
    let start = Instant::now();
    let report = |prepared| {
        let mut event = sample(12, prepared, 1);
        let ScanProgress::Registering { activity, .. } = &mut event else {
            unreachable!()
        };
        activity.oldest_job = Some(start);
        activity.capacity_waiters = 1;
        tracker.record_progress(event);
    };
    report(2);
    tokio::time::advance(Duration::from_secs(7)).await;
    report(5);
    tokio::time::advance(Duration::from_secs(3)).await;
    report(5);
    let p = tracker.snapshot().unwrap().pipeline.unwrap();
    assert_eq!((p.oldest_job_ms, p.capacity_waiters), (Some(10000), 1));
    assert_eq!(
        (p.last_progress_ms_ago, p.preparation_idle_ms),
        (3000, 3000)
    );
    tracker.record_progress(sample(12, 6, 1));
    assert_eq!(
        tracker.snapshot().unwrap().pipeline.unwrap().oldest_job_ms,
        None
    );
}

#[test]
fn paused_is_not_failure_or_success() {
    let tracker = ScanTracker::new();
    tracker.try_start("root".into()).unwrap();
    tracker.record_progress(sample(12, 3, 1));
    tracker.interrupted(&crate::storage::scan::ScanStop::Pause.into());
    let status = tracker.snapshot().unwrap();
    assert!(!status.active && status.error.is_none());
    assert_eq!(status.phase, "paused");
    assert!(!status.pipeline.unwrap().reconciliation_complete);
    tracker.try_start("other".into()).unwrap();
}

#[tokio::test(start_paused = true)]
async fn coalesced_registration_still_refreshes_the_library_before_quiet_ticks() {
    let tracker = ScanTracker::default();
    tracker.try_start("/library".into()).unwrap();
    let (events, mut changes) = tokio::sync::broadcast::channel(8);
    let (tx, rx) = mpsc::channel(4);
    let task = tokio::spawn(tracker.follow(rx, events));
    tx.send(sample(8, 3, 1)).await.unwrap();
    assert!(matches!(
        changes.recv().await.unwrap(),
        StateEvent::DataChanged
    ));
    tx.send(sample(8, 4, 2)).await.unwrap();
    tx.send(sample(8, 5, 2)).await.unwrap();
    assert!(matches!(
        changes.recv().await.unwrap(),
        StateEvent::DataChanged
    ));
    assert!(matches!(
        changes.recv().await.unwrap(),
        StateEvent::ScanProgress
    ));
    drop(tx);
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn idle_progress_channel_invalidates_without_faking_work() {
    let tracker = ScanTracker::new();
    tracker.try_start("root".into()).unwrap();
    let (events, mut changed) = tokio::sync::broadcast::channel(4);
    let (tx, rx) = mpsc::channel(1);
    let task = tokio::spawn(tracker.clone().follow(rx, events));
    tx.send(sample(8, 3, 1)).await.ok().unwrap();
    changed.recv().await.unwrap();
    for i in 1..=3 {
        assert!(matches!(
            changed.recv().await.unwrap(),
            StateEvent::ScanProgress
        ));
        let status = tracker.snapshot().unwrap();
        let p = status.pipeline.unwrap();
        assert_eq!(p.elapsed_ms, i * 2000);
        assert_eq!(p.last_progress_ms_ago, p.elapsed_ms);
        assert_eq!(status.rates.unwrap().elapsed_ms, 3000 + p.elapsed_ms);
    }
    let matching = crate::storage::scan::MatchActivity::default();
    tx.send(ScanProgress::Reconciling {
        matching: matching.clone(),
        found: 8,
        registered: 8,
        skipped: 0,
        matched_pages: 3,
    })
    .await
    .ok()
    .unwrap();
    changed.recv().await.unwrap();
    changed.recv().await.unwrap();
    let p = tracker.snapshot().unwrap().pipeline.unwrap();
    assert_eq!((p.early_pages, p.reconciliation_ms), (3, 2000));
    matching.update(|p| {
        p.step = btdefrag_web_types::MatchStep::Verifying;
        p.checks = 17;
    });
    tokio::time::advance(Duration::from_millis(300)).await;
    let p = tracker.snapshot().unwrap().pipeline.unwrap();
    assert_eq!((p.reconciliation_ms, p.last_progress_ms_ago), (2300, 300));
    assert_eq!(p.matching.unwrap().checks, 17);
    drop(tx);
    task.await.unwrap();
    tracker.finish_ok(&ScanResult {
        errors: vec!["bad file".into(); 37],
        ..Default::default()
    });
    let status = tracker.snapshot().unwrap();
    assert_eq!(status.errors.len(), MAX_REPORTED_ERRORS);
    let pipeline = status.pipeline.unwrap();
    assert_eq!(pipeline.errors, 37);
    assert_eq!(pipeline.failures.unwrap().reconciliation, 37);
}
