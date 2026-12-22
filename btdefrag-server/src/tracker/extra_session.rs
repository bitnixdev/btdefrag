//! Integration tests for pulled public tracker lists running alongside BEP 12 tiers.
use super::*;
use crate::bep::bep_0027::{Discovery, TrackerRegistry};
use crate::tracker::extra::FakeTrackerListFeed;
use axum::{Router, extract::RawQuery, routing::get};
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::timeout;

#[derive(Default)]
struct Log {
    started: BTreeSet<String>,
    completed: BTreeSet<String>,
    stopped: BTreeSet<String>,
    counts: HashMap<String, usize>,
}

struct MultiTrackerFixture {
    addr: SocketAddr,
    log: Arc<Mutex<Log>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MultiTrackerFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MultiTrackerFixture {
    async fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let log = Arc::new(Mutex::new(Log::default()));
        let state = log.clone();
        let app = Router::new().route(
            "/{name}",
            get(
                move |axum::extract::Path(name): axum::extract::Path<String>,
                      RawQuery(query): RawQuery| {
                    let state = state.clone();
                    async move {
                        let q = query.unwrap_or_default();
                        let mut guard = state.lock().unwrap();
                        *guard.counts.entry(name.clone()).or_default() += 1;
                        if q.contains("event=started") {
                            guard.started.insert(name.clone());
                        }
                        if q.contains("event=completed") {
                            guard.completed.insert(name.clone());
                        }
                        if q.contains("event=stopped") {
                            guard.stopped.insert(name.clone());
                        }
                        let port_offset: u8 = match name.as_str() {
                            "own" => 1,
                            "extra1" => 2,
                            "extra2" => 3,
                            _ => 4,
                        };
                        let mut body = b"d8:intervali300e5:peers6:".to_vec();
                        body.extend([127, 0, 0, 1, 0x1a, 0xe0 + port_offset, b'e']);
                        body
                    }
                },
            ),
        );
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self { addr, log, task })
    }

    fn url(&self, name: &str) -> String {
        format!("http://{}/{name}", self.addr)
    }
}

#[tokio::test]
async fn public_swarm_announces_extra_trackers_alongside_own_and_dedups() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let own = fixture.url("own");
    let extra1 = fixture.url("extra1");
    let extra2 = fixture.url("extra2");

    // Include `own` inside the pulled list too to verify deduplication.
    let extra = ExtraTrackers::static_trackers(vec![own.clone(), extra1, extra2]);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let hash = [7; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![vec![own]]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [2; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    let mut ports = BTreeSet::new();
    for _ in 0..3 {
        let event = session.event();
        let notice = timeout(
            Duration::from_secs(3),
            schedule.next(&mut session, event, 0, 0, Some(10)),
        )
        .await?;
        if let Some(Announcement::Response { response, .. }) = notice {
            for peer in response.peers {
                ports.insert(peer.port());
            }
        }
    }

    assert_eq!(ports, BTreeSet::from([6881, 6882, 6883]));
    {
        let log = fixture.log.lock().unwrap();
        assert_eq!(
            log.started,
            BTreeSet::from(["own".into(), "extra1".into(), "extra2".into()])
        );
        // `own` must only be contacted once despite appearing in both own tiers and extra list.
        assert_eq!(log.counts.get("own"), Some(&1));
    }

    schedule.complete(&mut session, 0, 10).await;
    drop(schedule);
    session.stop(0, 10, Some(0)).await;

    let log = fixture.log.lock().unwrap();
    assert_eq!(
        log.completed,
        BTreeSet::from(["own".into(), "extra1".into(), "extra2".into()])
    );
    assert_eq!(
        log.stopped,
        BTreeSet::from(["own".into(), "extra1".into(), "extra2".into()])
    );
    Ok(())
}

#[tokio::test]
async fn private_swarm_never_contacts_extra_trackers() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let own = fixture.url("own");
    let extra1 = fixture.url("extra1");

    let extra = ExtraTrackers::static_trackers(vec![extra1]);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let hash = [8; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![vec![own]]),
        TrackerRegistry::default().participate(hash, Discovery::TrackerOnly),
        hash,
        [3; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    let notice = timeout(
        Duration::from_secs(3),
        schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(10)),
    )
    .await?;
    assert!(matches!(notice, Some(Announcement::Response { .. })));

    // Second call should sleep for 300s (never fire extra1).
    let second = timeout(
        Duration::from_millis(150),
        schedule.next(&mut session, AnnounceEvent::None, 0, 0, Some(10)),
    )
    .await;
    assert!(second.is_err());

    schedule.complete(&mut session, 0, 10).await;
    drop(schedule);
    session.stop(0, 10, Some(0)).await;

    let log = fixture.log.lock().unwrap();
    assert_eq!(log.started, BTreeSet::from(["own".into()]));
    assert!(!log.counts.contains_key("extra1"));
    Ok(())
}

#[tokio::test]
async fn live_extra_tracker_update_wakes_running_public_schedule() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let list_url = "https://lists.example/live.txt";
    let feed = Arc::new(FakeTrackerListFeed::default().with_body(list_url, fixture.url("extra1")));
    let extra = ExtraTrackers::new(feed, None, None);

    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra.clone()));
    let hash = [9; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [4; 20],
        std::num::NonZeroU16::new(6881),
        5,
    );

    let mut schedule = TrackerSchedule::default();
    // Consume the initial empty BEP 12 tier wait.
    assert!(
        timeout(
            Duration::from_secs(1),
            schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(5))
        )
        .await?
        .is_none()
    );

    // Update the registry while the schedule is waiting on the watch channel.
    let updater = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        extra.set_urls(vec![list_url.into()]).await.unwrap();
    });

    let notice = timeout(
        Duration::from_secs(3),
        schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(5)),
    )
    .await?;
    updater.await?;

    let Some(Announcement::Response { response, .. }) = notice else {
        anyhow::bail!("expected response from newly added extra tracker");
    };
    assert_eq!(response.peers[0].port(), 6882);
    Ok(())
}

#[tokio::test]
async fn fallback_tier_overlap_still_announces_pulled_tracker_once() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let own = fixture.url("own");
    let backup = fixture.url("extra1");

    // Ordinary tiers have [[own], [backup]], pulled list has [backup].
    // When `own` succeeds, BEP 12 skips `backup`, so extra schedule must still announce `backup` once.
    let extra = ExtraTrackers::static_trackers(vec![backup.clone()]);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let hash = [10; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![vec![own], vec![backup]]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [5; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    let mut ports = BTreeSet::new();
    for _ in 0..2 {
        let event = session.event();
        let notice = timeout(
            Duration::from_secs(3),
            schedule.next(&mut session, event, 0, 0, Some(10)),
        )
        .await?;
        if let Some(Announcement::Response { response, .. }) = notice {
            for peer in response.peers {
                ports.insert(peer.port());
            }
        }
    }

    assert_eq!(ports, BTreeSet::from([6881, 6882]));
    let log = fixture.log.lock().unwrap();
    assert_eq!(log.counts.get("own"), Some(&1));
    assert_eq!(log.counts.get("extra1"), Some(&1));
    Ok(())
}

#[tokio::test]
async fn runtime_additional_trackers_overlap_does_not_busy_loop() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let own = fixture.url("own");
    let extra1 = fixture.url("extra1");

    let extra = ExtraTrackers::static_trackers(vec![extra1.clone()]);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let hash = [11; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![vec![own]]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [6; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    // Complete initial ordinary + extra announces.
    for _ in 0..2 {
        let event = session.event();
        assert!(
            timeout(
                Duration::from_secs(3),
                schedule.next(&mut session, event, 0, 0, Some(10)),
            )
            .await?
            .is_some()
        );
    }

    // Dynamically append `extra1` (already tracked by ExtraSchedule) into BEP 12 tiers.
    let mut tiers = crate::bep::bep_0012::TrackerTiers::default();
    tiers.accept(&[vec![extra1]]);
    session.additional_trackers(tiers);

    // Must remain peacefully pending (no tight spin loop) while waiting for 300s interval.
    let idle = timeout(
        Duration::from_millis(120),
        schedule.next(&mut session, AnnounceEvent::None, 0, 0, Some(10)),
    )
    .await;
    assert!(idle.is_err(), "schedule should wait on interval, not spin");
    Ok(())
}

#[tokio::test]
async fn live_removal_retires_registered_and_readd_requeues_past_concurrency_limit() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let list_url = "https://lists.example/many.txt";

    // Create 10 extra trackers (> EXTRA_CONCURRENCY = 8) so #9 and #10 start in `queued`.
    let ten: Vec<String> = (1..=10).map(|i| fixture.url(&format!("t{i}"))).collect();
    let feed = Arc::new(FakeTrackerListFeed::default().with_body(list_url, ten.join("\n")));
    let extra = ExtraTrackers::new(feed.clone(), None, None);
    extra.set_urls(vec![list_url.into()]).await?;

    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra.clone()));
    let hash = [12; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [7; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    // Consume empty tier wait, then collect 1 response so #9/#10 have been queued.
    let mut got = 0;
    for _ in 0..3 {
        if timeout(
            Duration::from_secs(2),
            schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(10)),
        )
        .await?
        .is_some()
        {
            got += 1;
            if got == 1 {
                break;
            }
        }
    }
    assert_eq!(got, 1);

    // Remove all URLs: registered ones must receive Stopped and be retired; queued ones pruned.
    extra.set_urls(vec![]).await?;
    // Drive schedule briefly so it processes retirement.
    let _ = timeout(
        Duration::from_millis(200),
        schedule.next(&mut session, AnnounceEvent::None, 0, 0, Some(10)),
    )
    .await;
    assert!(
        session.extra_registered.is_empty(),
        "removed trackers must not remain registered"
    );
    assert!(
        !fixture.log.lock().unwrap().stopped.is_empty(),
        "retired registered trackers should receive Stopped"
    );

    // Re-add only t10 (which was previously queued past concurrency limit 8): it must run now!
    feed.set_body(list_url, fixture.url("t10"));
    extra.set_urls(vec![list_url.into()]).await?;
    let mut seen_t10 = false;
    for _ in 0..5 {
        let _ = timeout(
            Duration::from_secs(2),
            schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(10)),
        )
        .await;
        if fixture.log.lock().unwrap().started.contains("t10") {
            seen_t10 = true;
            break;
        }
    }
    assert!(
        seen_t10,
        "re-added previously queued tracker t10 must announce"
    );
    Ok(())
}

#[tokio::test]
async fn fast_completion_settles_delayed_extra_started_registration() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let started_seen = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let events = Arc::new(Mutex::new(BTreeSet::<String>::new()));

    let started_tx = started_seen.clone();
    let release_rx = release.clone();
    let log = events.clone();
    let app = Router::new().route(
        "/delayed",
        get(move |RawQuery(query): RawQuery| {
            let started_tx = started_tx.clone();
            let release_rx = release_rx.clone();
            let log = log.clone();
            async move {
                let q = query.unwrap_or_default();
                if q.contains("event=started") {
                    log.lock().unwrap().insert("started".into());
                    started_tx.notify_one();
                    release_rx.notified().await;
                } else if q.contains("event=completed") {
                    log.lock().unwrap().insert("completed".into());
                } else if q.contains("event=stopped") {
                    log.lock().unwrap().insert("stopped".into());
                }
                b"d8:intervali300e5:peers0:e".to_vec()
            }
        }),
    );
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let extra = ExtraTrackers::static_trackers(vec![format!("http://{addr}/delayed")]);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let hash = [13; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [8; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    // Drive schedule until Started hits the delayed tracker, then cancel select mid-flight.
    tokio::select! {
        _ = async {
            loop {
                let _ = schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(10)).await;
            }
        } => {}
        _ = started_seen.notified() => {}
    }

    // Release delayed Started ack while complete() settles.
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        release.notify_one();
    });
    schedule.complete(&mut session, 0, 10).await;
    releaser.await?;
    drop(schedule);
    session.stop(0, 10, Some(0)).await;
    task.abort();

    let recorded = events.lock().unwrap();
    assert!(recorded.contains("started"));
    assert!(
        recorded.contains("completed"),
        "settled extra registration must receive Completed"
    );
    assert!(
        recorded.contains("stopped"),
        "settled extra registration must receive Stopped"
    );
    Ok(())
}

#[tokio::test]
async fn active_swarm_bounds_silent_udp_slots_to_reach_ninth_tracker() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let mut silent_sockets = Vec::new();
    let mut urls = Vec::new();
    for _ in 0..8 {
        let sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
        urls.push(format!("udp://{}/announce", sock.local_addr()?));
        silent_sockets.push(sock);
    }
    urls.push(fixture.url("extra1"));

    let extra = ExtraTrackers::static_trackers(urls);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let hash = [14; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [9; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    schedule.extra.announce_timeout = Some(Duration::from_millis(80));

    let mut reached_ninth = false;
    for _ in 0..4 {
        if let Some(Announcement::Response { response, .. }) = timeout(
            Duration::from_secs(2),
            schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(10)),
        )
        .await?
        {
            if response.peers.iter().any(|p| p.port() == 6882) {
                reached_ninth = true;
                break;
            }
        }
    }
    drop(silent_sockets);
    assert!(
        reached_ninth,
        "9th responsive tracker must run after silent UDP slots time out"
    );
    Ok(())
}

#[tokio::test]
async fn ordinary_failover_transfers_extra_ownership_without_double_stop() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let own_fails = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let own_fails_flag = own_fails.clone();
    let stops = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let stops_log = stops.clone();
    let app = Router::new().route(
        "/{name}",
        get(
            move |axum::extract::Path(name): axum::extract::Path<String>,
                  RawQuery(query): RawQuery| {
                let own_fails_flag = own_fails_flag.clone();
                let stops_log = stops_log.clone();
                async move {
                    let q = query.unwrap_or_default();
                    if q.contains("event=stopped") {
                        *stops_log.lock().unwrap().entry(name.clone()).or_default() += 1;
                    }
                    if name == "own" && own_fails_flag.load(std::sync::atomic::Ordering::SeqCst) {
                        return (axum::http::StatusCode::SERVICE_UNAVAILABLE, Vec::new());
                    }
                    (
                        axum::http::StatusCode::OK,
                        b"d8:intervali300e5:peers0:e".to_vec(),
                    )
                }
            },
        ),
    );
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let own = format!("http://{addr}/own");
    let backup = format!("http://{addr}/backup");
    let list_url = "https://lists.example/failover.txt";
    let feed = Arc::new(FakeTrackerListFeed::default().with_body(list_url, backup.clone()));
    let extra = ExtraTrackers::new(feed, None, None);
    extra.set_urls(vec![list_url.into()]).await?;

    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra.clone()));
    let hash = [15; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![vec![own], vec![backup.clone()]]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [10; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    // Initial round: own succeeds via BEP 12, backup registers via ExtraSchedule.
    for _ in 0..2 {
        let event = session.event();
        assert!(
            timeout(
                Duration::from_secs(2),
                schedule.next(&mut session, event, 0, 0, Some(10)),
            )
            .await?
            .is_some()
        );
    }
    assert!(session.extra_registered.contains_key(&backup));

    // Now make `own` fail and force an ordinary announce failover to `backup`.
    own_fails.store(true, std::sync::atomic::Ordering::SeqCst);
    {
        use futures::StreamExt;
        let replies: Vec<_> = session.announce(AnnounceEvent::None, 0, 0).collect().await;
        assert!(!replies.is_empty());
    }
    // Ownership transferred to ordinary BEP 12: `backup` is no longer in `extra_registered`.
    assert_eq!(session.active_original.as_deref(), Some(backup.as_str()));
    assert!(!session.extra_registered.contains_key(&backup));

    // Removing `backup` from pulled list must NOT stop it while BEP 12 owns it.
    extra.set_urls(vec![]).await?;
    let _ = timeout(
        Duration::from_millis(80),
        schedule.next(&mut session, AnnounceEvent::None, 0, 0, Some(10)),
    )
    .await;
    assert_eq!(stops.lock().unwrap().get("backup").copied().unwrap_or(0), 0);

    // Final shutdown sends Stopped to `backup` exactly once.
    schedule.settle(&mut session).await;
    drop(schedule);
    session.stop(0, 0, Some(10)).await;
    task.abort();
    assert_eq!(stops.lock().unwrap().get("backup").copied(), Some(1));
    Ok(())
}

#[tokio::test]
async fn cancellation_safe_retirement_stop_completes_during_shutdown_settle() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let list_url = "https://lists.example/retire.txt";
    let feed = Arc::new(FakeTrackerListFeed::default().with_body(list_url, fixture.url("extra1")));
    let extra = ExtraTrackers::new(feed, None, None);
    extra.set_urls(vec![list_url.into()]).await?;

    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra.clone()));
    let hash = [16; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [11; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    for _ in 0..2 {
        let _ = timeout(
            Duration::from_secs(2),
            schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(10)),
        )
        .await?;
    }
    assert_eq!(session.extra_registered.len(), 1);

    // Remove URL and interrupt `schedule.next` immediately after it starts the retirement stop.
    extra.set_urls(vec![]).await?;
    let _ = timeout(
        Duration::from_millis(50),
        schedule.next(&mut session, AnnounceEvent::None, 0, 0, Some(10)),
    )
    .await;
    assert!(session.extra_registered.is_empty());

    // Even if `next` is cancelled before stop finishes, `settle()` drains schedule-owned stops!
    schedule.settle(&mut session).await;
    assert!(
        fixture.log.lock().unwrap().stopped.contains("extra1"),
        "pending retirement stop must still be sent on shutdown settle"
    );
    Ok(())
}

#[tokio::test]
async fn removal_immediately_before_complete_retires_without_sending_completed() -> Result<()> {
    let fixture = MultiTrackerFixture::start().await?;
    let list_url = "https://lists.example/remove-before-complete.txt";
    let feed = Arc::new(FakeTrackerListFeed::default().with_body(list_url, fixture.url("extra1")));
    let extra = ExtraTrackers::new(feed, None, None);
    extra.set_urls(vec![list_url.into()]).await?;

    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra.clone()));
    let hash = [17; 20];
    let mut session = TrackerSession::new(
        client,
        AnnounceList::from_tiers_unshuffled(vec![]),
        TrackerRegistry::default().participate(hash, Discovery::Public),
        hash,
        [12; 20],
        std::num::NonZeroU16::new(6881),
        10,
    );

    let mut schedule = TrackerSchedule::default();
    for _ in 0..2 {
        let _ = timeout(
            Duration::from_secs(2),
            schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(10)),
        )
        .await?;
    }
    assert!(
        session
            .extra_registered
            .contains_key(&fixture.url("extra1"))
    );

    // Remove the tracker list and call complete() BEFORE schedule.next() runs again.
    extra.set_urls(vec![]).await?;
    schedule.complete(&mut session, 0, 10).await;

    assert!(session.extra_registered.is_empty());
    let log = fixture.log.lock().unwrap();
    assert!(
        log.stopped.contains("extra1"),
        "removed tracker must be retired with Stopped during settle"
    );
    assert!(
        !log.completed.contains("extra1"),
        "removed tracker must not receive Completed after removal"
    );
    Ok(())
}
