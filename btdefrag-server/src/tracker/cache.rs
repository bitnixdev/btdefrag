//! BEP 25 cache trackers run alongside BEP 12 tiers. A loopback HTTP server
//! records the exact requests and returns a unique peer per tracker.
use super::*;
use crate::bep::{
    bep_0027::{Discovery, TrackerRegistry},
    conformance,
};
use axum::{
    Router,
    http::{StatusCode, Uri},
    routing::get,
};
use serde_json::json;
use std::{collections::BTreeSet, sync::Mutex, time::Duration};
use tokio::{net::TcpListener, time::timeout};

#[derive(Default)]
struct Calls {
    starts: usize,
    sent: BTreeSet<u8>,
    completed: BTreeSet<u8>,
    stopped: BTreeSet<u8>,
    leaked: bool,
    queries: usize,
}

struct Fixture {
    host: SocketAddr,
    ack: Arc<tokio::sync::Notify>,
    calls: Arc<Mutex<Calls>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct LocalCache(SocketAddr, Arc<Mutex<Calls>>);
impl CacheLookup for LocalCache {
    fn locate<'a>(
        &'a self,
        external: IpAddr,
        _: &'a AnnounceSources,
    ) -> futures::future::BoxFuture<'a, Option<SocketAddr>> {
        Box::pin(async move {
            self.1.lock().unwrap().queries += 1;
            assert_eq!(external.to_string(), "69.107.0.14");
            Some(self.0)
        })
    }
}

impl Fixture {
    async fn listen(up: [bool; 2]) -> Result<Self> {
        Self::holding(up, None).await
    }
    async fn holding(up: [bool; 2], delayed: Option<u8>) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let host = listener.local_addr()?;
        let calls = Arc::new(Mutex::new(Calls::default()));
        let log = calls.clone();
        let ack = Arc::new(tokio::sync::Notify::new());
        let release = ack.clone();
        let arrivals = Arc::new(tokio::sync::Barrier::new(2));
        let app = Router::new().fallback(get(move |uri: Uri| {
            let source = u8::from(uri.path() == "/announce");
            let mut obs = log.lock().unwrap();
            let query = uri.query().unwrap_or_default();
            let stopped = query.contains("event=stopped");
            let started = query.contains("event=started");
            obs.starts += usize::from(started);
            if query.contains("event=completed") {
                obs.completed.insert(source);
            }
            if stopped {
                obs.stopped.insert(source);
            } else {
                obs.sent.insert(source);
            }
            obs.leaked |=
                source == 1 && (query.contains("secret") || uri.path().contains("secret"));
            let live = up[source as usize];
            let release = release.clone();
            let arrivals = arrivals.clone();
            async move {
                if started && let Some(slow) = delayed {
                    arrivals.wait().await;
                    if slow == source {
                        release.notified().await;
                    }
                }
                if !live {
                    return (StatusCode::SERVICE_UNAVAILABLE, Vec::new());
                }
                let interval = if source == 0 { 300 } else { 5 };
                let mut body = format!("d8:intervali{interval}e5:peers6:").into_bytes();
                body.extend([127, 0, 0, 1, 0x1a, 0xe1 + source, b'e']);
                (StatusCode::OK, body)
            }
        }));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Ok(Self {
            host,
            calls,
            task,
            ack,
        })
    }
    fn session(&self, enabled: bool, private: bool, confirmed: bool) -> TrackerSession {
        let mut client = TrackerClient::new();
        if enabled {
            client.caches = Some(Arc::new(LocalCache(self.host, self.calls.clone())));
        }
        let external = "69.107.0.14".parse().unwrap();
        let votes = client.observations();
        votes.record("8.8.8.8".parse().unwrap(), external);
        if confirmed {
            votes.record("1.1.1.1".parse().unwrap(), external);
        }
        let hash = [1; 20];
        TrackerSession::new(
            Arc::new(client),
            AnnounceList::from_tiers(vec![vec![format!(
                "http://{}/passkey/secret?token=secret",
                self.host
            )]]),
            TrackerRegistry::default().participate(
                hash,
                if private {
                    Discovery::TrackerOnly
                } else {
                    Discovery::Public
                },
            ),
            hash,
            [2; 20],
            std::num::NonZeroU16::new(6881),
            8,
        )
    }
}

#[tokio::test]
async fn closing_on_late_refusal_or_timeout_does_not_try_another_tier() -> Result<()> {
    for silent in [false, true] {
        let harness = Fixture::holding([false, true], Some(0)).await?;
        let mut session = harness.session(true, false, true);
        session.list = AnnounceList::from_tiers_unshuffled(vec![
            vec![format!("http://{}/busy", harness.host)],
            vec![format!("http://{}/backup", harness.host)],
        ]);
        let mut schedule = TrackerSchedule::default();
        let opening = schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(8));
        assert!(timeout(Duration::from_secs(3), opening).await?.is_some());
        if silent {
            tokio::time::pause();
            let start = tokio::time::Instant::now();
            schedule.settle(&mut session).await;
            assert!(
                (SHUTDOWN_TIMEOUT..SHUTDOWN_TIMEOUT + Duration::from_secs(1))
                    .contains(&start.elapsed())
            );
            tokio::time::resume();
            harness.ack.notify_one();
        } else {
            harness.ack.notify_one();
            schedule.settle(&mut session).await;
        }
        drop(schedule);
        assert!(session.active.is_none());
        session.stop(0, 0, Some(8)).await;
        let calls = harness.calls.lock().unwrap();
        assert_eq!(calls.starts, 2);
        assert_eq!(calls.stopped, BTreeSet::from([1]));
    }
    Ok(())
}

#[tokio::test]
async fn both_registered_trackers_receive_completion_despite_reordered_replies() -> Result<()> {
    for slow in [0, 1] {
        let harness = Fixture::holding([true, true], Some(slow)).await?;
        let mut session = harness.session(true, false, true);
        let mut schedule = TrackerSchedule::default();
        let opening = schedule.next(&mut session, AnnounceEvent::Started, 0, 0, Some(8));
        assert!(timeout(Duration::from_secs(3), opening).await?.is_some());
        harness.ack.notify_one();
        schedule.complete(&mut session, 0, 8).await;
        drop(schedule);
        session.stop(0, 8, Some(0)).await;
        let calls = harness.calls.lock().unwrap();
        assert_eq!(calls.completed, BTreeSet::from([0, 1]));
        assert_eq!(calls.stopped, BTreeSet::from([0, 1]));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0025_round() -> Result<()> {
    for (enabled, private, confirmed) in [
        (true, false, true),
        (true, true, true),
        (true, false, false),
        (false, false, true),
    ] {
        for [ordinary, cache] in [[true, true], [false, true], [true, false], [false, false]] {
            let harness = Fixture::listen([ordinary, cache]).await?;
            let mut trace = vec![json!({"state":{"sent":harness.calls.lock().unwrap().sent}})];
            let mut session = harness.session(enabled, private, confirmed);
            let mut schedule = TrackerSchedule::default();
            trace.push(json!({"action":"start","args":[enabled,private,confirmed],
                "state":{"sent":harness.calls.lock().unwrap().sent}}));
            let mut received = BTreeSet::new();
            for step in 0..2 {
                let event = session.event();
                let limit = if step == 0 {
                    Duration::from_secs(2)
                } else {
                    Duration::from_millis(150)
                };
                let Ok(notice) =
                    timeout(limit, schedule.next(&mut session, event, 0, 0, None)).await
                else {
                    break;
                };
                if let Some(Announcement::Response { response, .. }) = notice {
                    for addr in response.peers {
                        received.insert(addr.port() - 6881);
                    }
                }
            }
            {
                let calls = harness.calls.lock().unwrap();
                trace.push(json!({"action":"serve","args":[ordinary,cache],
                    "state":{"allowed":calls.queries>0,"sent":calls.sent,"received":received,"leaked":calls.leaked}}));
            }
            drop(schedule);
            session.stop(0, 0, None).await;
            let calls = harness.calls.lock().unwrap();
            trace.push(json!({"action":"stop","args":[],"state":{"stopped":calls.stopped,"leaked":calls.leaked}}));
            conformance::trace_model("bep_0025_round", 25, trace);
        }
    }
    Ok(())
}
#[tokio::test]
async fn late_confirmation_and_cache_replies_keep_the_original_tier_deadline() -> Result<()> {
    use futures::FutureExt;
    let harness = Fixture::listen([true, true]).await?;
    let mut session = harness.session(true, false, false);
    let mut schedule = TrackerSchedule::default();
    let mut replies = 0;
    for _ in 0..2 {
        let event = session.event();
        if timeout(
            Duration::from_secs(2),
            schedule.next(&mut session, event, 0, 0, None),
        )
        .await?
        .is_some()
        {
            replies += 1;
        }
    }
    assert_eq!(replies, 1);
    let first = session.active.clone();
    assert!(first.is_some());
    assert_eq!(harness.calls.lock().unwrap().queries, 0);
    session
        .observations()
        .record("1.1.1.1".parse()?, "69.107.0.14".parse()?);
    for elapsed in [61, 6] {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(elapsed)).await;
        assert!(
            schedule
                .tiers
                .due(&session, session.list.depth())
                .now_or_never()
                .is_none()
        );
        assert!(schedule.cache.due(&session, 0).now_or_never().is_some());
        tokio::time::resume();
        let notice = timeout(
            Duration::from_secs(2),
            schedule.next(&mut session, AnnounceEvent::None, 0, 0, None),
        )
        .await?;
        let Some(Announcement::Response { response, .. }) = notice else {
            anyhow::bail!("missing cache reply")
        };
        assert_eq!(response.peers[0].port(), 6882);
        assert_eq!(session.active, first);
    }
    drop(schedule);
    session.stop(0, 0, None).await;
    assert_eq!(
        harness.calls.lock().unwrap().stopped,
        BTreeSet::from([0, 1])
    );
    Ok(())
}
