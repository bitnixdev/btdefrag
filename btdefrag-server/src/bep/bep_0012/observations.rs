//! Observe the actual HTTP path. Each endpoint returns a unique peer,
// so both the attempted order and the accepted response are observable.
use super::*;
use crate::bep::{
    bep_0027::{Discovery, TrackerRegistry},
    conformance,
};
use crate::tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession};
use axum::{Router, extract::Path, http::StatusCode, routing::get};
use futures::StreamExt;
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct Trackers {
    base: String,
    available: Arc<AtomicU8>,
    calls: Arc<Mutex<Vec<u8>>>,
    events: Arc<Mutex<Vec<String>>>,
    stop: CancellationToken,
}

impl Trackers {
    async fn listen() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let available = Arc::new(AtomicU8::new(0));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let log = calls.clone();
        let events = Arc::new(Mutex::new(Vec::new()));
        let wire = events.clone();
        let online = available.clone();
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let app = Router::new().route(
            "/{id}",
            get(move |Path(id): Path<u8>, uri: axum::http::Uri| {
                let event = uri
                    .query()
                    .unwrap_or_default()
                    .split('&')
                    .find_map(|p| p.strip_prefix("event="))
                    .unwrap_or_default();
                wire.lock().unwrap().push(event.to_owned());
                log.lock().unwrap().push(id);
                let up = online.load(Ordering::SeqCst) & (1 << id) != 0;
                async move {
                    if !up {
                        return (StatusCode::SERVICE_UNAVAILABLE, Vec::new());
                    }
                    let (interval, minimum) = if id < 2 { (2, 3) } else { (5, 1) };
                    let mut body =
                        format!("d8:intervali{interval}e12:min intervali{minimum}e5:peers6:")
                            .into_bytes();
                    body.extend([127, 0, 0, 1, 0x1a, 0xe1 + id, b'e']);
                    (StatusCode::OK, body)
                }
            }),
        );
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
                .unwrap();
        });
        Self {
            base,
            available,
            calls,
            events,
            stop,
        }
    }
    fn session(&self, layout: &[&[u8]], discovery: Discovery) -> TrackerSession {
        let tiers = layout
            .iter()
            .map(|tier| {
                tier.iter()
                    .map(|id| format!("{}/{id}", self.base))
                    .collect()
            })
            .collect();
        let access = TrackerRegistry::default().participate([5; 20], discovery);
        TrackerSession::new(
            Arc::new(TrackerClient::new()),
            AnnounceList::from_tiers_unshuffled(tiers),
            access,
            [5; 20],
            [4; 20],
            std::num::NonZeroU16::new(6881),
            42,
        )
    }
    fn drain(&self) -> Vec<u8> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    async fn observe(&self, session: &mut TrackerSession, mask: u8) -> Value {
        self.available.store(mask, Ordering::SeqCst);
        let mut replied = Vec::new();
        let notices = session.announce(AnnounceEvent::None, 0, 0);
        tokio::pin!(notices);
        while let Some(notice) = notices.next().await {
            let Announcement::Response { response, tier } = notice else {
                panic!("changed public tracker scope")
            };
            for addr in response.peers {
                let endpoint = addr.port() - 6881;
                assert_eq!(tier, usize::from(endpoint) / 2);
                replied.push(endpoint);
            }
        }
        let args = [1, 2, 4, 8].map(|bit| mask & bit != 0);
        json!({"action":"announce","args":args,"state":{"contacted":self.drain(),"replied":replied}})
    }
}

impl Drop for Trackers {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0012() {
    let trackers = Trackers::listen().await;
    let mut session = trackers.session(&[&[0, 1], &[2, 3]], Discovery::Public);
    let mut trace = vec![json!({"state":{"contacted":trackers.drain()}})];
    // Force each possible pair of tier heads before probing all 16
    // availability masks. A final outage exposes the order left by each probe.
    for primary in 0..2 {
        for backup in 2..4 {
            for mask in (0..16).rev() {
                for available in [1 << primary, 1 << backup, mask, 0] {
                    trace.push(trackers.observe(&mut session, available).await);
                }
            }
        }
    }
    conformance::trace(12, trace);
}

fn endpoints(legacy: bool, form: u8) -> Vec<u8> {
    use serde_bencode::value::Value::{Bytes, Dict, Int, List};
    let url = |id: u8| Bytes(format!("http://t.invalid/{id}").into_bytes());
    let mut outer = std::collections::HashMap::new();
    if legacy {
        outer.insert(b"announce".to_vec(), url(0));
    }
    if form > 0 {
        let list = match form {
            1 => List(vec![]),
            2 => Int(1),
            3 => List(vec![List(vec![url(1)]), List(vec![url(2)])]),
            4 => List(vec![Int(5), List(vec![]), List(vec![url(2), Int(3)])]),
            _ => unreachable!(),
        };
        outer.insert(b"announce-list".to_vec(), list);
    }
    outer.insert(
        b"info".to_vec(),
        Dict(
            [
                (b"length".to_vec(), Int(1)),
                (b"name".to_vec(), Bytes(vec![b'a'])),
                (b"piece length".to_vec(), Int(16384)),
                (b"pieces".to_vec(), Bytes(vec![7; 20])),
            ]
            .into(),
        ),
    );
    let encoded = serde_bencode::to_bytes(&Dict(outer)).unwrap();
    let meta = crate::torrent::Metainfo::parse(&encoded).unwrap();
    meta.tracker_url_tiers
        .into_iter()
        .flatten()
        .map(|url| {
            url.strip_prefix("http://t.invalid/")
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0012_envelope() {
    let mut trace = vec![json!({"state":{"selected":endpoints(false,0)}})];
    for legacy in [true, false] {
        for form in 0..=4 {
            trace.push(json!({"action":"parse","args":[legacy,form],"state":{"selected":endpoints(legacy,form)}}));
        }
    }
    conformance::trace_model("bep_0012_envelope", 12, trace);
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0012_pace() {
    use crate::bep::{bep_0003::bitfield::Bitfield, bep_0021::SeedStatus};
    use crate::tracker::TrackerSchedule;
    use futures::FutureExt;
    use tokio::time::{self, Duration};

    let trackers = Trackers::listen().await;
    let mut session = trackers.session(&[&[0, 1], &[2, 3]], Discovery::Public);
    let mut schedule = TrackerSchedule::default();
    let partial = SeedStatus::from_bitfield(&Bitfield::from_indices(2, &[1]));
    let mut trace =
        vec![json!({"state":{"waiting":schedule.due(&session).now_or_never().is_some()}})];
    for (id, interval, minimum) in [(0, 2, 3), (2, 5, 1)] {
        trackers.available.store(1 << id, Ordering::SeqCst);
        let event = partial.announce(session.event());
        let Some(Announcement::Response { response, .. }) =
            schedule.next(&mut session, event, 0, 0, Some(42)).await
        else {
            panic!("expected an HTTP response")
        };
        assert!(
            trackers
                .events
                .lock()
                .unwrap()
                .iter()
                .all(|event| event == "paused")
        );
        let contacts = trackers.drain();
        assert_eq!(contacts.last(), Some(&id));
        // Pause only after network I/O. Poll the same deadline future used by
        // both swarm loops, including after changing to a backup tracker.
        time::pause();
        let due = schedule.due(&session).now_or_never().is_some();
        let remaining = response
            .interval
            .map_or(crate::tracker::DEFAULT_INTERVAL, std::num::NonZeroU32::get);
        trace.push(json!({"action":"success","args":[interval,minimum],"state":{"remaining":remaining,"due":due}}));
        for _ in 0..remaining {
            time::advance(Duration::from_secs(1)).await;
            let due = schedule.due(&session).now_or_never().is_some();
            trace.push(json!({"action":"tick","args":[],"state":{"due":due}}));
        }
        time::resume();
    }
    drop(schedule);
    // A recovered higher tier must not receive a stop for the active backup.
    trackers.available.store(15, Ordering::SeqCst);
    session.stop(0, 0, Some(42)).await;
    assert_eq!(trackers.drain(), [2]);
    let events = trackers.events.lock().unwrap();
    let stopped = events.last().is_some_and(|event| event == "stopped");
    trace.push(json!({"action":"stop","args":[],"state":{"stopped":stopped}}));
    conformance::trace_model("bep_0012_pace", 12, trace);
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0012_backoff() {
    use crate::tracker::TrackerSchedule;
    use tokio::time::{self, Duration};

    let trackers = Trackers::listen().await;
    let mut session = trackers.session(&[&[0], &[2]], Discovery::Public);
    let mut schedule = TrackerSchedule::default();
    let mut trace = vec![json!({"state":{"contacted":trackers.drain()}})];
    // Fail through the cap, recover and fail once more to observe the reset.
    for (elapsed, online) in [
        (0u64, false),
        (0, true),
        (1, false),
        (1, true),
        (1, false),
        (3, true),
        (1, false),
        (8, false),
        (15, true),
        (1, false),
        (16, true),
        (0, false),
        (0, true),
        (1, true),
    ] {
        time::pause();
        time::advance(Duration::from_secs((elapsed * 1800).max(5))).await;
        time::resume();
        trackers
            .available
            .store(4 | u8::from(online), Ordering::SeqCst);
        let event = session.event();
        let notice = schedule.next(&mut session, event, 0, 0, None).await;
        assert!(matches!(notice, Some(Announcement::Response { .. })));
        trace.push(json!({"action":"announce","args":[elapsed,online],"state":{"contacted":trackers.drain()}}));
    }
    conformance::trace_model("bep_0012_backoff", 12, trace);
}

#[tokio::test]
async fn silent_udp_tracker_does_not_hold_a_swarm_or_keep_retrying_after_shutdown()
-> anyhow::Result<()> {
    use crate::db::own::OwnDb;
    use crate::swarm::{
        leeching::{LeechingSwarm, SwarmCommand},
        network::SwarmIdentity,
    };
    use tokio::{
        net::UdpSocket,
        sync::mpsc,
        time::{self, Duration},
    };
    let tracker = UdpSocket::bind("127.0.0.1:0").await?;
    let url = format!("udp://{}/announce", tracker.local_addr()?);
    let (_peers, incoming) = mpsc::channel(1);
    let (events, _reports) = mpsc::channel(1);
    let (commands, receiver) = mpsc::channel(1);
    let swarm = LeechingSwarm::new(
        [8; 20],
        [9; 20],
        Arc::new(TrackerClient::new()),
        AnnounceList::from_torrent(Some(&url), None),
        OwnDb::connect_in_memory().await?,
        std::num::NonZeroU16::new(6881),
        CancellationToken::new(),
        incoming,
        1,
        16,
        events,
        receiver,
        SwarmIdentity::new([8; 20], Discovery::Public).on(None),
    );
    let task = tokio::spawn(swarm.run());
    let mut packet = [0; 256];
    let (size, _) = time::timeout(Duration::from_secs(3), tracker.recv_from(&mut packet)).await??;
    assert_eq!(size, 16);
    // Receive a command while a BEP 15 connect is awaiting its first reply.
    commands.send(SwarmCommand::Shutdown).await?;
    time::timeout(Duration::from_secs(2), task).await??;
    time::pause();
    time::advance(Duration::from_secs(16)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        tracker.try_recv_from(&mut packet).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    Ok(())
}

#[tokio::test]
async fn new_tiers_do_not_advance_a_success_or_reset_a_promoted_tracker() {
    use crate::tracker::TrackerSchedule;
    use futures::FutureExt;
    use tokio::time::{self, Duration};
    let trackers = Trackers::listen().await;
    let mut session = trackers.session(&[&[0, 1]], Discovery::Public);
    let mut schedule = TrackerSchedule::default();
    trackers.available.store(2, Ordering::SeqCst);
    assert!(
        schedule
            .next(&mut session, AnnounceEvent::Started, 0, 0, None)
            .await
            .is_some()
    );
    assert_eq!(trackers.drain(), [0, 1]);
    let additions =
        || TrackerTiers::from_parts(None, Some(vec![vec![format!("{}/2", trackers.base)]]));
    session.additional_trackers(additions());
    time::pause();
    time::advance(Duration::from_secs(2)).await;
    assert!(schedule.due(&session).now_or_never().is_none());
    time::advance(Duration::from_secs(1)).await;
    assert!(schedule.due(&session).now_or_never().is_some());
    time::resume();
    trackers.available.store(4, Ordering::SeqCst);
    assert!(
        schedule
            .next(&mut session, AnnounceEvent::None, 0, 0, None)
            .await
            .is_some()
    );
    // The promoted member leads the next round. Adding a tier cannot
    // wake member 0 three seconds into its cooldown.
    assert_eq!(trackers.drain(), [1, 2]);
    time::pause();
    time::advance(Duration::from_secs(1800)).await;
    time::resume();
    trackers.available.store(1, Ordering::SeqCst);
    assert!(
        schedule
            .next(&mut session, AnnounceEvent::None, 0, 0, None)
            .await
            .is_some()
    );
    assert_eq!(trackers.drain(), [1, 0]);
    let mut private = trackers.session(&[&[0]], Discovery::TrackerOnly);
    private.additional_trackers(additions());
    assert_eq!(private.url_count(), 1);
}
