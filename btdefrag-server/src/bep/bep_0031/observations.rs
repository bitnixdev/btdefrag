use crate::{
    bep::{
        bep_0012::AnnounceList,
        bep_0027::{Discovery, TrackerRegistry},
        conformance,
    },
    tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession},
};
use axum::{Router, extract::Path, http::StatusCode, routing::get};
use futures::StreamExt;
use serde_json::json;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct Trackers {
    base: String,
    reply: Arc<AtomicU8>,
    calls: Arc<Mutex<Vec<u8>>>,
    stop: CancellationToken,
}

impl Trackers {
    async fn listen() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let reply = Arc::new(AtomicU8::new(0));
        let calls = Arc::new(Mutex::new(vec![]));
        let stop = CancellationToken::new();
        let response = reply.clone();
        let requests = calls.clone();
        let shutdown = stop.clone();
        let app = Router::new().route(
            "/{tier}",
            get(move |Path(tier): Path<u8>| {
                requests.lock().unwrap().push(tier);
                let form = if tier == 0 {
                    response.load(Ordering::SeqCst)
                } else {
                    0
                };
                async move {
                    let status = if form == 4 {
                        StatusCode::NOT_FOUND
                    } else {
                        StatusCode::OK
                    };
                    let body = match form {
                        0 => "d8:intervali120e5:peers0:e",
                        1 => "d14:failure reason4:busy8:retry ini1ee",
                        2 => "d14:failure reason4:busy8:retry in1:1e",
                        3 | 4 => "d14:failure reason4:busy8:retry in5:nevere",
                        5 => "d14:failure reason4:busy8:retry ini-2ee",
                        6 => "d8:intervali120e5:peers0:8:retry in5:never15:warning message4:busye",
                        7 => "d14:failure reason4:busye",
                        _ => unreachable!(),
                    };
                    (status, body)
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
            reply,
            calls,
            stop,
        }
    }

    fn session(
        &self,
        client: Arc<TrackerClient>,
        hash: [u8; 20],
        discovery: Discovery,
        order: &[u8],
    ) -> TrackerSession {
        let entries = order
            .iter()
            .map(|tier| vec![format!("{}/{tier}", self.base)])
            .collect();
        TrackerSession::new(
            client,
            AnnounceList::from_tiers_unshuffled(entries),
            TrackerRegistry::default().participate(hash, discovery),
            hash,
            [47; 20],
            std::num::NonZeroU16::new(6881),
            10,
        )
    }

    fn drain(&self) -> Vec<u8> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    async fn announce(&self, session: &mut TrackerSession, reply: u8) -> (Vec<usize>, bool, usize) {
        self.reply.store(reply, Ordering::SeqCst);
        let mut accepted = Vec::new();
        let mut warning = false;
        let mut changes = 0;
        let responses = session.announce(AnnounceEvent::None, 0, 0);
        tokio::pin!(responses);
        while let Some(event) = responses.next().await {
            match event {
                Announcement::TrackerChanged => changes += 1,
                Announcement::Response { tier, response } => {
                    accepted.push(tier);
                    warning |= response.warning_message.is_some();
                }
            }
        }
        (accepted, warning, changes)
    }
}

impl Drop for Trackers {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0031() {
    let trackers = Trackers::listen().await;
    let client = Arc::new(TrackerClient::new());
    for first in [1, 2, 3, 4, 5, 6, 7, 0] {
        let mut run = vec![json!({"state":{"contacted":trackers.drain()}})];
        let mut session = trackers.session(client.clone(), [first; 20], Discovery::Public, &[0, 1]);
        for (elapsed, reply) in [(0, first), (0, 0), (59, 0), (1, 6), (60, 0)] {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(elapsed)).await;
            tokio::time::resume();
            let (accepted, warning, changes) = trackers.announce(&mut session, reply).await;
            assert_eq!(changes, 0);
            run.push(json!({"action":"announce","args":[elapsed,reply],
                "state":{"contacted":trackers.drain(),"accepted":accepted,"warning":warning}}));
        }
        conformance::trace(31, run);
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0031_pace() {
    use crate::tracker::TrackerSchedule;
    use futures::FutureExt;
    use tokio::time;

    let trackers = Trackers::listen().await;
    let client = Arc::new(TrackerClient::new());
    for (kind, reply, seconds) in [(1, 1, 60), (2, 3, 1801), (0, 7, 1800)] {
        let mut session =
            trackers.session(client.clone(), [kind; 20], Discovery::TrackerOnly, &[0]);
        let mut schedule = TrackerSchedule::default();
        let mut run =
            vec![json!({"state":{"due":schedule.due(&session).now_or_never().is_some()}})];
        trackers.reply.store(reply, Ordering::SeqCst);
        assert!(
            schedule
                .next(&mut session, AnnounceEvent::Started, 0, 0, None)
                .await
                .is_none()
        );
        assert_eq!(trackers.drain(), [0]);
        time::pause();
        let due = schedule.due(&session).now_or_never().is_some();
        run.push(json!({"action":"fail","args":[kind],"state":{"due":due}}));
        for _ in 0..seconds {
            time::advance(Duration::from_secs(1)).await;
            let due = schedule.due(&session).now_or_never().is_some();
            run.push(json!({"action":"tick","args":[],"state":{"due":due}}));
        }
        time::resume();
        conformance::trace_model("bep_0031_pace", 31, run);
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0031_private() -> anyhow::Result<()> {
    use crate::db::own::OwnDb;
    let trackers = Trackers::listen().await;
    for refuse in [false, true] {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("retry.db");
        let mut run = vec![json!({"state":{"contacted":trackers.drain()}})];
        {
            let db = OwnDb::connect(&file).await?;
            let client = Arc::new(TrackerClient::new().with_retry_storage(Some(db)));
            let mut private = trackers.session(client, [31; 20], Discovery::TrackerOnly, &[0]);
            for (action, reply) in [("start", 0), ("refuse", 4)] {
                if reply == 4 && !refuse {
                    break;
                }
                let (accepted, _, changes) = trackers.announce(&mut private, reply).await;
                run.push(json!({"action":action,"args":[],"state":{"contacted":trackers.drain(),"accepted":accepted,"changes":changes}}));
            }
            private.stop(0, 0, None).await;
            run.push(json!({"action":"stop","args":[],"state":{"contacted":trackers.drain()}}));
        }
        for same in [true, false, true] {
            let db = OwnDb::connect(&file).await?;
            let client = Arc::new(TrackerClient::new().with_retry_storage(Some(db)));
            let hash = if same { [31; 20] } else { [32; 20] };
            let mut private = trackers.session(client, hash, Discovery::TrackerOnly, &[0, 1]);
            let (accepted, _, changes) = trackers.announce(&mut private, 0).await;
            run.push(json!({"action":"restart","args":[same],"state":{"contacted":trackers.drain(),"accepted":accepted,"changes":changes}}));
        }
        conformance::trace_model("bep_0031_private", 31, run);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn accept_spec_and_php_minutes_without_extending_invalid_hints() {
    use super::{RetryAt, TrackerFailure};
    use tokio::time::Instant;
    for minutes in [1, 5, 60, 1440, 65535] {
        let text = minutes.to_string();
        for retry in [format!("i{minutes}e"), format!("{}:{text}", text.len())] {
            let body = format!("d14:failure reason10:Overloaded8:retry in{retry}e");
            let failure = TrackerFailure::from_body(body.as_bytes()).unwrap();
            assert_eq!(
                failure.0,
                RetryAt::At(Instant::now() + Duration::from_secs(minutes * 60))
            );
        }
    }
    for retry in [
        "i0e",
        "i-4e",
        "i01e",
        "0:",
        "1:0",
        "2:+5",
        "2: 5",
        "3:1.0",
        "5:NEVER",
        "le",
        "i9223372036854775807e",
        "20:18446744073709551615",
        "5:never8:retry in5:never",
    ] {
        let body = format!("d14:failure reason10:Overloaded8:retry in{retry}e");
        assert!(
            TrackerFailure::from_body(body.as_bytes()).is_none(),
            "{retry}"
        );
    }
    for body in [
        "d15:warning message4:busy8:retry in5:nevere",
        "d14:failure reasoni4e8:retry in5:nevere",
        "d14:failure reason4:busy8:retry in5:neveree",
        "d14:failure reason4:busy8:retry in5:never1:a0:1:a0:e",
    ] {
        assert!(
            TrackerFailure::from_body(body.as_bytes()).is_none(),
            "{body}"
        );
    }
}

#[tokio::test]
async fn concurrent_refusals_keep_the_strongest_limit_for_just_this_query() -> anyhow::Result<()> {
    use super::{RetryAt, RetryPolicy};
    use crate::db::own::OwnDb;
    let db = OwnDb::connect_in_memory().await?;
    let policy = RetryPolicy::new(Some(db.clone()));
    let url = "https://tracker.invalid:443/path?passkey=secret#skip";
    let query = policy.announce(url, [1; 20]);
    let short = RetryAt::after(60);
    let long = RetryAt::after(120);
    tokio::join!(query.defer(long), query.defer(short));
    assert_eq!(query.deferred().await, Some(long));
    tokio::join!(
        query.defer(RetryAt::Never),
        query.defer(short),
        query.defer(RetryAt::Never)
    );
    assert_eq!(query.deferred().await, Some(RetryAt::Never));
    assert!(!query.marker().contains("secret"));
    assert_eq!(db.get_setting(&query.marker()).await?.as_deref(), Some("1"));
    let policy = RetryPolicy::new(Some(db));
    assert_eq!(
        policy
            .announce("https://TRACKER.invalid/path?passkey=secret", [1; 20])
            .deferred()
            .await,
        Some(RetryAt::Never)
    );
    assert_eq!(
        policy
            .announce("https://tracker.invalid/path?passkey=other", [1; 20])
            .deferred()
            .await,
        None
    );
    assert_eq!(policy.announce(url, [2; 20]).deferred().await, None);
    assert_eq!(policy.scrape(url, &[[1; 20]]).deferred().await, None);
    Ok(())
}

#[tokio::test]
async fn a_static_http_failure_suppresses_the_same_scrape_set_in_any_order() -> anyhow::Result<()> {
    use super::TrackerFailure;
    use crate::bep::bep_0003::http::TrackerBody;
    let trackers = Trackers::listen().await;
    trackers.reply.store(4, Ordering::SeqCst);
    let client = TrackerClient::new();
    let url = format!("{}/0", trackers.base);
    for hashes in [vec![[1; 20], [2; 20]], vec![[2; 20], [1; 20], [1; 20]]] {
        let error = client
            .scrape_query(&url, &hashes)
            .send(async { reqwest::get(&url).await?.tracker_body().await })
            .await
            .unwrap_err();
        assert!(error.is::<TrackerFailure>());
        assert!(!error.to_string().contains(&url));
    }
    assert_eq!(trackers.drain(), [0]);
    assert_eq!(client.scrape_query(&url, &[[2; 20]]).deferred().await, None);
    Ok(())
}
