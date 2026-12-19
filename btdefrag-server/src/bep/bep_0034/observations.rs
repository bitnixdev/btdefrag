//! Probe real HTTP and UDP endpoints. TXT input is injected for localhost
//! only. Its reserved DNS name never resolves externally in the test.
use crate::{
    bep::{
        bep_0012::AnnounceList,
        bep_0027::{Discovery, TrackerRegistry},
        conformance,
    },
    tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession},
};
use anyhow::{Result, ensure};
use axum::{Router, routing::get};
use futures::StreamExt;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, UdpSocket},
    task::JoinSet,
    time::timeout,
};

#[derive(Default)]
struct Trackers {
    calls: Arc<Mutex<Vec<u8>>>,
    refuse: Arc<AtomicBool>,
    servers: JoinSet<()>,
}

impl Trackers {
    async fn http(&mut self, index: u8) -> Result<u16> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let calls = self.calls.clone();
        let refuse = self.refuse.clone();
        let app = Router::new().route(
            "/announce",
            get(move || {
                calls.lock().unwrap().push(index);
                let fail = index == 1 && refuse.load(Ordering::SeqCst);
                async move {
                    if fail {
                        "d14:failure reason4:busy8:retry in5:nevere"
                    } else {
                        "d8:intervali300e5:peers0:e"
                    }
                }
            }),
        );
        self.servers
            .spawn(async move { axum::serve(listener, app).await.unwrap() });
        Ok(port)
    }
    async fn udp(&mut self) -> Result<u16> {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let port = socket.local_addr()?.port();
        let calls = self.calls.clone();
        self.servers.spawn(async move {
            let mut bytes = [0; 2048];
            loop {
                let (n, source) = socket.recv_from(&mut bytes).await.unwrap();
                let mut reply = bytes[8..16].to_vec();
                match u32::from_be_bytes(bytes[8..12].try_into().unwrap()) {
                    0 => reply.extend(18u64.to_be_bytes()),
                    1 => {
                        assert_eq!(&bytes[98..n], b"\x02\x09/announce");
                        calls.lock().unwrap().push(2);
                        reply.extend(300u32.to_be_bytes());
                        reply.extend([0; 8]);
                    }
                    _ => panic!("unexpected UDP operation"),
                }
                socket.send_to(&reply, source).await.unwrap();
            }
        });
        Ok(port)
    }
    async fn observe(
        &self,
        session: &mut TrackerSession,
        event: AnnounceEvent,
        refuse: bool,
    ) -> Result<Vec<u8>> {
        self.refuse.store(refuse, Ordering::SeqCst);
        let responses = timeout(
            Duration::from_secs(3),
            session.announce(event, 0, 0).collect::<Vec<_>>(),
        )
        .await?;
        ensure!(
            responses
                .iter()
                .filter(|r| matches!(r, Announcement::Response { .. }))
                .count()
                == 1,
            "unexpected tracker result"
        );
        Ok(std::mem::take(&mut *self.calls.lock().unwrap()))
    }
    async fn rounds(&mut self) -> Result<Vec<Value>> {
        let original = self.http(0).await?;
        let first = self.http(1).await?;
        let backup = self.http(3).await?;
        let udp = self.udp().await?;
        let records = [
            "bittorrent TCP:81".to_owned(),
            "BITTORRENT".to_owned(),
            "BITTORRENT DENY ALL".to_owned(),
            format!("BITTORRENT UDP:{udp} TCP:{original}"),
            format!("BITTORRENT TCP:{first}"),
            format!("BITTORRENT UDP:{udp} TCP:{first}"),
            format!("BITTORRENT TCP:{first} FUTURE TCP:{first} UDP:{udp}"),
            format!("BITTORRENT UDP:{udp}"),
            "BITTORRENT tcp:1 TCP:0 TCP:+10 UDP:65536".to_owned(),
        ];
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut out = vec![json!({"state":{"calls":self.calls.lock().unwrap().clone()}})];
        for (txt, record) in records.into_iter().enumerate() {
            for scope in 0..=2 {
                let access = if scope == 1 {
                    Discovery::TrackerOnly
                } else {
                    Discovery::Public
                };
                let suffix = if scope == 2 { "?passkey=secret" } else { "" };
                let origin = format!("http://localhost:{original}/announce{suffix}");
                let entries = vec![
                    vec![origin.clone()],
                    vec![format!("http://127.0.0.1:{backup}/announce")],
                ];
                let client =
                    TrackerClient::for_listener(&listener, &[])?.with_loopback_txt(&record);
                let mut session = TrackerSession::new(
                    Arc::new(client),
                    AnnounceList::from_tiers_unshuffled(entries),
                    TrackerRegistry::default().participate([9; 20], access),
                    [9; 20],
                    [8; 20],
                    std::num::NonZeroU16::new(6881),
                    3,
                );
                out.push(json!({"action":"configure","args":[txt,scope],"state":{"private":!access.allows_exchange(),"protected":origin.contains('?')}}));
                for (event, refuse) in
                    [(AnnounceEvent::Started, true), (AnnounceEvent::None, false)]
                {
                    let calls = self.observe(&mut session, event, refuse).await?;
                    out.push(json!({"action":"announce","args":[refuse],"state":{"calls":calls}}));
                }
                let calls = self
                    .observe(&mut session, AnnounceEvent::Stopped, false)
                    .await?;
                out.push(json!({"action":"stop","args":[],"state":{"calls":calls}}));
            }
        }
        Ok(out)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0034() -> Result<()> {
    conformance::trace(34, Trackers::default().rounds().await?);
    Ok(())
}

use super::{Endpoint, TrackerPreferences};
use url::Url;

#[test]
fn all_nonzero_ports_are_unambiguous() {
    for p in 1..=u16::MAX {
        let tcp = format!("TCP:{p}");
        let udp = format!("UDP:{p}");
        assert!(matches!(Endpoint::try_from(tcp.as_bytes()),Ok(Endpoint::Tcp(n)) if n.get()==p));
        assert!(matches!(Endpoint::try_from(udp.as_bytes()),Ok(Endpoint::Udp(n)) if n.get()==p));
    }
    for word in [
        b"UDP:65536".as_slice(),
        b"TCP:",
        b"tcp:80",
        b"UDP:0",
        b"TCP:+1",
        b"TCP:1\xff",
        b"TCP:1:2",
        b"tcp:65535",
    ] {
        assert!(Endpoint::try_from(word).is_err())
    }
}

#[test]
fn only_safe_paths_change_their_endpoint() {
    let routes = |input: &str, txt: &[&str], private: bool| {
        TrackerPreferences::records(txt.iter().map(|s| s.as_bytes().to_vec())).routes(
            input,
            &Url::parse(input).unwrap(),
            private,
        )
    };
    let both = ["BITTORRENT UDP:1337 TCP:8080"];
    let plain = "http://tracker.net/announce";
    let secure = "https://tracker.net/announce";
    assert_eq!(
        routes(plain, &both, false),
        [
            "udp://tracker.net:1337/announce",
            "http://tracker.net:8080/announce"
        ]
    );
    assert_eq!(
        routes(secure, &both, false),
        ["https://tracker.net:8080/announce"]
    );
    assert_eq!(
        routes("udp://tracker.net:80", &["BITTORRENT TCP:80"], false),
        [plain]
    );
    assert_eq!(routes(secure, &["BITTORRENT TCP:443"], true), [secure]);
    assert_eq!(
        routes(plain, &["v=spf1 -all", "BITTORRENT TCP:80 TCP:8080"], false),
        [plain]
    );
    assert_eq!(
        routes(plain, &["IDENTITY BITTORRENT", "BITTORRENT2 UDP:33"], false),
        [plain]
    );
    assert_eq!(
        routes(
            secure,
            &["BITTORRENT UDP:8000 TCP:6000", "BITTORRENT TCP:6000"],
            false
        ),
        ["https://tracker.net:6000/announce"]
    );
    assert!(routes(plain, &[both[0], "BITTORRENT"], false).is_empty());
    assert!(routes(plain, &both, true).is_empty());
    assert!(routes(secure, &["BITTORRENT UDP:443"], false).is_empty());
    for input in [
        "http://user:secret@tracker.net/announce",
        "https://tracker.net/token/announce",
        "udp://tracker.net:80/announce?key=secret",
        "http://tracker.net/a",
    ] {
        assert!(routes(input, &both, false).is_empty());
        assert_eq!(
            routes(input, &["BITTORRENT TCP:80 TCP:443 UDP:80"], true),
            [input]
        );
    }
    let ports = ["BITTORRENT TCP:1 TCP:2 TCP:3 TCP:4 TCP:5 TCP:6 TCP:7 TCP:8 TCP:9 TCP:10"];
    assert_eq!(routes(plain, &ports, false).len(), 8);
    let listed_late = "http://tracker.net:10/announce";
    assert_eq!(routes(listed_late, &ports, false), [listed_late]);
}

#[tokio::test]
async fn txt_uses_an_absolute_name_and_reassembles_chunks() -> Result<()> {
    use hickory_resolver::{
        TokioResolver,
        config::{NameServerConfig, ResolverConfig},
        name_server::TokioConnectionProvider,
        proto::{
            op::{Message, MessageType},
            rr::{RData, Record, RecordType, rdata::TXT},
            xfer::Protocol,
        },
    };
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let mut config = ResolverConfig::new();
    config.add_name_server(NameServerConfig::new(socket.local_addr()?, Protocol::Udp));
    let dns =
        TokioResolver::builder_with_config(config, TokioConnectionProvider::default()).build();
    let input = "http://tracker.example.org/announce";
    let url = Url::parse(input)?;
    let answer = async {
        let mut buf = [0; 1500];
        let (n, addr) = socket.recv_from(&mut buf).await?;
        let query = Message::from_vec(&buf[..n])?;
        let q = &query.queries()[0];
        assert_eq!(q.name().to_string(), "tracker.example.org.");
        assert_eq!(q.query_type(), RecordType::TXT);
        let mut response = Message::new();
        response
            .set_id(query.id())
            .set_message_type(MessageType::Response)
            .add_query(q.clone());
        for parts in [
            vec!["other text".to_owned()],
            vec![
                "BITTOR".to_owned(),
                "RENT TCP:84".to_owned(),
                "43".to_owned(),
            ],
        ] {
            response.add_answer(Record::from_rdata(
                q.name().clone(),
                300,
                RData::TXT(TXT::new(parts)),
            ));
        }
        socket.send_to(&response.to_vec()?, addr).await?;
        Ok::<_, anyhow::Error>(())
    };
    let (preferences, reply) = timeout(Duration::from_secs(3), async {
        tokio::join!(TrackerPreferences::lookup(Some(&dns), &url), answer)
    })
    .await?;
    reply?;
    assert_eq!(
        preferences.routes(input, &url, false),
        ["http://tracker.example.org:8443/announce"]
    );
    // A second lookup succeeds from the same resolver cache with no server.
    drop(socket);
    let cached = timeout(
        Duration::from_millis(500),
        TrackerPreferences::lookup(Some(&dns), &url),
    )
    .await?;
    assert_eq!(
        cached.routes(input, &url, false),
        ["http://tracker.example.org:8443/announce"]
    );
    Ok(())
}

#[tokio::test]
async fn corrected_scrape_obeys_retry_policy_and_explicit_denial() -> Result<()> {
    use crate::bep::bep_0048::Scrape;
    use std::sync::atomic::AtomicUsize;
    let original = TcpListener::bind("127.0.0.1:0").await?;
    let repair = TcpListener::bind("127.0.0.1:0").await?;
    let port = repair.local_addr()?.port();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let app = Router::new().route(
        "/scrape",
        get(move || {
            count.fetch_add(1, Ordering::SeqCst);
            async { "d14:failure reason4:busy8:retry in5:nevere" }
        }),
    );
    let mut servers = JoinSet::new();
    servers.spawn(async move { axum::serve(repair, app).await.unwrap() });
    let mut client = TrackerClient::for_listener(&original, &[])?;
    let uri = format!("udp://localhost:{}", original.local_addr()?.port());
    for (txt, hash) in [
        ("BITTORRENT".to_owned(), 0),
        (format!("BITTORRENT TCP:{port}"), 1),
        (format!("BITTORRENT TCP:{port}"), 1),
        (format!("BITTORRENT TCP:{port}"), 2),
    ] {
        client = client.with_loopback_txt(&txt);
        let request = Scrape::try_from((uri.as_str(), [hex::encode([hash; 20])].as_slice()))?;
        assert!(
            timeout(Duration::from_secs(2), client.scrape(request))
                .await?
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), hash as usize);
    }
    Ok(())
}

#[tokio::test]
async fn public_redirects_cannot_bypass_a_port_restriction() -> Result<()> {
    let mut trackers = Trackers::default();
    let hidden = trackers.http(0).await?;
    let backup = trackers.http(3).await?;
    let tracker = TcpListener::bind("127.0.0.1:0").await?;
    let port = tracker.local_addr()?.port();
    let client = TrackerClient::for_listener(&tracker, &[])?
        .with_loopback_txt(&format!("BITTORRENT TCP:{port}"));
    let app = Router::new().route(
        "/announce",
        get(move || async move {
            axum::response::Redirect::temporary(&format!("http://localhost:{hidden}/announce"))
        }),
    );
    trackers
        .servers
        .spawn(async move { axum::serve(tracker, app).await.unwrap() });
    let entries = vec![
        vec![format!("http://localhost:{port}/announce")],
        vec![format!("http://127.0.0.1:{backup}/announce")],
    ];
    let mut session = TrackerSession::new(
        Arc::new(client),
        AnnounceList::from_tiers_unshuffled(entries),
        TrackerRegistry::default().participate([9; 20], Discovery::Public),
        [9; 20],
        [8; 20],
        std::num::NonZeroU16::new(6881),
        3,
    );
    assert_eq!(
        trackers
            .observe(&mut session, AnnounceEvent::Started, false)
            .await?,
        [3]
    );
    Ok(())
}
