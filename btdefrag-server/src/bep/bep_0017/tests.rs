use super::*;
use crate::bep::conformance;
use axum::{Router, body::Body, http::Uri, routing::get};
use serde_bencode::value::Value;
use serde_json::json;
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU8, Ordering},
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const HASH: [u8; 20] = [
    0, 255, b' ', b'+', b'?', b'#', b'&', b'=', b'%', b'/', b':', b'~', b'-', b'.', b'_', b'a',
    b'B', b'0', b'1', 128,
];
const TARGET: &str =
    "/seed.php?token=a%2Bb&info_hash=%00%FF%20%2B%3F%23%26%3D%25%2F%3A~-._aB01%80&piece=8";

struct Fixture {
    client: Client,
    seed: HttpSeed,
    reply: Arc<AtomicU8>,
    requests: Arc<Mutex<Vec<Uri>>>,
    stop: CancellationToken,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Fixture {
    async fn listen() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = Url::parse(&format!(
            "http://{}/seed.php?token=a%2Bb",
            listener.local_addr()?
        ))?;
        let stop = CancellationToken::new();
        let reply = Arc::new(AtomicU8::new(0));
        let requests = Arc::new(Mutex::new(vec![]));
        let calls = requests.clone();
        let status = reply.clone();
        let shutdown = stop.clone();
        let router = Router::new().route(
            "/seed.php",
            get(move |uri: Uri| {
                let partial = uri.query().unwrap().contains("ranges=");
                calls.lock().unwrap().push(uri);
                let code = status.load(Ordering::Acquire);
                async move {
                    match code {
                        0 => (
                            StatusCode::OK,
                            Body::from(if partial {
                                &b"abe!"[..]
                            } else {
                                &b"ab\x00c\xffde!"[..]
                            }),
                        ),
                        1 => (StatusCode::SERVICE_UNAVAILABLE, Body::from("7\r\n")),
                        2 => (StatusCode::SERVICE_UNAVAILABLE, Body::from("-10")),
                        3 => (StatusCode::PARTIAL_CONTENT, Body::from("12345678")),
                        4 => (StatusCode::OK, Body::from("bad")),
                        5 => (
                            StatusCode::OK,
                            Body::from_stream(futures::stream::iter([
                                Ok::<_, std::io::Error>("12345678"),
                                Ok("9"),
                            ])),
                        ),
                        6 => (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Body::from("18446744073709551615"),
                        ),
                        7 => (StatusCode::SERVICE_UNAVAILABLE, Body::from("1".repeat(129))),
                        _ => (StatusCode::NOT_FOUND, Body::empty()),
                    }
                }
            }),
        );
        tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
                .unwrap();
        });
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            client,
            seed: HttpSeed::new(url),
            stop,
            reply,
            requests,
        })
    }

    fn delay(&self) -> u64 {
        self.seed
            .ready_at()
            .saturating_duration_since(Instant::now())
            .as_secs_f64()
            .ceil() as u64
    }

    async fn request(&self, ranges: bool, reply: u8) -> serde_json::Value {
        self.reply.store(reply, Ordering::Release);
        let seed = self.seed.clone();
        let result = if ranges {
            seed.fetch_ranges(&self.client, HASH, 8, &[0..2, 6..8])
                .await
        } else {
            seed.fetch(&self.client, HASH, 8, 8).await
        };
        if let Ok(data) = &result {
            assert_eq!(
                data,
                if ranges {
                    &b"abe!"[..]
                } else {
                    &b"ab\x00c\xffde!"[..]
                }
            );
        }
        let calls = std::mem::take(&mut *self.requests.lock().unwrap());
        if !calls.is_empty() {
            let suffix = if ranges { "&ranges=0-1,6-7" } else { "" };
            assert_eq!(calls, [format!("{TARGET}{suffix}").parse::<Uri>().unwrap()]);
        }
        json!({"action":"request","args":[ranges,reply],"state":{
            "delay":self.delay(),"contacted":!calls.is_empty(),"delivered":result.map_or(0,|v|v.len())
        }})
    }

    async fn wait(&self, early: bool) -> serde_json::Value {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(self.delay() - u64::from(early))).await;
        tokio::time::resume();
        json!({"action":"wait","args":[early],"state":{
            "delay":self.delay(),"contacted":!self.requests.lock().unwrap().is_empty()
        }})
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0017() -> Result<()> {
    let server = Fixture::listen().await?;
    let mut trace = vec![json!({"state":{"delay":server.delay()}})];
    for (ranges, reply) in [
        (false, 1),
        (true, 0),
        (false, 2),
        (false, 3),
        (true, 0),
        (true, 4),
        (true, 3),
        (false, 1),
        (false, 2),
        (false, 4),
    ] {
        trace.push(server.request(ranges, reply).await);
        if reply != 0 {
            trace.push(server.wait(true).await);
            trace.push(server.request(!ranges, 0).await);
            trace.push(server.wait(false).await);
        }
    }
    conformance::trace(17, trace);
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0017_scope() {
    use Value::{Bytes, Dict, Int, List};
    let a = "https://seed.example/a";
    let b = "http://[::1]:9000/b?pass=q%2Br";
    let entry = |s: &str| Bytes(s.as_bytes().to_vec());
    let mut trace = vec![
        json!({"state":{"seeds":HttpSeeds::from_metainfo(b"de").into_iter().map(|url|url.to_string()).collect::<Vec<_>>()}}),
    ];
    for scope in 0..5 {
        for layout in 0..4 {
            let mut outer = HashMap::new();
            let mut info = HashMap::from([(b"httpseeds".to_vec(), List(vec![entry(a)]))]);
            match scope {
                1 => {
                    info.insert(b"private".to_vec(), Int(1));
                }
                3 => {
                    info.insert(b"private".to_vec(), Int(-1));
                }
                4 => {
                    info.insert(b"root hash".to_vec(), Bytes(HASH.to_vec()));
                }
                _ => {}
            }
            if scope != 2 {
                outer.insert(b"info".to_vec(), Dict(info));
            }
            let seeds = match layout {
                0 => None,
                1 => Some(entry(a)),
                2 => Some(List(vec![
                    entry(a),
                    entry(&format!("{a}#ignored")),
                    entry(b),
                ])),
                _ => Some(List(vec![
                    Int(1),
                    entry("ftp://example.test/"),
                    entry("http://a:b@example.test/"),
                    entry("https://example.test/?%70iece=1"),
                    Bytes(vec![0xff]),
                    entry(b),
                ])),
            };
            if let Some(seeds) = seeds {
                outer.insert(b"httpseeds".to_vec(), seeds);
            }
            let bytes = serde_bencode::to_bytes(&Dict(outer)).unwrap();
            let labels: Vec<_> = HttpSeeds::from_metainfo(&bytes)
                .into_iter()
                .map(|url| match url.as_str() {
                    u if u == a => 0,
                    u if u == b => 1,
                    _ => 2,
                })
                .collect();
            trace.push(json!({"action":"parse","args":[scope,layout],"state":{"seeds":labels}}));
        }
    }
    conformance::trace_model("bep_0017_scope", 17, trace);
}

#[tokio::test]
async fn concurrent_files_honor_one_decline_without_blocking_other_scripts() -> Result<()> {
    let a = Fixture::listen().await?;
    let b = Fixture::listen().await?;
    a.reply.store(1, Ordering::Release);
    let sibling = a.seed.clone();
    let (first, next, other) = tokio::join!(
        a.seed.fetch(&a.client, HASH, 8, 8),
        sibling.fetch(&a.client, HASH, 9, 8),
        b.seed.fetch(&b.client, HASH, 9, 8)
    );
    assert!(first.is_err() && next.is_err());
    assert_eq!(a.requests.lock().unwrap().len(), 1);
    assert_eq!(a.delay(), 7);
    assert_eq!(other?, b"ab\x00c\xffde!");
    Ok(())
}

#[test]
fn accept_unordered_outer_keys_and_cap_both_new_and_restored_scripts() {
    let duplicate = b"d4:infode9:httpseedsle9:httpseedslee";
    assert_eq!(HttpSeeds::from_metainfo(duplicate).into_iter().count(), 0);
    let urls: Vec<_> = (0..1100)
        .map(|n| format!("https://seeds.example/?key={n}"))
        .collect();
    let mut bytes = b"d4:infode9:httpseedslld1:ai42eee".to_vec();
    let long = format!("https://seeds.example/{}", "x".repeat(MAX_URL));
    for url in std::iter::once(&long).chain(&urls) {
        bytes.extend_from_slice(format!("{}:{url}", url.len()).as_bytes());
    }
    bytes.extend_from_slice(b"ee");
    let sources = HttpSeeds::from_metainfo(&bytes)
        .into_iter()
        .collect::<Vec<_>>();
    let restored = HttpSeeds::from_urls(urls).into_iter().collect::<Vec<_>>();
    assert_eq!(sources, restored);
    assert_eq!(sources.len(), 1024);
    assert_eq!(sources.last().unwrap().query(), Some("key=1023"));
}

#[tokio::test]
async fn malformed_replies_and_corrupt_pieces_back_off_without_retaining_passkeys() -> Result<()> {
    for fault in [5, 6, 7, 8] {
        let a = Fixture::listen().await?;
        a.reply.store(fault, Ordering::Release);
        let e = a.seed.fetch(&a.client, HASH, 8, 8).await.unwrap_err();
        assert!(!format!("{e:#}").contains("token"));
        assert_eq!(a.delay(), 30);
    }
    let a = Fixture::listen().await?;
    for seconds in [30, 30, 30, 60, 120] {
        a.seed.fetch(&a.client, HASH, 8, 8).await?;
        a.seed.corrupt();
        assert_eq!(a.delay(), seconds);
        a.wait(false).await;
    }
    a.seed.fetch(&a.client, HASH, 8, 8).await?;
    a.seed.verified();
    a.seed.corrupt();
    assert_eq!(a.delay(), 30);
    Ok(())
}

#[tokio::test]
async fn reject_bad_ranges_before_contact() -> Result<()> {
    let a = Fixture::listen().await?;
    for ranges in [vec![], vec![1..1], vec![0..2, 1..u32::MAX], vec![0..1; 257]] {
        assert!(
            a.seed
                .fetch_ranges(&a.client, HASH, 8, &ranges)
                .await
                .is_err()
        );
    }
    assert_eq!(a.delay(), 0);
    assert!(a.requests.lock().unwrap().is_empty());
    Ok(())
}
