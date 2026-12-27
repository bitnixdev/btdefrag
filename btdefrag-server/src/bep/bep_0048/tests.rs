//! Independent HTTP and UDP loopback trackers. Record the request actually
//! sent, then the rows delivered through the service's public RPC method.
use super::*;
use crate::api::{BtDefragRpc, ServerState};
use btdefrag_proto::btdefrag::{ScrapeRequest, ScrapeResponse, bt_defrag_server::BtDefrag};
use bytes::BufMut;
use serde_json::{Value as Json, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::RwLock,
    time::timeout,
};
use tonic::{Request, Status};

const X: Topic = [b'x'; 20];
const Y: Topic = [0xff; 20];
const WAIT: Duration = Duration::from_secs(4);

#[derive(Default)]
struct Wire {
    route: u8,
    topics: Vec<u8>,
    joining: bool,
}

impl Wire {
    async fn read(stream: &mut TcpStream) -> Result<Self> {
        let mut lines = BufReader::new(stream).lines();
        let line = lines.next_line().await?.context("missing GET")?;
        let mut words = line.split_ascii_whitespace();
        ensure!(words.next() == Some("GET"));
        let (path, query) = words
            .next()
            .context("missing target")?
            .split_once('?')
            .context("missing query")?;
        let route = match path {
            "/scrape" => 1,
            "/announce-key/a%2Fb/scrape.php" => 2,
            _ => bail!("wrong scrape path {path}"),
        };
        let mut wire = Self {
            route,
            ..Default::default()
        };
        let mut fields = query.split('&');
        if route == 2 {
            ensure!(
                fields.next() == Some("token=announce%2Fa+b"),
                "lost passkey"
            );
        }
        for field in fields {
            if let Some(value) = field.strip_prefix("info_hash=") {
                wire.topics.push(if value == "xxxxxxxxxxxxxxxxxxxx" {
                    0
                } else if value == "%FF".repeat(20) {
                    1
                } else {
                    2
                });
            } else {
                wire.joining = true;
            }
        }
        while let Some(header) = lines.next_line().await? {
            if header.is_empty() {
                break;
            }
            let line = header.to_ascii_lowercase();
            ensure!(!line.starts_with("transfer-encoding:"));
            ensure!(!line.starts_with("content-length:") || line == "content-length: 0");
        }
        Ok(wire)
    }
    fn ask(&self, endpoint: u8, selection: u8) -> Json {
        json!({"action":"ask","args":[endpoint,selection],"state":{
            "pending":self.route!=0,"route":self.route,"topics":self.topics,"joining":self.joining
        }})
    }
}

struct Exchange {
    wire: Wire,
    result: Result<ScrapeResponse, Status>,
}
impl Exchange {
    fn observe(&self, answer: u8) -> Result<Json> {
        let mut x = Vec::new();
        let mut y = Vec::new();
        let mut partial = None;
        if let Ok(reply) = &self.result {
            let keys = reply
                .rows
                .iter()
                .map(|row| {
                    if row.info_hash == hex::encode(X) {
                        0
                    } else if row.info_hash == hex::encode(Y) {
                        1
                    } else {
                        2
                    }
                })
                .collect::<Vec<_>>();
            ensure!(keys == self.wire.topics, "wrong result identity or order");
            for (row, key) in reply.rows.iter().zip(keys) {
                let Some(counts) = row.counts.as_ref() else {
                    continue;
                };
                let tuple = vec![counts.complete, counts.downloaded, counts.incomplete];
                if key == 0 {
                    x = tuple;
                    partial = counts.partial_seeds;
                    assert_eq!(partial.map(|p| counts.incomplete - p), counts.downloaders);
                } else {
                    y = tuple;
                }
            }
        }
        Ok(
            json!({"action":"reply","args":[answer],"state":{"accepted":self.result.is_ok(),"x":x,"y":y,"partial":partial}}),
        )
    }
}

struct TrackerFixture {
    http: TcpListener,
    server: BtDefragRpc,
}

impl TrackerFixture {
    async fn bind() -> Result<Self> {
        let state = ServerState {
            scans: (Default::default(), tokio::sync::broadcast::channel(16).0),
            dht: None,
            tracker_client: Arc::new(TrackerClient::new()),
            bitmagnet: None,
            own_db: None,
            file_store: None,
            command_tx: None,
            downloads: None,
        };
        Ok(Self {
            http: TcpListener::bind("127.0.0.1:0").await?,
            server: BtDefragRpc {
                state: Arc::new(RwLock::new(state)),
            },
        })
    }

    fn selection(&self, kind: u8) -> Vec<String> {
        let x = hex::encode(X);
        let y = hex::encode(Y);
        match kind {
            0 => vec![],
            1 => vec![x],
            2 => vec![x, y],
            3 => vec![x, "a".repeat(39)],
            4 => vec![
                x.clone(),
                x.to_uppercase(),
                format!("{y}{}", "aa".repeat(12)),
            ],
            5 => vec![y, x],
            _ => unreachable!(),
        }
    }

    fn body(&self, answer: u8) -> Vec<u8> {
        if answer == 3 {
            return b"d14:failure reason3:bade".to_vec();
        }
        if answer == 12 {
            return b"d5:filesdee".to_vec();
        }
        if answer == 13 {
            return b"d14:failure reason4:stop8:retry in5:nevere".to_vec();
        }
        let mut body = b"d5:filesd".to_vec();
        let mut row = |hash: &[u8], fields: &[u8]| {
            body.extend_from_slice(format!("{}:", hash.len()).as_bytes());
            body.extend_from_slice(hash);
            body.push(b'd');
            body.extend_from_slice(fields);
            body.push(b'e');
        };
        // Unsorted keys and an opaque extension remain interoperable.
        if answer != 1 {
            row(&Y, b"8:completei21e10:downloadedi206e10:incompletei20e");
        }
        let mut fields = b"8:completei11e10:downloadedi13772e".to_vec();
        if answer != 11 {
            fields.extend_from_slice(if answer == 7 {
                b"10:incompletei-1e"
            } else {
                b"10:incompletei19e"
            });
        }
        match answer {
            2 => fields.extend_from_slice(b"11:downloadersi4e"),
            4 => fields.extend_from_slice(b"8:completei11e"),
            6 => fields.extend_from_slice(b"11:downloadersi20e"),
            8 => row(
                &[42; 20],
                b"8:completei33e10:downloadedi12e10:incompletei0e",
            ),
            _ => {}
        }
        row(if answer == 5 { &X[..19] } else { &X }, &fields);
        body.extend_from_slice(b"e4:more1:xe");
        body
    }

    async fn request(
        &self,
        tracker_url: String,
        info_hashes: Vec<String>,
    ) -> Result<ScrapeResponse, Status> {
        self.server
            .scrape(Request::new(ScrapeRequest {
                tracker_url,
                info_hashes,
            }))
            .await
            .map(|r| r.into_inner())
    }

    async fn http(&self, endpoint: u8, selection: u8, answer: u8) -> Result<Exchange> {
        let path = match endpoint {
            0 => "/announce",
            1 => "/announce-key/a%2Fb/announce.php?token=announce%2Fa+b#announce",
            2 => "/invalid?path=announce",
            3 => "/announce?info%5Fhash=old",
            _ => unreachable!(),
        };
        let url = format!("http://{}{path}", self.http.local_addr()?);
        let call = self.request(url, self.selection(selection));
        tokio::pin!(call);
        let received = async {
            let (mut stream, _) = self.http.accept().await?;
            let request = Wire::read(&mut stream).await?;
            Ok::<_, anyhow::Error>((stream, request))
        };
        let (mut socket, wire) = tokio::select! {
            response=&mut call=>return Ok(Exchange{wire:Wire::default(),result:response}),
            received=received=>received?,
        };
        let body = self.body(answer);
        let status = match answer {
            9 => "302 Found\r\nLocation: /scrape",
            13 => "404 Not Found",
            _ => "200 OK",
        };
        let length = if answer == 10 {
            1024 * 1024 + 1
        } else {
            body.len()
        };
        socket
            .write_all(
                format!(
                    "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {length}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await?;
        socket.write_all(&body).await?;
        drop(socket);
        let result = tokio::select! {
            response=&mut call=>response,
            _=self.http.accept()=>bail!("unexpected second request"),
        };
        Ok(Exchange { wire, result })
    }

    async fn udp(&self, selection: u8) -> Result<Exchange> {
        let tracker = UdpSocket::bind("127.0.0.1:0").await?;
        let call = self.request(
            format!("udp://{}/announce?key=true", tracker.local_addr()?),
            self.selection(selection),
        );
        tokio::pin!(call);
        let live = async {
            let mut packet = [0; 256];
            let (len, sender) = tracker.recv_from(&mut packet).await?;
            ensure!(len == 16 && packet[8..12] == [0; 4]);
            tracker
                .send_to(&[&packet[8..16], &45u64.to_be_bytes()].concat(), sender)
                .await?;
            let (len, scraper) = tracker.recv_from(&mut packet).await?;
            ensure!(sender == scraper && len >= 16 && (len - 16) % 20 == 0);
            let mut body = packet[8..16].to_vec();
            let mut wire = Wire {
                route: 3,
                joining: packet[8..12] != 2u32.to_be_bytes(),
                topics: Vec::new(),
            };
            for hash in packet[16..len].chunks_exact(20) {
                wire.topics.push(if hash == X {
                    0
                } else if hash == Y {
                    1
                } else {
                    2
                });
                for number in if hash == X {
                    [11, 13772, 19]
                } else {
                    [21, 206, 20]
                } {
                    body.put_u32(number);
                }
            }
            tracker.send_to(&body, sender).await?;
            Ok::<_, anyhow::Error>(wire)
        };
        let wire = tokio::select! {
            biased;
            captured=live=>captured?,
            response=&mut call=>return Ok(Exchange{wire:Wire::default(),result:response}),
        };
        Ok(Exchange {
            wire,
            result: call.await,
        })
    }
}
#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0048() -> Result<()> {
    let tracker = TrackerFixture::bind().await?;
    let pending = timeout(Duration::from_millis(2), tracker.http.accept())
        .await
        .is_ok();
    let mut trace = vec![json!({"state":{"pending":pending}})];
    for endpoint in 0..=4 {
        for selection in 0..=4 {
            let last = if endpoint <= 1 && matches!(selection, 1 | 2 | 4) {
                12
            } else {
                0
            };
            for answer in 0..=last {
                let exchange = if endpoint == 4 {
                    timeout(WAIT, tracker.udp(selection)).await??
                } else {
                    timeout(WAIT, tracker.http(endpoint, selection, answer)).await??
                };
                trace.push(exchange.wire.ask(endpoint, selection));
                if exchange.wire.route != 0 {
                    trace.push(exchange.observe(answer)?);
                } else {
                    assert!(exchange.result.is_err());
                }
            }
        }
    }
    crate::bep::conformance::trace(48, trace);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0048_retry() -> Result<()> {
    for first in [0, 1] {
        let tracker = TrackerFixture::bind().await?;
        let asked = timeout(Duration::from_millis(2), tracker.http.accept())
            .await
            .is_ok();
        let mut trace = vec![json!({"state":{"asked":asked}})];
        for (order, refuse) in [
            (1, false),
            (first, true),
            (3, false),
            (2, false),
            (0, false),
            (1 - first, true),
            (1, false),
            (0, false),
        ] {
            let selection = [1, 2, 5, 4][order];
            let query = timeout(
                WAIT,
                tracker.http(1, selection, if refuse { 13 } else { 0 }),
            )
            .await??;
            trace.push(json!({"action":"query","args":[order,refuse],"state":{"asked":query.wire.route!=0,"success":query.result.is_ok()}}));
        }
        crate::bep::conformance::trace_model("bep_0048_retry", 48, trace);
    }
    Ok(())
}

#[test]
fn tracker_path_preserves_opaque_passkeys_and_drops_only_the_fragment() -> Result<()> {
    let topics = [hex::encode(X)];
    let request = Scrape::try_from((
        "https://announce.test/announce-token/a%2Fb/announce.php?key=%2B%25#announce",
        &topics[..],
    ))?;
    assert_eq!(
        request.tracker.endpoint()?.as_str(),
        "https://announce.test/announce-token/a%2Fb/scrape.php?key=%2B%25"
    );
    for invalid in [
        "http://announce.test/foo?announce=1",
        "file:///announce",
        "udp://host/announce",
        "http://host:0/announce",
        "https://tracker/announce?%69nfo_hash=x",
    ] {
        assert!(Scrape::try_from((invalid, &topics[..])).is_err());
    }
    assert!(
        request
            .targeting(Url::parse("http://example.com/")?)
            .is_err()
    );
    Ok(())
}

#[test]
fn counters_are_integers_and_a_refusal_wins_even_with_rows() -> Result<()> {
    for invalid in [
        b"d5:filesde14:failure reason4:stope".as_slice(),
        b"d5:filesd20:xxxxxxxxxxxxxxxxxxxxd8:completei1e10:downloadedi1e10:incomplete1:0eee",
        b"d5:filesd20:xxxxxxxxxxxxxxxxxxxxd8:completei1e10:downloadedi1e10:incompletei1e11:downloaders1:0eee",
        b"d5:filesde5:filesdee",
        b"d5:filesd20:xxxxxxxxxxxxxxxxxxxxd8:completei1e10:downloadedi1e10:incompletei2ee20:xxxxxxxxxxxxxxxxxxxxd8:completei1e10:downloadedi1e10:incompletei2eeee",
    ]{assert!(Files::try_from(invalid).is_err());}
    for count in [0, 1, u32::MAX as i64, i64::MAX] {
        let response = format!(
            "d5:filesd20:xxxxxxxxxxxxxxxxxxxxd8:completei0e10:downloadedi{count}e10:incompletei{count}e11:downloadersi0eeee"
        );
        let rows = Files::try_from(response.as_bytes())?;
        assert_eq!(rows.0[&X].partial_seeds, Some(count as u64));
        assert_eq!(rows.0[&X].downloaded, count as u64);
    }
    Ok(())
}

#[tokio::test]
async fn every_octet_survives_http_batching_without_query_delimiters() -> Result<()> {
    let tracker = TrackerFixture::bind().await?;
    let url = format!("http://{}/announce", tracker.http.local_addr()?);
    let topics = (0..=u8::MAX)
        .map(|byte| hex::encode([byte; 20]))
        .collect::<Vec<_>>();
    let read = async {
        for batch in 0..4 {
            let (mut socket, _) = tracker.http.accept().await?;
            let mut lines = BufReader::new(&mut socket).lines();
            let request = lines.next_line().await?.context("missing GET")?;
            while lines
                .next_line()
                .await?
                .is_some_and(|line| !line.is_empty())
            {}
            let query = request
                .strip_prefix("GET /scrape?")
                .unwrap()
                .split_ascii_whitespace()
                .next()
                .unwrap();
            let mut count = 0;
            for value in query.split('&') {
                let encoded = value.strip_prefix("info_hash=").unwrap();
                let mut bytes = encoded.as_bytes().iter().copied();
                let mut topic = Vec::new();
                while let Some(byte) = bytes.next() {
                    if byte == b'%' {
                        topic.extend_from_slice(&hex::decode([
                            bytes.next().unwrap(),
                            bytes.next().unwrap(),
                        ])?);
                    } else {
                        assert!(byte.is_ascii_alphanumeric() || b"-._~".contains(&byte));
                        topic.push(byte);
                    }
                }
                assert_eq!(topic, [(batch * 64 + count) as u8; 20]);
                count += 1;
            }
            assert_eq!(count, 64);
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\nd5:filesdee").await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let (response, result) = timeout(WAIT, async {
        tokio::join!(tracker.request(url, topics.clone()), read)
    })
    .await?;
    result?;
    let report = response?;
    assert!(report.rows.iter().all(|row| row.counts.is_none()));
    assert!(report.rows.into_iter().map(|row| row.info_hash).eq(topics));
    Ok(())
}
