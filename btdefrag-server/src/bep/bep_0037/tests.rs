//! Terminate SOCKS5 locally. Separate loopback sockets catch a direct
//! connection, including a retry after CONNECT fails.
mod web;
use super::AnonymousProxy;
use crate::{
    bep::{
        bep_0003::{
            handshake::Handshake,
            messages::{PeerCodec, PeerMessage},
        },
        bep_0009::UtMetadataMessage,
        bep_0010::{ExtensionMessage, LocalExtensionMap, UT_METADATA_ID},
        bep_0027::Discovery,
        bep_0048::Scrape,
    },
    db::own::OwnDb,
    swarm::{
        downloads::Downloads, inbound::SwarmRoutes, network::SwarmIdentity,
        outbound::OutboundHandshake,
    },
    tracker::TrackerClient,
};
use anyhow::{Context, Result, bail, ensure};
use futures::{FutureExt, SinkExt, StreamExt};
use serde_bencode::value::Value::Dict;
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UdpSocket},
    time::timeout,
};
use tokio_util::codec::Framed;

const LOCAL: [u8; 20] = *b"-BD0010-0123456789ab";
const PEER: [u8; 20] = *b"abcdefghijklmnopqrst";
const WAIT: Duration = Duration::from_secs(6);

pub(crate) struct Tunnel {
    socket: TcpStream,
    hostname: bool,
    port: u16,
}

impl Tunnel {
    pub(crate) fn named(self) -> Result<(TcpStream, u16)> {
        ensure!(self.hostname);
        Ok((self.socket, self.port))
    }

    pub(crate) async fn accept(listener: &TcpListener, accept: bool) -> Result<Self> {
        let (mut socket, _) = listener.accept().await?;
        let mut greeting = [0; 3];
        socket.read_exact(&mut greeting).await?;
        ensure!(greeting == [5, 1, 0]);
        socket.write_all(&[5, 0]).await?;
        let mut header = [0; 4];
        socket.read_exact(&mut header).await?;
        ensure!(header[..3] == [5, 1, 0]);
        let host = match header[3] {
            1 => b"\x7f\x00\x00\x01".as_slice(),
            3 => {
                ensure!(socket.read_u8().await? == 9);
                b"localhost"
            }
            4 => b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
            _ => bail!("unsupported SOCKS address"),
        };
        let mut bytes = vec![0; host.len()];
        socket.read_exact(&mut bytes).await?;
        ensure!(bytes == host);
        let port = socket.read_u16().await?;
        socket
            .write_all(&[5, if accept { 0 } else { 5 }, 0, 1, 127, 0, 0, 1, 0, 0])
            .await?;
        Ok(Self {
            socket,
            hostname: header[3] == 3,
            port,
        })
    }

    async fn http(mut self, body: &[u8], ids: &mut HashSet<Vec<u8>>) -> Result<Value> {
        let mut lines = BufReader::new(&mut self.socket).lines();
        let line = lines.next_line().await?.context("missing HTTP request")?;
        let path = line
            .split_whitespace()
            .nth(1)
            .context("missing GET target")?;
        let url = url::Url::parse(&format!("http://localhost{path}"))?;
        let scrape = url.path() == "/scrape";
        ensure!(scrape || url.path() == "/announce");
        let mut fingerprint = false;
        while let Some(header) = lines.next_line().await? {
            if header.is_empty() {
                break;
            }
            let key = header.split(':').next().unwrap().to_ascii_lowercase();
            fingerprint |= matches!(
                key.as_str(),
                "user-agent" | "referer" | "forwarded" | "x-forwarded-for"
            );
        }
        let address = url.query_pairs().any(|(key, value)| {
            matches!(key.as_ref(), "ip" | "ipv4" | "ipv6") || (key == "port" && value != "0")
        });
        let mut reused = false;
        if !scrape {
            let encoded = path
                .split("peer_id=")
                .nth(1)
                .context("no peer ID")?
                .split('&')
                .next()
                .unwrap();
            let mut id = Vec::new();
            let mut bytes = encoded.bytes();
            while let Some(byte) = bytes.next() {
                if byte == b'%' {
                    id.push(hex::decode([bytes.next().unwrap(), bytes.next().unwrap()])?[0]);
                } else {
                    id.push(byte);
                }
            }
            ensure!(id.len() == 20);
            fingerprint |= id.starts_with(b"-BD0010-");
            if path.contains("event=started") {
                reused = !ids.insert(id);
            } else {
                ensure!(ids.contains(&id), "tracker ID changed within session");
            }
        }
        self.socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        self.socket.write_all(body).await?;
        Ok(
            json!({"action":"attempt","args":[u8::from(scrape),2,true],"state":{
            "proxy":self.socket.peer_addr().is_ok(),"hostname":self.hostname,"payload":line.starts_with("GET "),
            "fingerprint":fingerprint,"address":address,"reused":reused}}),
        )
    }
}

struct Swarm {
    proxy: TcpListener,
    tracker: TcpListener,
    peer: TcpListener,
    udp: UdpSocket,
    info: Vec<u8>,
    hash: [u8; 20],
}

impl Swarm {
    async fn local() -> Result<Self> {
        let info = [
            b"d6:lengthi1e4:name1:a12:piece lengthi16384e6:pieces20:".as_slice(),
            &Sha1::digest(b"a"),
            b"e",
        ]
        .concat();
        Ok(Self {
            proxy: TcpListener::bind("127.0.0.1:0").await?,
            tracker: TcpListener::bind("127.0.0.1:0").await?,
            peer: TcpListener::bind("127.0.0.1:0").await?,
            udp: UdpSocket::bind("127.0.0.1:0").await?,
            hash: Sha1::digest(&info).into(),
            info,
        })
    }

    fn proxy(&self) -> AnonymousProxy {
        AnonymousProxy(self.proxy.local_addr().unwrap())
    }

    fn direct(&self) -> bool {
        self.peer.accept().now_or_never().is_some()
            || self.tracker.accept().now_or_never().is_some()
            || self.udp.try_recv(&mut [0; 32]).is_ok()
    }

    async fn peer(
        &self,
        mut stream: TcpStream,
        data: bool,
        ids: &mut HashSet<Vec<u8>>,
    ) -> Result<Value> {
        let mut handshake = [0; 68];
        stream.read_exact(&mut handshake).await?;
        ensure!(handshake[28..48] == self.hash);
        let reused = !ids.insert(handshake[48..].to_vec());
        let mut fingerprint = handshake[48..].starts_with(b"-BD0010-");
        let mut discovery = handshake[27] & 1 != 0;
        Handshake::new(self.hash, PEER).write(&mut stream).await?;
        let mut wire = Framed::new(stream, PeerCodec::default());
        if data {
            wire.send(PeerMessage::HaveAll).await?;
            wire.send(PeerMessage::Unchoke).await?;
        } else {
            let offer = format!(
                "d1:md11:ut_metadatai73ee13:metadata_sizei{}ee",
                self.info.len()
            );
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: offer.into_bytes(),
            })
            .await?;
        }
        let mut address = false;
        let mut offered = false;
        while let Some(frame) = wire.next().await {
            match frame? {
                PeerMessage::Extended { ext_id: 0, payload } => {
                    let Dict(fields) = serde_bencode::from_bytes(&payload)? else {
                        bail!("invalid extension dictionary")
                    };
                    let Some(Dict(map)) = fields.get(b"m".as_slice()) else {
                        bail!("missing m")
                    };
                    fingerprint |= fields.contains_key(b"v".as_slice());
                    address |= ["p", "ipv4", "ipv6", "yourip"]
                        .iter()
                        .any(|key| fields.contains_key(key.as_bytes()));
                    discovery |= ["ut_pex", "ut_holepunch"]
                        .iter()
                        .any(|key| map.contains_key(key.as_bytes()));
                    offered = map.contains_key(b"ut_metadata".as_slice());
                }
                PeerMessage::Port { .. } => discovery = true,
                PeerMessage::Extended {
                    ext_id: 73,
                    payload,
                } if !data => {
                    ensure!(
                        UtMetadataMessage::decode(&payload)?
                            == UtMetadataMessage::Request { piece: 0 }
                    );
                    wire.send(PeerMessage::Extended {
                        ext_id: UT_METADATA_ID,
                        payload: UtMetadataMessage::Data {
                            piece: 0,
                            total_size: self.info.len() as u64,
                            data: self.info.clone(),
                        }
                        .encode(),
                    })
                    .await?;
                    break;
                }
                PeerMessage::Request {
                    index: 0,
                    begin: 0,
                    length: 1,
                } if data => {
                    wire.send(PeerMessage::Piece {
                        index: 0,
                        begin: 0,
                        data: b"a".to_vec(),
                    })
                    .await?;
                    break;
                }
                _ => {}
            }
        }
        ensure!(offered, "missing metadata offer");
        Ok(
            json!({"address":address,"fingerprint":fingerprint,"discovery":discovery,"reused":reused,
            "payload":handshake[0]==19}),
        )
    }

    async fn through_proxy(&self) -> Result<Vec<Value>> {
        let proxy = self.proxy();
        let routes = SwarmRoutes::anonymous(proxy);
        let network = routes.network(SwarmIdentity::new(self.hash, Discovery::Public));
        let client = Arc::new(TrackerClient::anonymous(proxy)?.with_cache_discovery(true));
        let mut run = vec![json!({"state":{"anonymous":client.anonymous_mode(),
            "discovery":network.allows_exchange() || network.supports_utp() || network.utp_addr().is_some()}})];
        let mut ids = HashSet::new();
        for _ in 0..2 {
            let direct =
                SwarmRoutes::default().network(SwarmIdentity::new(self.hash, Discovery::Public));
            let dial = async {
                let mut socket = TcpStream::connect(self.peer.local_addr()?).await?;
                direct.offer(LOCAL).write(&mut socket).await?;
                let reply = Handshake::read(&mut socket).await?;
                ensure!(reply.identifies(&self.hash));
                let mut wire = Framed::new(socket, PeerCodec::default());
                wire.send(direct.extensions(LocalExtensionMap::default()).offer(
                    self.peer.local_addr()?.ip(),
                    Some(6881),
                    None,
                    false,
                ))
                .await?;
                wire.send(PeerMessage::Request {
                    index: 0,
                    begin: 0,
                    length: 1,
                })
                .await?;
                while let Some(frame) = wire.next().await {
                    if matches!(frame?, PeerMessage::Piece { .. }) {
                        break;
                    }
                }
                Ok::<_, anyhow::Error>(())
            };
            let inspect = async { self.peer(self.peer.accept().await?.0, true, &mut ids).await };
            let (_, mut state) = tokio::try_join!(dial, inspect)?;
            state["direct"] = json!(direct.allows_exchange());
            run.push(json!({"action":"reference_peer","args":[],"state":state}));
        }
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("catalog.sqlite")).await?;
        let mut coordinator = Downloads::new(
            db,
            client.clone(),
            routes,
            LOCAL,
            std::num::NonZeroU16::new(6881),
        );
        let hint = format!(
            "magnet:?xt=urn:btih:{}&x.pe=localhost:{}",
            hex::encode(self.hash),
            self.peer.local_addr()?.port()
        );
        let resolver = coordinator.sources();
        ensure!(resolver.select(&hint).await.is_err());
        run.push(self.blocked(5, 2));
        for url in [
            format!("udp://{}", self.udp.local_addr()?),
            format!(
                "http://{}/announce?%69Pv4=127.0.0.1",
                self.tracker.local_addr()?
            ),
        ] {
            let result = client
                .scrape(Scrape::try_from((
                    url.as_str(),
                    &[hex::encode(self.hash)][..],
                ))?)
                .await;
            ensure!(result.is_err());
            run.push(self.blocked(if url.starts_with("udp") { 4 } else { 6 }, 2));
        }
        let tracker = format!(
            "http://localhost:{}/announce",
            self.tracker.local_addr()?.port()
        );
        let query = Scrape::try_from((tracker.as_str(), &[hex::encode(self.hash)][..]))?;
        let scrape = async {
            let tunnel = Tunnel::accept(&self.proxy, true).await?;
            ensure!(tunnel.port == self.tracker.local_addr()?.port());
            tunnel.http(b"d5:filesdee", &mut ids).await
        };
        let (_, observed) = tokio::try_join!(client.scrape(query), scrape)?;
        run.push(observed);
        let magnet = format!("{hint}&tr={tracker}");
        let download = async {
            let link = resolver.select(&magnet).await?;
            link.start(&mut coordinator, dir.path()).await?;
            while std::fs::read(dir.path().join("0-a")).ok().as_deref() != Some(b"a") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        };
        let body = format!(
            "d8:intervali60e5:peersld2:ip9:localhost7:peer id20:abcdefghijklmnopqrst4:porti{}eeee",
            self.peer.local_addr()?.port()
        );
        let mut sent = 0;
        let serve = async {
            loop {
                let tunnel = Tunnel::accept(&self.proxy, true).await?;
                if tunnel.port == self.tracker.local_addr()?.port() {
                    run.push(tunnel.http(body.as_bytes(), &mut ids).await?);
                } else {
                    ensure!(tunnel.port == self.peer.local_addr()?.port());
                    let data = sent > 0;
                    let mut state = self.peer(tunnel.socket, data, &mut ids).await?;
                    state["hostname"] = json!(tunnel.hostname);
                    state["direct"] = json!(self.direct());
                    run.push(json!({"action":"attempt","args":[if data {2} else {3},2,true],"state":state}));
                    sent += 1;
                }
            }
        };
        tokio::select! { result = download=>result?, error = serve=>return error }
        ensure!(sent == 2 && !self.direct());
        Ok(run)
    }

    fn blocked(&self, op: u8, reply: u8) -> Value {
        json!({"action":"attempt","args":[op,reply,false],"state":{
            "proxy":self.proxy.accept().now_or_never().is_some(),"direct":self.direct()}})
    }
}

impl Swarm {
    async fn failures(&self) -> Result<Vec<Value>> {
        let mut run = Vec::new();
        let proxy = self.proxy();
        let network =
            SwarmRoutes::anonymous(proxy).network(SwarmIdentity::new(self.hash, Discovery::Public));
        let dialer = OutboundHandshake::new(LOCAL, network);
        for dest in [self.peer.local_addr()?, "[::1]:6881".parse()?] {
            let refuse = async {
                let mut tunnel = Tunnel::accept(&self.proxy, false).await?;
                ensure!(tunnel.port == dest.port());
                let mut prefix = [0; 1];
                let sent = tunnel.socket.read(&mut prefix).await? > 0;
                Ok::<_, anyhow::Error>(json!({"action":"attempt","args":[2,1,false],"state":{
                    "proxy":tunnel.socket.peer_addr().is_ok(),"hostname":tunnel.hostname,"payload":sent,"direct":self.direct()}}))
            };
            let (result, observed) = tokio::join!(dialer.connect(dest, WAIT), refuse);
            ensure!(result.is_err());
            run.push(observed?);
        }
        let closed = TcpListener::bind("127.0.0.1:0").await?;
        let absent = AnonymousProxy(closed.local_addr()?);
        drop(closed);
        let routes = SwarmRoutes::anonymous(absent);
        let dialer = OutboundHandshake::new(
            LOCAL,
            routes.network(SwarmIdentity::new(self.hash, Discovery::Public)),
        );
        ensure!(dialer.connect(self.peer.local_addr()?, WAIT).await.is_err());
        run.push(self.blocked(2, 0));
        let tracker = format!("http://{}/announce", self.tracker.local_addr()?);
        let query = Scrape::try_from((tracker.as_str(), &[hex::encode(self.hash)][..]))?;
        ensure!(
            TrackerClient::anonymous(absent)?
                .scrape(query)
                .await
                .is_err()
        );
        run.push(self.blocked(1, 0));
        let client = TrackerClient::anonymous(proxy)?;
        let tls = async {
            let mut tunnel = Tunnel::accept(&self.proxy, true).await?;
            let prefix = tunnel.socket.read_u16().await?;
            Ok::<_, anyhow::Error>(json!({"action":"attempt","args":[1,2,true],"state":{
                "proxy":tunnel.socket.peer_addr().is_ok(),"hostname":tunnel.hostname,"payload":prefix==0x1603,"direct":self.direct()}}))
        };
        let query =
            Scrape::try_from(("https://localhost/announce", &[hex::encode(self.hash)][..]))?;
        let (result, observed) = tokio::join!(client.scrape(query), tls);
        ensure!(result.is_err());
        run.push(observed?);
        ensure!(!self.direct());
        Ok(run)
    }
}

#[test]
fn only_literal_socks_endpoints() {
    for address in [
        "",
        "localhost:9050",
        "socks5://127.0.0.1:9050",
        "127.0.0.1:0",
        "0.0.0.0:9050",
        "[::]:9050",
        "[::ffff:0.0.0.0]:9050",
        "[::ffff:224.0.0.1]:9050",
        "[fe80::1%2]:9050",
        "255.255.255.255:9050",
    ] {
        assert!(address.parse::<AnonymousProxy>().is_err());
    }
    for address in ["127.0.0.1:9050", "[::1]:9050"] {
        let proxy = address.parse::<AnonymousProxy>().unwrap();
        for key in [
            "ip",
            "IpV4",
            "IPV6",
            "port",
            "Peer_Id",
            "%70eer_id",
            "%6Bey",
        ] {
            assert!(!proxy.permits(
                &url::Url::parse(&format!("https://localhost/announce?token=ok&{key}=x")).unwrap()
            ));
        }
    }
}

async fn proxy_protocol() -> Result<Vec<Value>> {
    let swarm = Swarm::local().await?;
    let mut run = timeout(WAIT, swarm.through_proxy()).await??;
    let failures = Swarm::local().await?;
    run.extend(timeout(WAIT, failures.failures()).await??);
    Ok(run)
}

#[test]
fn proxy_transfers_and_failures() -> Result<()> {
    let run = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(proxy_protocol())?;
    for step in run {
        if step["action"] == "attempt" {
            for field in ["direct", "address", "fingerprint", "discovery", "reused"] {
                ensure!(step["state"][field] != true, "leak in {step}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0037() -> Result<()> {
    crate::bep::conformance::trace(37, proxy_protocol().await?);
    Ok(())
}
