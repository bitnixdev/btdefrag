//! Probe a real KRPC query through the node's token checks, store and encoder.
use super::*;
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use serde_json::{Value as Json, json};

struct Publisher {
    node: DhtNode,
    from: [SocketAddr; 2],
}

impl Publisher {
    async fn open() -> Result<Self> {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let (node, _) = DhtNode::with_socket(socket, CancellationToken::new())?;
        Ok(Self {
            node,
            from: ["192.0.2.123:5000".parse()?, "192.0.2.1:5001".parse()?],
        })
    }

    fn send(
        &mut self,
        host: usize,
        method: &[u8],
        fields: Vec<(&[u8], Value)>,
    ) -> Result<HashMap<Vec<u8>, Value>> {
        let mut args = HashMap::from([
            (b"id".to_vec(), Bytes(vec![host as u8 + 4; 20])),
            (b"info_hash".to_vec(), Bytes(vec![0x44; 20])),
        ]);
        for (name, value) in fields {
            args.insert(name.to_vec(), value);
        }
        let packet = serde_bencode::to_bytes(&Dict(HashMap::from([
            (b"t".to_vec(), Bytes(vec![0x7a])),
            (b"y".to_vec(), Bytes(b"q".to_vec())),
            (b"q".to_vec(), Bytes(method.to_vec())),
            (b"a".to_vec(), Dict(args)),
        ])))?;
        let KrpcMessage::Query {
            transaction_id,
            query,
        } = KrpcMessage::decode(&packet)?
        else {
            unreachable!()
        };
        let source = self.from[host];
        let datagram = self
            .node
            .answer(transaction_id, query, source)
            .encode_for(Some(source))?;
        assert!(datagram.len() <= 1024);
        let Dict(mut response) = serde_bencode::from_bytes(&datagram)? else {
            unreachable!()
        };
        match response.remove(b"r".as_slice()) {
            Some(Dict(reply)) => Ok(reply),
            _ if response.contains_key(b"e".as_slice()) => Ok(HashMap::new()),
            _ => panic!("invalid KRPC response"),
        }
    }

    fn announce(&mut self, port: u16, role: i64, valid: bool) -> Result<()> {
        let host = (port / 2) as usize;
        let reply = self.send(host, b"get_peers", vec![])?;
        let token = if valid {
            reply[b"token".as_slice()].clone()
        } else {
            Bytes(vec![0])
        };
        let mut args: Vec<(&[u8], Value)> =
            vec![(b"token", token), (b"port", Int(i64::from(6000 + port)))];
        if role != 0 {
            args.push((b"seed", Int(role)));
        }
        let accepted = self.send(host, b"announce_peer", args)?;
        assert_eq!(accepted.contains_key(b"id".as_slice()), valid);
        Ok(())
    }

    fn observe(&mut self) -> Result<Json> {
        let full = self.send(0, b"get_peers", vec![(b"scrape", Int(1))])?;
        let ordinary = self.send(0, b"get_peers", vec![(b"noseed", Int(1))])?;
        let ports = |reply: &HashMap<Vec<u8>, Value>| {
            let Some(List(items)) = reply.get(b"values".as_slice()) else {
                return Vec::new();
            };
            items
                .iter()
                .map(|item| {
                    let Bytes(bytes) = item else {
                        panic!("missing peer")
                    };
                    CompactPeerInfo::decode(bytes).unwrap().addr.port() - 6000
                })
                .collect::<Vec<_>>()
        };
        let members = |name: &[u8]| {
            let Some(Bytes(bytes)) = full.get(name) else {
                return Vec::new();
            };
            assert_eq!(bytes.len(), 256);
            // Static SHA-1 bit offsets computed independently for the two addresses above.
            [[173, 375], [1855, 243]]
                .into_iter()
                .enumerate()
                .filter_map(|(i, bits)| {
                    bits.iter()
                        .all(|&b: &usize| bytes[b / 8] & (1u8 << (b % 8)) != 0)
                        .then_some(i)
                })
                .collect::<Vec<_>>()
        };
        Ok(json!({
            "ports":ports(&full),"filtered":ports(&ordinary),"seeds":members(b"BFsd"),"peers":members(b"BFpe"),
            "has_filters":full.contains_key(b"BFsd".as_slice()) && full.contains_key(b"BFpe".as_slice()),
            "ordinary_filters":ordinary.contains_key(b"BFsd".as_slice()) || ordinary.contains_key(b"BFpe".as_slice())
        }))
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0033() -> Result<()> {
    let mut publisher = Publisher::open().await?;
    let mut trace = vec![json!({"state":publisher.observe()?})];
    for port in 0..4 {
        for role in 0..3 {
            for valid in [false, true] {
                for p in [port, port ^ 2, port ^ 1] {
                    publisher.announce(p, role, valid)?;
                    trace.push(json!({"action":"announce","args":[p,role,valid],"state":publisher.observe()?}));
                }
            }
        }
        tokio::time::advance(PEER_TTL).await;
        trace.push(json!({"action":"expire","args":[],"state":publisher.observe()?}));
    }
    crate::bep::conformance::trace(33, trace);
    Ok(())
}

use crate::{
    api::{BtDefragRpc, ServerState},
    bep::bep_0052::metainfo::TorrentVersion,
    db::own::OwnDb,
    tracker::TrackerClient,
};
use btdefrag_proto::btdefrag::{
    DhtScrapeRequest, bt_defrag_server::BtDefrag, dht_scrape_response::Source,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::RwLock,
};
use tonic::Request;

/// An isolated loopback network. Only the responding socket gets a route.
/// No bootstrap hosts, external trackers or real torrent data.
struct Loopback {
    remote: UdpSocket,
    handle: DhtHandle,
    id: NodeId,
    cancel: CancellationToken,
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl Loopback {
    async fn bind() -> Result<Self> {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let remote = UdpSocket::bind("127.0.0.1:0").await?;
        let id = NodeId::from([0xa3; 20]);
        let cancel = CancellationToken::new();
        let (node, handle) = DhtNode::with_socket(socket, cancel.clone())?;
        node.routing_table.apply(RoutingEvent::NodeResponded {
            id,
            addr: remote.local_addr()?,
        });
        tokio::spawn(node.run());
        Ok(Self {
            handle,
            remote,
            id,
            cancel,
        })
    }
    async fn receive(&self) -> Result<(SocketAddr, Vec<u8>, HashMap<Vec<u8>, Value>)> {
        let mut packet = [0u8; 1024];
        let (len, from) = self.remote.recv_from(&mut packet).await?;
        let Dict(mut envelope) = serde_bencode::from_bytes(&packet[..len])? else {
            unreachable!()
        };
        let Some(Bytes(method)) = envelope.remove(b"q".as_slice()) else {
            unreachable!()
        };
        let Some(Dict(mut args)) = envelope.remove(b"a".as_slice()) else {
            unreachable!()
        };
        args.insert(b"t".to_vec(), envelope.remove(b"t".as_slice()).unwrap());
        Ok((from, method, args))
    }
    async fn answer(
        &self,
        from: SocketAddr,
        tid: Value,
        fields: Vec<(&[u8], Value)>,
    ) -> Result<()> {
        let mut response = HashMap::from([(b"id".to_vec(), Bytes(self.id.as_bytes().to_vec()))]);
        for (key, value) in fields {
            response.insert(key.to_vec(), value);
        }
        let packet = serde_bencode::to_bytes(&Dict(HashMap::from([
            (b"t".to_vec(), tid),
            (b"y".to_vec(), Bytes(b"r".to_vec())),
            (b"r".to_vec(), Dict(response)),
        ])))?;
        self.remote.send_to(&packet, from).await?;
        Ok(())
    }

    async fn observe_role(&self, seed: bool) -> Result<()> {
        let hash = [0x31; 20];
        self.handle.announce_as(hash, 6881, seed).await?;
        let (from, method, args) = self.receive().await?;
        assert_eq!(method, b"get_peers");
        assert_eq!(
            args.get(b"noseed".as_slice()),
            seed.then_some(Int(1)).as_ref()
        );
        assert!(!args.contains_key(b"scrape".as_slice()));
        let token = Bytes(vec![1, 2, 3]);
        self.answer(
            from,
            args[b"t".as_slice()].clone(),
            vec![(b"token", token.clone()), (b"nodes", Bytes(vec![]))],
        )
        .await?;
        let (addr, method, args) = self.receive().await?;
        assert_eq!(addr, from);
        assert_eq!(method, b"announce_peer");
        assert_eq!(args[b"token".as_slice()], token);
        assert_eq!(args[b"port".as_slice()], Int(6881));
        assert_eq!(
            args.get(b"seed".as_slice()),
            seed.then_some(Int(1)).as_ref()
        );
        self.answer(from, args[b"t".as_slice()].clone(), Vec::new())
            .await
    }
}

#[tokio::test]
async fn completed_seed_and_leecher_advertise_distinct_roles() -> Result<()> {
    let network = Loopback::bind().await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        for seed in [false, true, false] {
            network.observe_role(seed).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}

struct Fixture {
    network: Loopback,
    db: OwnDb,
    tracker: TcpListener,
    server: BtDefragRpc,
}

impl Fixture {
    async fn bind() -> Result<Self> {
        let network = Loopback::bind().await?;
        let db = OwnDb::connect_in_memory().await?;
        let tracker = TcpListener::bind("127.0.0.1:0").await?;
        let server = BtDefragRpc {
            state: Arc::new(RwLock::new(ServerState {
                scans: (Default::default(), tokio::sync::broadcast::channel(16).0),
                dht: Some(network.handle.clone()),
                tracker_client: Arc::new(TrackerClient::new()),
                own_db: Some(db.clone()),
                bitmagnet: None,
                file_store: None,
                command_tx: None,
                downloads: None,
            })),
        };
        Ok(Self {
            network,
            db,
            tracker,
            server,
        })
    }

    async fn store(&self, scope: &str, provider: &str, serial: usize) -> Result<[u8; 20]> {
        let name = format!("row{serial}");
        let private = if scope == "Private" {
            "7:privatei1e"
        } else {
            ""
        };
        let info = format!("d4:name{}:{}{}e", name.len(), name, private);
        let mut hash: [u8; 20] = Sha1::digest(info.as_bytes()).into();
        if scope == "Unverified" {
            hash[0] ^= 0x80;
        }
        let mut tiers = Vec::new();
        if provider != "Absent" {
            tiers.push(vec![format!(
                "http://{}/{serial}/announce",
                self.tracker.local_addr()?
            )]);
        }
        if scope != "Unknown" {
            self.db
                .upsert_torrent(
                    &hash,
                    &name,
                    16384,
                    1,
                    &tiers,
                    &[0x22; 20],
                    6881,
                    Some(info.as_bytes()),
                    None,
                    TorrentVersion::V1Only,
                )
                .await?;
        }
        Ok(hash)
    }

    async fn respond(&self, serial: usize, hash: [u8; 20], provider: &str) -> Result<()> {
        let (mut stream, _) = self.tracker.accept().await?;
        let mut input = Vec::new();
        while !input.ends_with(b"\r\n\r\n") {
            let mut chunk = [0; 1024];
            let n = stream.read(&mut chunk).await?;
            assert!(n > 0 && input.len() < 8192);
            input.extend_from_slice(&chunk[..n]);
        }
        assert!(input.starts_with(format!("GET /{serial}/scrape?").as_bytes()));
        let mut files = HashMap::new();
        if provider == "Listed" {
            let counts = HashMap::from([
                (b"complete".to_vec(), Int(0)),
                (b"downloaded".to_vec(), Int(7)),
                (b"incomplete".to_vec(), Int(8)),
            ]);
            files.insert(hash.to_vec(), Dict(counts));
        }
        let body =
            serde_bencode::to_bytes(&Dict(HashMap::from([(b"files".to_vec(), Dict(files))])))?;
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        stream.write_all(&body).await?;

        Ok(())
    }

    async fn probe(
        &self,
        scope: &str,
        enabled: bool,
        provider: &str,
        serial: usize,
    ) -> Result<Json> {
        let hash = self.store(scope, provider, serial).await?;
        self.server.state.write().await.dht = enabled.then(|| self.network.handle.clone());
        let request = DhtScrapeRequest {
            info_hash: hex::encode(hash),
        };
        let reply = self.server.dht_scrape(Request::new(request.clone()));
        tokio::pin!(reply);
        let mut tracker = false;
        let mut dht = false;
        let result = loop {
            tokio::select! {
                result=&mut reply=>break result,
                response=self.respond(serial,hash,provider), if !tracker=>{
                    response?;
                    assert!(!dht && !tracker);
                    tracker=true;
                },
                packet=self.network.receive()=>{
                    assert!(!dht);
                    dht=true;
                    let (from,method,args)=packet?;
                    assert_eq!(method,b"get_peers");
                    assert_eq!(args[b"info_hash".as_slice()],Bytes(hash.to_vec()));
                    assert_eq!(args[b"scrape".as_slice()],Int(1));
                    let mut filter=vec![0;256];
                    filter[173/8]=1<<(173%8);
                    filter[375/8]=1<<(375%8);
                    // A read-only answer with no token and no explicit contacts.
                    self.network.answer(from,args[b"t".as_slice()].clone(),vec![(b"BFsd",Bytes(filter)),(b"BFpe",Bytes(vec![0;256]))]).await?;
                }
            }
        };
        let responded = result.is_ok();
        if let Ok(report) = result {
            match report.into_inner().source.unwrap() {
                Source::Tracker(counts) => {
                    assert_eq!((counts.complete, counts.incomplete), (0, 8));
                    assert!(tracker && !dht);
                }
                Source::Dht(estimate) => {
                    assert!(dht);
                    assert!((estimate.seeds - 1.0).abs() < 0.01 && estimate.peers == 0.0);
                    // Repeating the request uses cached DHT data. No responder
                    // is running while this call awaits its result.
                    if !tracker {
                        let repeated = self
                            .server
                            .dht_scrape(Request::new(request))
                            .await?
                            .into_inner();
                        assert_eq!(repeated.source, Some(Source::Dht(estimate)));
                    }
                }
            }
        }
        Ok(
            json!({"action":"fetch","args":[scope,enabled,provider],"state":{"tracker":tracker,"dht":dht,"responded":responded}}),
        )
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0033_schedule() -> Result<()> {
    let fixture = Fixture::bind().await?;
    let mut rows = vec![json!({"state":{"tracker":false,"dht":false,"responded":false}})];
    for scope in ["Unknown", "Private", "Unverified", "Public"] {
        for enabled in [false, true] {
            for provider in ["Listed", "Failure", "Absent"] {
                let event = tokio::time::timeout(
                    Duration::from_secs(5),
                    fixture.probe(scope, enabled, provider, rows.len()),
                )
                .await
                .map_err(|_| anyhow::anyhow!("deadline {scope} {enabled} {provider}"))??;
                rows.push(event);
            }
        }
    }
    crate::bep::conformance::trace_model("bep_0033_schedule", 33, rows);
    Ok(())
}
#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0033_destinations() -> Result<()> {
    let mut rows = vec![json!({"state":{"sent":[],"seed":false,"noseed":false}})];
    let mut sockets = Vec::new();
    for _ in 1..=10 {
        sockets.push(UdpSocket::bind("127.0.0.1:0").await?);
    }
    for first in [true, false] {
        for second in [true, false] {
            for complete in [false, true] {
                let socket = UdpSocket::bind("127.0.0.1:0").await?;
                let (mut node, _) = DhtNode::with_socket(socket, CancellationToken::new())?;
                node.routing_table = SharedTable::new(NodeId::from([0; 20]));
                for (i, socket) in sockets.iter().enumerate() {
                    node.routing_table.apply(RoutingEvent::NodeResponded {
                        id: NodeId::from([i as u8 + 1; 20]),
                        addr: socket.local_addr()?,
                    });
                }
                node.handle_command(DhtCommand::Announce {
                    info_hash: [0; 20],
                    port: 6881,
                    seed: complete,
                })
                .await;
                let mut preferences = Vec::new();
                while let Some((tid, query)) = node
                    .pending_queries
                    .iter()
                    .find(|(_, p)| matches!(p.query, QueryKind::GetPeers { .. }))
                {
                    let QueryKind::GetPeers { options, .. } = query.query else {
                        unreachable!()
                    };
                    preferences.push(options == PeerQuery::discovery(true));
                    let id = query.node_id.unwrap();
                    let rank = id.as_bytes()[0];
                    let token = match rank {
                        1 => first,
                        2 => second,
                        _ => true,
                    };
                    let response = if token {
                        ResponseKind::GetPeers {
                            id,
                            nodes: Referrals::v4(Vec::new()),
                            values: Vec::new(),
                            token: vec![rank],
                            filters: None,
                        }
                    } else {
                        ResponseKind::FindNode {
                            id,
                            nodes: Referrals::v4(Vec::new()),
                        }
                    };
                    node.handle_response(tid.clone(), response, query.addr, None)
                        .await;
                }
                let mut sent = Vec::new();
                let mut roles = Vec::new();
                for pending in node.pending_queries.values() {
                    let QueryKind::AnnouncePeer { seed, token, .. } = &pending.query else {
                        continue;
                    };
                    let rank = pending.node_id.unwrap().as_bytes()[0];
                    assert_eq!(token, &vec![rank]);
                    roles.push(*seed);
                    sent.push(rank);
                }
                assert!(!preferences.is_empty() && !roles.is_empty());
                assert!(preferences.iter().all(|v| *v == preferences[0]));
                assert!(roles.iter().all(|v| *v == roles[0]));
                rows.push(json!({"action":"refresh","args":[first,second,complete],"state":{"sent":sent,"seed":roles[0],"noseed":preferences[0]}}));
            }
        }
    }
    crate::bep::conformance::trace_model("bep_0033_destinations", 33, rows);
    Ok(())
}

#[tokio::test]
async fn full_v2_identity_is_verified_before_using_twenty_wire_bytes() -> Result<()> {
    let fixture = Fixture::bind().await?;
    let metadata = b"d12:meta versioni2e4:name5:row42e";
    let hash: [u8; 32] = sha2::Sha256::digest(metadata).into();
    fixture
        .db
        .upsert_torrent(
            &hash[..20],
            "row42",
            16384,
            1,
            &[],
            &[0x34; 20],
            6881,
            Some(metadata),
            Some(&hash),
            TorrentVersion::V2Only,
        )
        .await?;
    let mut wrong = hash;
    wrong[31] ^= 0x80;
    for invalid in [
        hex::encode(wrong),
        hex::encode(&hash[..20]),
        "z".repeat(40),
        "ab".repeat(31),
    ] {
        let result = fixture
            .server
            .dht_scrape(Request::new(DhtScrapeRequest { info_hash: invalid }))
            .await;
        assert!(matches!(
            result.unwrap_err().code(),
            tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition
        ));
    }
    let query = fixture.server.dht_scrape(Request::new(DhtScrapeRequest {
        info_hash: hex::encode(hash),
    }));
    let respond = async {
        let (from, method, args) = fixture.network.receive().await?;
        assert_eq!(method, b"get_peers");
        assert_eq!(args[b"info_hash".as_slice()], Bytes(hash[..20].to_vec()));
        fixture
            .network
            .answer(
                from,
                args[b"t".as_slice()].clone(),
                vec![(b"values", List(vec![Bytes(vec![192, 0, 2, 1, 10, 11])]))],
            )
            .await
    };
    let (report, received) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(query, respond)
    })
    .await?;
    received?;
    let Some(Source::Dht(estimate)) = report?.into_inner().source else {
        unreachable!()
    };
    assert_eq!(estimate.seeds, 0.0);
    assert!((estimate.peers - 1.0).abs() < 0.01);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn inactive_scrape_waits_ten_seconds() -> Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let (mut node, _handle) = DhtNode::with_socket(socket, CancellationToken::new())?;
    let remote = UdpSocket::bind("127.0.0.1:0").await?;
    let id = NodeId::from([0xa1; 20]);
    node.routing_table.apply(RoutingEvent::NodeResponded {
        id,
        addr: remote.local_addr()?,
    });
    let (reply, mut result) = oneshot::channel();
    node.handle_command(DhtCommand::Scrape {
        info_hash: [0x45; 20],
        reply,
    })
    .await;
    tokio::time::advance(Duration::from_secs(9)).await;
    node.cleanup_transactions().await;
    assert!(matches!(
        result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    tokio::time::advance(Duration::from_secs(1)).await;
    node.cleanup_transactions().await;
    assert!(result.try_recv()?.estimate().is_err());
    Ok(())
}
#[tokio::test]
async fn clients_cannot_create_parallel_inactive_lookups() -> Result<()> {
    let network = Loopback::bind().await?;
    let first = network.handle.scrape([0x11; 20]);
    tokio::pin!(first);
    tokio::time::timeout(Duration::from_secs(5), async {
        let (from, _, args) = tokio::select! {
            result=&mut first=>panic!("unexpected early scrape {result:?}"),
            packet=network.receive()=>packet?,
        };
        assert!(network.handle.scrape([0x22; 20]).await.is_err());
        network
            .answer(
                from,
                args[b"t".as_slice()].clone(),
                vec![(b"nodes", Bytes(Vec::new()))],
            )
            .await?;
        first.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}
