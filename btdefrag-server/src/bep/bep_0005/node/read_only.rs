//! Exercise actor decisions on loopback, including the malformed-query path.
//! Read bencode independently of the KRPC decoder to observe actual wire keys.
use super::*;
use crate::bep::conformance;
use serde_bencode::value::Value;
use serde_json::json;
use tokio::time::timeout;

const REMOTE: [u8; 20] = *b"abcdefghijklmnopqrst";
const TOPIC: [u8; 20] = *b"01234567890123456789";
type Dict = HashMap<Vec<u8>, Value>;

#[test]
fn bep_0043_marker_counts_towards_bep_0032_budget() -> Result<()> {
    // Use a future extension query so this boundary covers methods added
    // after BEP 5. Both names retain a three-digit bencoded length.
    let extension = |n| KrpcMessage::Query {
        transaction_id: TransactionId(vec![4, 3]),
        query: QueryKind::Unknown {
            method: "x".repeat(n),
        },
    };
    let overhead = extension(100).encode()?.len() - 100;
    let limit = MAX_PAYLOAD - overhead - b"2:roi1e".len();
    let mode = DhtMode::ReadOnly;
    let packet = extension(limit).encode_with_mode(None, mode)?;
    assert_eq!(packet.len(), MAX_PAYLOAD);
    assert_eq!(KrpcMessage::incoming(&packet)?.2, mode);
    let larger = extension(limit + 1);
    assert!(larger.encode()?.len() < MAX_PAYLOAD);
    assert!(larger.encode_with_mode(None, mode).is_err());
    Ok(())
}

struct Caller {
    socket: UdpSocket,
    node: DhtNode,
}

impl Caller {
    async fn open(bind: &str, silent: bool) -> Result<Self> {
        let socket = UdpSocket::bind(bind).await?;
        let (node, _) = DhtNode::bound(
            UdpSocket::bind(bind).await?.try_into()?,
            NodeId::from([0; 20]),
            CancellationToken::new(),
        );
        socket.connect(node.socket.local_addr()).await?;
        Ok(Self {
            socket,
            node: DhtNode {
                mode: silent.into(),
                ..node
            },
        })
    }

    fn request(&self, source: SocketAddr, method: &str, marker: &str) -> Result<Vec<u8>> {
        let mut args = Dict::from([(b"id".to_vec(), Value::Bytes(REMOTE.to_vec()))]);
        let name = match method {
            "Ping" => "ping",
            "Find" => {
                args.insert(b"target".to_vec(), Value::Bytes(TOPIC.to_vec()));
                "find_node"
            }
            "Peers" => {
                args.insert(b"info_hash".to_vec(), Value::Bytes(TOPIC.to_vec()));
                "get_peers"
            }
            "Announce" | "BadToken" => {
                args.insert(b"info_hash".to_vec(), Value::Bytes(TOPIC.to_vec()));
                args.insert(b"port".to_vec(), Value::Int(6881));
                let token = if method == "Announce" {
                    self.node.announce_tokens.generate_token(&source)
                } else {
                    vec![0]
                };
                args.insert(b"token".to_vec(), Value::Bytes(token));
                "announce_peer"
            }
            "Malformed" => {
                args.clear();
                "ping"
            }
            "Unknown" => "unrecognized",
            _ => unreachable!(),
        };
        let mut wire = Dict::from([
            (b"t".to_vec(), Value::Bytes(b"43".to_vec())),
            (b"y".to_vec(), Value::Bytes(b"q".to_vec())),
            (b"q".to_vec(), Value::Bytes(name.as_bytes().to_vec())),
        ]);
        match marker {
            "Omitted" => {}
            "Nested" => {
                args.insert(b"ro".to_vec(), Value::Int(1));
            }
            _ => {
                let flag = match marker {
                    "One" => Value::Int(1),
                    "Zero" => Value::Int(0),
                    "Text" => Value::Bytes(b"1".to_vec()),
                    "Other" => Value::Int(2),
                    _ => unreachable!(),
                };
                wire.insert(b"ro".to_vec(), flag);
            }
        }
        wire.insert(b"a".to_vec(), Value::Dict(args));
        Ok(serde_bencode::to_bytes(&Value::Dict(wire))?)
    }

    async fn exchange(
        &mut self,
        flag: &str,
        stale: bool,
        method: &str,
    ) -> Result<serde_json::Value> {
        self.node.peer_store = PeerStore::default();
        self.node.routing_table = SharedTable::new(self.node.own_id);
        let source = self.socket.local_addr()?;
        if stale {
            self.node
                .routing_table
                .idle_contact(NodeId::from(REMOTE), source);
        }
        assert!(
            self.node
                .routing_table
                .bootstrap_contacts()
                .into_iter()
                .next()
                .is_none()
        );
        let mut bytes = [0; 1500];
        self.socket
            .send(&self.request(source, method, flag)?)
            .await?;
        let (len, addr) = self.node.socket.recv_from(&mut bytes).await?;
        assert_eq!(addr, source);
        self.node.handle_incoming(&bytes[..len], addr).await;
        // A trailing datagram on the same loopback socket settles a silent
        // exchange without treating a timeout as evidence of correctness.
        self.node.socket.send_to(b"end", addr).await?;
        let mut code = -1;
        let mut marked = false;
        loop {
            let len = self.socket.recv(&mut bytes).await?;
            if &bytes[..len] == b"end" {
                break;
            }
            assert_eq!(code, -1, "more than one reply");
            let Value::Dict(packet) = serde_bencode::from_bytes(&bytes[..len])? else {
                panic!()
            };
            assert_eq!(packet[b"t".as_slice()], Value::Bytes(b"43".to_vec()));
            assert_eq!(
                packet[b"ip".as_slice()],
                Value::Bytes(CompactPeerInfo { addr }.encode())
            );
            marked = packet.contains_key(b"ro".as_slice());
            code = match packet.get(b"e".as_slice()) {
                Some(Value::List(e)) => match e[0] {
                    Value::Int(code) => code,
                    _ => panic!(),
                },
                None => {
                    assert!(packet.contains_key(b"r".as_slice()));
                    0
                }
                _ => panic!(),
            };
        }
        let fresh = self
            .node
            .routing_table
            .bootstrap_contacts()
            .into_iter()
            .next()
            .is_some();
        let stored = self
            .node
            .peer_store
            .recent(&TOPIC)
            .eq([SocketAddr::new(source.ip(), 6881)]);
        Ok(json!({"fresh":fresh,"stored":stored,"code":code,"marked":marked}))
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0043() -> Result<()> {
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        for silent in [false, true] {
            let mut remote = Caller::open(bind, silent).await?;
            let mut log = vec![
                json!({"state":{"fresh":!remote.node.routing_table.is_empty(),"stored":remote.node.peer_store.recent(&TOPIC).next().is_some()}}),
            ];
            for flag in ["One", "Omitted", "Zero", "Nested", "Text", "Other"] {
                for stale in [true, false] {
                    for method in [
                        "Ping",
                        "Find",
                        "Peers",
                        "Announce",
                        "BadToken",
                        "Malformed",
                        "Unknown",
                    ] {
                        let state =
                            timeout(Duration::from_secs(3), remote.exchange(flag, stale, method))
                                .await??;
                        log.push(json!({"action":"receive","args":[silent,flag,stale,method],"state":state}));
                    }
                }
            }
            conformance::trace(43, log);
        }
    }
    Ok(())
}
/// The other endpoint only speaks raw BEP 5. Check actual datagrams from
/// the spawned service so bootstrap, ping, lookup and writes share a policy.
struct Router(UdpSocket);

impl Router {
    async fn exchange(&self, method: &[u8]) -> Result<serde_json::Value> {
        let mut bytes = [0; 1500];
        let n = self.0.recv(&mut bytes).await?;
        assert!(n <= MAX_PAYLOAD);
        let Value::Dict(packet) = serde_bencode::from_bytes(&bytes[..n])? else {
            panic!()
        };
        assert_eq!(packet[b"y".as_slice()], Value::Bytes(b"q".to_vec()));
        assert_eq!(packet[b"q".as_slice()], Value::Bytes(method.to_vec()));
        assert!(!packet.contains_key(b"ip".as_slice()));
        let Value::Dict(args) = &packet[b"a".as_slice()] else {
            panic!()
        };
        let marked = match packet.get(b"ro".as_slice()) {
            None => false,
            Some(Value::Int(1)) => true,
            other => panic!("invalid read-only flag {other:?}"),
        };
        let mut observed =
            json!({"sent":true,"marked":marked,"nested":args.contains_key(b"ro".as_slice())});
        let mut body = Dict::from([(b"id".to_vec(), Value::Bytes(REMOTE.to_vec()))]);
        let addr = self.0.local_addr()?;
        match method {
            b"find_node" => {
                let nodes = if addr.is_ipv6() {
                    b"nodes6".as_slice()
                } else {
                    b"nodes"
                };
                body.insert(nodes.to_vec(), Value::Bytes(vec![]));
            }
            b"get_peers" => {
                assert_eq!(args[b"info_hash".as_slice()], Value::Bytes(TOPIC.to_vec()));
                body.insert(b"token".to_vec(), Value::Bytes(b"ticket".to_vec()));
                body.insert(
                    b"values".to_vec(),
                    Value::List(vec![Value::Bytes(CompactPeerInfo { addr }.encode())]),
                );
            }
            b"announce_peer" => {
                observed["announced"] = json!(
                    args.get(b"port".as_slice()) == Some(&Value::Int(6881))
                        && args.get(b"info_hash".as_slice()) == Some(&Value::Bytes(TOPIC.to_vec()))
                        && args.get(b"token".as_slice()) == Some(&Value::Bytes(b"ticket".to_vec()))
                );
            }
            b"ping" => {}
            _ => unreachable!(),
        }
        let response = Value::Dict(Dict::from([
            (b"t".to_vec(), packet[b"t".as_slice()].clone()),
            (b"y".to_vec(), Value::Bytes(b"r".to_vec())),
            (b"r".to_vec(), Value::Dict(body)),
        ]));
        self.0.send(&serde_bencode::to_bytes(&response)?).await?;
        Ok(observed)
    }

    async fn session(&self, silent: bool) -> Result<Vec<serde_json::Value>> {
        use crate::{
            bep::{
                bep_0003::handshake::Handshake, bep_0004::Capabilities, bep_0027::Discovery,
                bep_0032::DhtBindings,
            },
            swarm::network::SwarmIdentity,
        };
        let addr = self.0.local_addr()?;
        let bind = SocketAddr::new(addr.ip(), 0);
        let listener = tokio::net::TcpListener::bind(bind).await?;
        let stop = CancellationToken::new();
        let _guard = stop.clone().drop_guard();
        let (_, handle) = DhtBindings::try_from(vec![bind])?
            .open_with_mode(&listener, false, silent.into(), stop)
            .await?;
        let node = handle.expect("bound socket");
        self.0.connect(node.nodes[0].local).await?;
        let request = Handshake::new(TOPIC, [1; 20]).advertising(Capabilities::BASE.with_dht());
        let swarm = SwarmIdentity::new(TOPIC, Discovery::Public).on(Some(node.clone()));
        let no_dht = SwarmIdentity::new(TOPIC, Discovery::TrackerOnly).on(Some(node.clone()));
        assert!(no_dht.locate(TOPIC).await.is_err());
        let mut log = vec![
            json!({"state":{"advertises":no_dht.offer([2;20]).accept(&request,None)?.1.dht()}}),
        ];
        let (_, _, agreed) = swarm.on_interface(bind.ip()).answer(&request, [2; 20])?;
        let advertised = swarm.offer([2; 20]).accept(&request, None)?.1.dht();
        assert_eq!(agreed.dht(), advertised);
        let port = swarm.port_message(agreed, addr).is_some();
        assert_eq!(port, node.port_message(bind.ip()).is_some());
        log.push(
            json!({"action":"bind","args":[silent],"state":{"advertises":advertised,"port":port}}),
        );
        node.add_bootstrap_node(addr).await?;
        let mut state = self.exchange(b"find_node").await?;
        while node
            .bootstrap_contacts()
            .await?
            .into_iter()
            .next()
            .is_none()
        {
            tokio::task::yield_now().await;
        }
        state["contact"] = json!(
            node.bootstrap_contacts()
                .await?
                .into_iter()
                .eq([(addr.ip().to_string(), addr.port())])
        );
        log.push(json!({"action":"bootstrap","args":[],"state":state}));
        node.ping(addr).await?;
        log.push(json!({"action":"ping","args":[],"state":self.exchange(b"ping").await?}));
        let (peers, mut state) =
            tokio::try_join!(swarm.locate(TOPIC), self.exchange(b"get_peers"))?;
        state["found"] = json!(peers == [addr]);
        log.push(json!({"action":"lookup","args":[],"state":state}));
        node.announce(TOPIC, 6881).await?;
        log.push(json!({"action":"lookup","args":[],"state":self.exchange(b"get_peers").await?}));
        log.push(
            json!({"action":"announce","args":[],"state":self.exchange(b"announce_peer").await?}),
        );
        Ok(log)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0043_client() -> Result<()> {
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        for silent in [true, false] {
            let router = Router(UdpSocket::bind(bind).await?);
            let trace = timeout(Duration::from_secs(5), router.session(silent)).await??;
            conformance::trace_model("bep_0043_client", 43, trace);
        }
    }
    Ok(())
}

mod extensions;
