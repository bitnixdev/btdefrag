use crate::bep::{bep_0005::rpc::KrpcMessage, conformance};
use serde_bencode::value::Value;
use serde_json::json;

fn parsed(bytes: &[u8]) -> serde_json::Value {
    let Ok(msg) = KrpcMessage::decode(bytes) else {
        return json!({"accepted":false,"routes":[],"peers":[]});
    };
    let Value::Dict(dict) = serde_bencode::from_bytes(&msg.encode().unwrap()).unwrap() else {
        panic!()
    };
    let Value::Dict(body) = &dict[b"r".as_slice()] else {
        panic!()
    };
    let routes: Vec<_> = [(b"nodes".as_slice(), "v4"), (b"nodes6", "v6")]
        .into_iter()
        .filter_map(|(key, family)| body.contains_key(key).then_some(family))
        .collect();
    let peers: Vec<_> = match body.get(b"values".as_slice()) {
        Some(Value::List(peers)) => peers
            .iter()
            .map(|v| {
                let Value::Bytes(data) = v else { panic!() };
                match data.len() {
                    6 => "v4",
                    18 => "v6",
                    _ => panic!(),
                }
            })
            .collect(),
        _ => Vec::new(),
    };
    json!({"accepted":true,"routes":routes,"peers":peers})
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0032_receive() {
    let mut trace = vec![json!({"state":parsed(b"")})];
    let samples = ["mixed", "four", "six", "short", "long"];
    for nodes in samples {
        for values in samples {
            let mut data = b"d1:rd2:id20:abcdefghij0123456789".to_vec();
            if matches!(nodes, "four" | "mixed") {
                data.extend_from_slice(b"5:nodes26:abcdefghijklmnopqrst127001");
            }
            if nodes != "four" {
                let len = match nodes {
                    "short" => 37,
                    "long" => 39,
                    _ => 38,
                };
                data.extend_from_slice(format!("6:nodes6{len}:").as_bytes());
                data.extend(vec![55; len]);
            }
            data.extend_from_slice(b"5:token1:T6:valuesl");
            if matches!(values, "four" | "mixed") {
                data.extend_from_slice(b"6:peer01");
            }
            if values != "four" {
                let len = match values {
                    "short" => 17,
                    "long" => 19,
                    _ => 18,
                };
                data.extend_from_slice(format!("{len}:").as_bytes());
                data.extend(vec![66; len]);
            }
            data.extend_from_slice(b"ee1:t2:aa1:y1:re");
            trace.push(json!({"action":"read","args":[nodes,values],"state":parsed(&data)}));
        }
    }
    conformance::trace_model("bep_0032_receive", 32, trace);
}

use super::*;
use crate::{
    bep::{
        bep_0003::{handshake::Handshake, messages::PeerMessage},
        bep_0004::Capabilities,
        bep_0005::{
            node_id::NodeId,
            rpc::{CompactPeerInfo, QueryKind, ResponseKind, TransactionId},
        },
        bep_0027::Discovery,
    },
    protocol::datagram::Datagrams,
    swarm::network::SwarmIdentity,
};
use std::{net::Ipv4Addr, time::Duration};
use tokio::{net::UdpSocket, time::timeout};

const VIA: [&str; 2] = ["v4", "v6"];
const IP: [IpAddr; 2] = [
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    IpAddr::V6(Ipv6Addr::LOCALHOST),
];
const HASH: [u8; 20] = *b"abcdefghijklmnopqrst";
const ROUTER: [u8; 20] = [77; 20];

/// Real KRPC packets, two loopback interfaces and one independently
/// controlled remote per family. Both remotes use the same node ID.
struct Fixture {
    handle: DhtHandle,
    remotes: [UdpSocket; 2],
    destinations: [SocketAddr; 2],
    stop: CancellationToken,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.cancel()
    }
}

impl Fixture {
    async fn dual() -> Result<Self> {
        let stop = CancellationToken::new();
        let a = Datagrams::bind(SocketAddr::new(IP[0], 0))?;
        let b = loop {
            let b = Datagrams::bind(SocketAddr::new(IP[1], 0))?;
            if a.local_addr().port() != b.local_addr().port() {
                break b;
            }
        };
        let destinations = [a.local_addr(), b.local_addr()];
        let handle = DhtNode::start_all(vec![a, b], stop.clone())?.unwrap();
        let remotes = [
            UdpSocket::bind((IP[0], 0)).await?,
            UdpSocket::bind((IP[1], 0)).await?,
        ];
        for i in 0..2 {
            remotes[i].connect(destinations[i]).await?;
        }
        Ok(Self {
            handle,
            remotes,
            destinations,
            stop,
        })
    }

    async fn exchange(
        &self,
        via: usize,
        request: &[u8],
    ) -> Result<(usize, HashMap<Vec<u8>, Value>)> {
        let socket = &self.remotes[via];
        socket.send(request).await?;
        let mut wire = [0; 2048];
        let len = timeout(Duration::from_secs(2), socket.recv(&mut wire)).await??;
        let Value::Dict(reply) = serde_bencode::from_bytes(&wire[..len])? else {
            panic!()
        };
        assert_eq!(reply[b"t".as_slice()], Value::Bytes(b"tx".to_vec()));
        Ok((len, reply))
    }

    async fn query(&self, via: usize, want: &str, peers: bool) -> Result<serde_json::Value> {
        let flag = match want {
            "absent" => "",
            "n4" => "4:wantl2:n42:n4e",
            "n6" => "4:wantl2:n62:xxe",
            "both" => "4:wantl2:n62:xx2:n4e",
            "future" => "4:wantl2:xxe",
            "invalid" => "4:wantle",
            _ => panic!(),
        };
        let (key, kind) = if peers {
            ("9:info_hash", "get_peers")
        } else {
            ("6:target", "find_node")
        };
        let data = format!(
            "d1:ad2:id20:12345678901234567890{key}20:abcdefghijklmnopqrst{flag}e1:q9:{kind}1:t2:tx1:y1:qe"
        );
        let (len, mut packet) = self.exchange(via, data.as_bytes()).await?;
        let accepted = packet[b"y".as_slice()] == Value::Bytes(b"r".to_vec());
        let body = match packet.remove(b"r".as_slice()) {
            Some(Value::Dict(body)) => body,
            _ => {
                let Value::List(error) = &packet[b"e".as_slice()] else {
                    panic!()
                };
                assert_eq!(error[0], Value::Int(203));
                HashMap::new()
            }
        };
        let mut keys = Vec::new();
        let mut routes = Vec::new();
        for (i, key) in [b"nodes".as_slice(), b"nodes6"].into_iter().enumerate() {
            if let Some(Value::Bytes(bytes)) = body.get(key) {
                keys.push(VIA[i]);
                if !bytes.is_empty() {
                    assert_eq!(bytes.len(), [26, 38][i]);
                    assert_eq!(bytes[..20], ROUTER);
                    assert_eq!(
                        bytes[bytes.len() - 2..],
                        self.remotes[i].local_addr()?.port().to_be_bytes()
                    );
                    routes.push(VIA[i]);
                }
            }
        }
        let mut values = Vec::new();
        if let Some(Value::List(list)) = body.get(b"values".as_slice()) {
            for value in list {
                let Value::Bytes(bytes) = value else { panic!() };
                values.push(match bytes.len() {
                    6 => "v4",
                    18 => "v6",
                    _ => panic!(),
                });
            }
        }
        assert!(!body.contains_key(b"values6".as_slice()));
        Ok(
            json!({"accepted":accepted,"keys":keys,"routes":routes,"peers":values,"token":body.contains_key(b"token".as_slice()),"over_mtu":len>1024}),
        )
    }

    async fn announce(&self, via: usize, issued: usize) -> Result<serde_json::Value> {
        let (_,packet)=self.exchange(issued,b"d1:ad2:id20:123456789012345678909:info_hash20:abcdefghijklmnopqrste1:q9:get_peers1:t2:tx1:y1:qe").await?;
        let Value::Dict(reply) = &packet[b"r".as_slice()] else {
            panic!()
        };
        let Value::Bytes(token) = &reply[b"token".as_slice()] else {
            panic!()
        };
        let packet = KrpcMessage::Query {
            transaction_id: TransactionId(b"tx".to_vec()),
            query: QueryKind::AnnouncePeer {
                seed: false,
                id: NodeId::from([66; 20]),
                info_hash: HASH,
                port: 6881,
                token: token.clone(),
                implied_port: false,
            },
        }
        .encode()?;
        let (_, response) = self.exchange(via, &packet).await?;
        let mut announced = Vec::new();
        for (i, family) in VIA.iter().enumerate() {
            let result = self.query(i, "absent", true).await?;
            if !result["peers"].as_array().unwrap().is_empty() {
                announced.push(family)
            }
        }
        Ok(
            json!({"announced":announced,"accepted":response[b"y".as_slice()]==Value::Bytes(b"r".to_vec())}),
        )
    }

    async fn verified(&self) -> Result<Vec<&'static str>> {
        Ok(self
            .handle
            .bootstrap_contacts()
            .await?
            .into_iter()
            .map(|(ip, _)| VIA[usize::from(ip.parse::<IpAddr>().unwrap().is_ipv6())])
            .collect())
    }

    async fn verify(&self, i: usize, refer: bool) -> Result<()> {
        let socket = &self.remotes[i];
        let mut buf = [0; 1500];
        let n = timeout(Duration::from_secs(2), socket.recv(&mut buf)).await??;
        let KrpcMessage::Query {
            transaction_id,
            query: QueryKind::FindNode { id, target, want },
        } = KrpcMessage::decode(&buf[..n])?
        else {
            panic!()
        };
        assert_eq!(id, target);
        assert_eq!(want, Want::both());
        let other = self.remotes[1 - i].local_addr()?;
        let nodes = want.referrals(socket.local_addr()?, |ipv6| {
            if refer && ipv6 == other.is_ipv6() {
                vec![CompactNodeInfo {
                    id: NodeId::from(ROUTER),
                    addr: other,
                }]
            } else {
                vec![]
            }
        });
        let response = KrpcMessage::Response {
            transaction_id,
            response: ResponseKind::FindNode {
                id: NodeId::from(ROUTER),
                nodes,
            },
        };
        socket.send(&response.encode()?).await?;
        timeout(Duration::from_secs(2), async {
            while !self.verified().await?.contains(&VIA[i]) {
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0032() -> Result<()> {
    let fixture = Fixture::dual().await?;
    let mut trace = vec![json!({"state":{"verified":fixture.verified().await?}})];
    fixture
        .handle
        .add_bootstrap_node(fixture.remotes[0].local_addr()?)
        .await?;
    for i in 0..2 {
        fixture.verify(i, i == 0).await?;
        trace.push(json!({"action":"verify","args":[VIA[i]],"state":{"verified":fixture.verified().await?}}));
        let via = if i == 0 { 0 } else { 1 };
        trace.push(json!({"action":"query","args":[VIA[via],"both",true],"state":fixture.query(via,"both",true).await?}));
    }
    for (via, issued) in [(0, 1), (1, 0), (1, 1), (0, 0)] {
        trace.push(json!({"action":"announce","args":[VIA[via],VIA[issued]],"state":fixture.announce(via,issued).await?}));
        for family in 0..2 {
            for want in ["absent", "both", "future", "n4", "n6", "invalid"] {
                for peers in [true, false] {
                    let state = fixture.query(family, want, peers).await?;
                    trace.push(
                        json!({"action":"query","args":[VIA[family],want,peers],"state":state}),
                    );
                }
            }
        }
    }
    conformance::trace(32, trace);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0032_port() -> Result<()> {
    let fixture = Fixture::dual().await?;
    let supports = Handshake::new(HASH, [1; 20]).advertising(Capabilities::BASE.with_dht());
    let passive = Handshake::new(HASH, [1; 20]);
    let initial = SwarmIdentity::new(HASH, Discovery::Public).on(None);
    let mut trace =
        vec![json!({"state":{"enabled": initial.offer([2;20]).accept(&supports,None)?.1.dht()}})];
    for via in 0..2 {
        for public in [true, false] {
            let discovery = if public {
                Discovery::Public
            } else {
                Discovery::TrackerOnly
            };
            let swarm = SwarmIdentity::new(HASH, discovery).on(Some(fixture.handle.clone()));
            for local in [true, false] {
                let interface = if local {
                    IP[via]
                } else {
                    ["127.0.0.2", "::2"][via].parse()?
                };
                let scoped = swarm.on_interface(interface);
                for remote in [true, false] {
                    let request = if remote { &supports } else { &passive };
                    let (reply, _, protocol) = scoped.answer(request, [2; 20])?;
                    let enabled = reply.accept(&supports, None)?.1.dht();
                    let sent = scoped.offer([2; 20]);
                    assert_eq!(enabled, sent.accept(&supports, None)?.1.dht());
                    let port = swarm.port_message(protocol, fixture.remotes[via].local_addr()?);
                    let advertised = match port {
                        None => Vec::new(),
                        Some(PeerMessage::Port { port }) => fixture
                            .destinations
                            .iter()
                            .enumerate()
                            .filter_map(|(i, addr)| (port == addr.port()).then_some(VIA[i]))
                            .collect(),
                        _ => panic!(),
                    };
                    trace.push(json!({"action":"connect","args":[VIA[via],local,public,remote],"state":{"enabled":enabled,"advertised":advertised}}));
                }
            }
        }
    }
    conformance::trace_model("bep_0032_port", 32, trace);
    Ok(())
}

#[test]
fn source_selection_prefers_native_unicast_and_keeps_manual_bindings() -> Result<()> {
    let teredo: IpAddr = "2001:0:1::2".parse()?;
    let native: IpAddr = "2606:4700::42".parse()?;
    let local: IpAddr = "fe80::1".parse()?;
    assert_eq!(
        DhtBindings::preferred([IP[0], IP[1], local].into_iter()),
        None
    );
    assert_eq!(
        DhtBindings::preferred([local, teredo].into_iter()),
        Some(teredo)
    );
    assert_eq!(
        DhtBindings::preferred([teredo, native].into_iter()),
        Some(native)
    );
    for invalid in [
        "[::ffff:127.0.0.1]:6881",
        "[ff02::1]:6881",
        "255.255.255.255:6881",
    ] {
        assert!(DhtBindings::try_from(vec![invalid.parse()?]).is_err());
    }
    let a = SocketAddr::new(IP[0], 0);
    assert!(DhtBindings::try_from(vec![a, a]).is_err());
    Ok(())
}

#[test]
fn bounded_replies_retain_whole_nearest_contacts_and_match_the_transaction() -> Result<()> {
    for family in 0..2 {
        let via = SocketAddr::new(IP[family], 6881);
        let nodes = Want::both().referrals(via, |ipv6| {
            (1..=8)
                .map(|p| CompactNodeInfo {
                    id: NodeId::from([p; 20]),
                    addr: SocketAddr::new(IP[usize::from(ipv6)], u16::from(p)),
                })
                .collect()
        });
        let values: Vec<_> = (1..=50)
            .map(|p| CompactPeerInfo {
                addr: SocketAddr::new(IP[family], p),
            })
            .collect();
        for tid_len in [1, 2, 9, 10, 99, 100, 157] {
            let original = TransactionId(vec![0; tid_len]);
            let response = KrpcMessage::Response {
                transaction_id: original.clone(),
                response: ResponseKind::GetPeers {
                    filters: None,
                    id: NodeId::from(ROUTER),
                    token: vec![33; 20],
                    nodes: nodes.clone(),
                    values: values.clone(),
                },
            };
            let data = response.encode()?;
            assert!(data.len() <= 1024);
            let KrpcMessage::Response {
                transaction_id,
                response:
                    ResponseKind::GetPeers {
                        nodes: returned,
                        values: actual,
                        ..
                    },
            } = KrpcMessage::decode(&data)?
            else {
                panic!()
            };
            assert_eq!(transaction_id, original);
            assert_eq!(returned, nodes);
            assert!(!actual.is_empty());
            assert_eq!(actual, values[..actual.len()]);
            assert!(actual.len() == values.len() || data.len() + [8, 21][family] > 1024);
        }
    }
    let oversized = KrpcMessage::Query {
        transaction_id: TransactionId(vec![0; 1024]),
        query: QueryKind::Ping {
            id: NodeId::from(ROUTER),
        },
    };
    assert!(oversized.encode().is_err());
    Ok(())
}

#[tokio::test]
async fn both_families_receive_full_mtu_on_shared_and_dedicated_ports() -> Result<()> {
    for family in 0..2 {
        let tcp = TcpListener::bind((IP[family], 0)).await?;
        let shared = tcp.local_addr()?;
        let dedicated = SocketAddr::new(IP[1 - family], 0);
        let stop = CancellationToken::new();
        let (utp, node) = DhtBindings::try_from(vec![dedicated, shared])?
            .open(&tcp, true, stop.clone())
            .await?;
        let node = node.unwrap();
        assert_eq!(utp.unwrap().outbound().local_addr(), shared);
        let mut ids = Vec::new();
        for ip in IP {
            let Some(PeerMessage::Port { port }) = node.port_message(ip) else {
                panic!()
            };
            if ip == shared.ip() {
                assert_eq!(port, shared.port());
            }
            let probe = UdpSocket::bind((ip, 0)).await?;
            probe.connect((ip, port)).await?;
            for size in [1024, 1025] {
                let mut query = b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:x".to_vec();
                let suffix = b"1:y1:qe";
                let padding = size - query.len() - suffix.len() - 4;
                query.extend_from_slice(format!("{padding}:").as_bytes());
                query.extend(vec![0; padding]);
                query.extend_from_slice(suffix);
                assert_eq!(query.len(), size);
                probe.send(&query).await?;
                let mut bytes = [0; 2048];
                let received = timeout(Duration::from_secs(2), probe.recv(&mut bytes)).await??;
                assert!(received <= 1024);
                let KrpcMessage::Response {
                    response: ResponseKind::Ping { id },
                    ..
                } = KrpcMessage::decode(&bytes[..received])?
                else {
                    panic!()
                };
                ids.push(id);
            }
        }
        assert_eq!(ids[0], ids[1]);
        assert_eq!(ids[2], ids[3]);
        assert_ne!(ids[0], ids[2]);
        stop.cancel();
    }
    Ok(())
}

#[tokio::test]
async fn both_dhts_announce_and_lookup_with_independent_tokens() -> Result<()> {
    let origin = Fixture::dual().await?;
    let router = Fixture::dual().await?;
    for address in router.destinations {
        origin.handle.add_bootstrap_node(address).await?;
    }
    timeout(Duration::from_secs(3), async {
        while origin.verified().await?.len() != 2 {
            tokio::task::yield_now().await;
        }
        origin.handle.announce(HASH, 6881).await?;
        while router.handle.get_peers(HASH).await?.len() != 2 {
            tokio::task::yield_now().await;
        }
        let mut found = origin.handle.get_peers(HASH).await?;
        found.sort();
        assert_eq!(found, IP.map(|ip| SocketAddr::new(ip, 6881)));
        // Even with both DHTs active, the peer listener covers only v6.
        let listener = TcpListener::bind((IP[1], 0)).await?;
        let scoped = origin
            .handle
            .clone()
            .for_listener(AnnounceSources::for_listener(&listener, &[])?);
        let other = [95; 20];
        scoped.announce(other, 65201).await?;
        while router.handle.get_peers(other).await?.is_empty() {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            scoped.get_peers(other).await?,
            vec![SocketAddr::new(IP[1], 65201)]
        );
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn ipv6_only_node_uses_port_to_ping_and_ignores_ipv4() -> Result<()> {
    let stop = CancellationToken::new();
    let node = DhtNode::start(SocketAddr::new(IP[1], 0), stop.clone()).await?;
    let network = SwarmIdentity::new(HASH, Discovery::Public).on(Some(node.clone()));
    let probe = UdpSocket::bind((IP[1], 0)).await?;
    assert!(node.port_message(IP[0]).is_none());
    assert!(
        network
            .on_interface(IP[0])
            .offer([11; 20])
            .accept(
                &Handshake::new(HASH, [12; 20]).advertising(Capabilities::BASE.with_dht()),
                None
            )?
            .1
            .dht()
            == false
    );
    network
        .contact(SocketAddr::new(IP[1], 62214), probe.local_addr()?.port())
        .await;
    let mut bytes = [0; 2048];
    let (size, addr) = timeout(Duration::from_secs(2), probe.recv_from(&mut bytes)).await??;
    let KrpcMessage::Query {
        query: QueryKind::Ping { .. },
        transaction_id,
    } = KrpcMessage::decode(&bytes[..size])?
    else {
        panic!()
    };
    probe
        .send_to(
            &KrpcMessage::Response {
                transaction_id,
                response: ResponseKind::Ping {
                    id: NodeId::from(ROUTER),
                },
            }
            .encode()?,
            addr,
        )
        .await?;
    let (size, _) = timeout(Duration::from_secs(2), probe.recv_from(&mut bytes)).await??;
    let KrpcMessage::Query {
        query: QueryKind::FindNode { want, .. },
        ..
    } = KrpcMessage::decode(&bytes[..size])?
    else {
        panic!()
    };
    assert_eq!(want, Want::default());
    stop.cancel();
    Ok(())
}
