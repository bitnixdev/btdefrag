//! Synthetic local addresses for deterministic routing. OS loopback is
//! used for wire evidence separately. No system interface changes needed.
use super::*;
use crate::bep::{
    bep_0003::handshake::Handshake, bep_0004::Capabilities, bep_0027::Discovery,
    conformance::trace_model,
};
use crate::swarm::network::SwarmIdentity;
use serde_json::json;
use std::net::{Ipv4Addr, Ipv6Addr};

const HASH: [u8; 20] = [123; 20];

struct Interfaces {
    handle: DhtHandle,
    nodes: [DhtNode; 2],
}
impl Interfaces {
    fn pair(ip1: IpAddr, ip2: IpAddr) -> Result<Self> {
        let socket = || Datagrams::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0));
        let bind = |source, port| -> Result<_> {
            let seed = NodeId::from([port as u8; 20]);
            let (node, mut route) = DhtNode::bound(socket()?, seed, CancellationToken::new());
            route.local = SocketAddr::new(source, port);
            Ok((node, route))
        };
        let (a, first) = bind(ip1, 46001)?;
        let (b, second) = bind(ip2, 46002)?;
        Ok(Self {
            handle: DhtHandle {
                nodes: Arc::new([first, second]),
                mode: Default::default(),
                peer_sources: None,
                scrapes: Default::default(),
            },
            nodes: [a, b],
        })
    }

    fn drain(&mut self) -> u8 {
        let mut seen = 0;
        for (idx, actor) in self.nodes.iter_mut().enumerate() {
            while let Ok(cmd) = actor.command_rx.try_recv() {
                assert_eq!(seen & (1 << idx), 0, "duplicate lookup");
                seen |= 1 << idx;
                if let DhtCommand::GetPeers { reply, .. } = cmd {
                    let _ = reply.send(vec![]);
                }
            }
        }
        seen
    }
}

#[tokio::test(start_paused = true)]
async fn bep_0045_only_peer_listener_addresses_can_announce() -> Result<()> {
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let here = peer.local_addr()?.ip();
    let other = "127.0.0.2".parse()?;
    for (a, b, expected) in [
        (here, other, 1),
        (other, here, 2),
        (other, "127.0.0.3".parse()?, 0),
    ] {
        let mut pair = Interfaces::pair(a, b)?;
        let handle = pair
            .handle
            .clone()
            .for_listener(AnnounceSources::for_listener(&peer, &[])?);
        handle.announce(HASH, peer.local_addr()?.port()).await?;
        assert_eq!(pair.drain(), expected);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0045_identity() -> Result<()> {
    let mut pair = Interfaces::pair("192.0.2.1".parse()?, "192.0.2.2".parse()?)?;
    // Reporter and external addresses are packet metadata only.
    let reporters = ["124.31.75.21:6881".parse()?, "21.75.31.124:6881".parse()?];
    let external: SocketAddr = "65.23.51.170:6881".parse()?;
    let observe = |nodes: &[DhtNode; 2]| {
        let [a, b] = nodes
            .each_ref()
            .map(|node| u8::from(node.own_id.valid_for(external.ip())));
        json!({"bound":a+2*b, "distinct":nodes[0].own_id != nodes[1].own_id})
    };
    let mut log = vec![json!({"state":observe(&pair.nodes)})];
    for (via, prefix) in [(0, 0), (1, 1), (0, 0), (1, 0), (1, 1), (0, 1)] {
        pair.nodes[via].observe_address(reporters[prefix], Some(external));
        log.push(json!({"action":"witness","args":[via,prefix],"state":observe(&pair.nodes)}));
    }
    trace_model("bep_0045_identity", 45, log);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0045_port() -> Result<()> {
    for addresses in [
        ["192.0.2.10", "192.0.2.11", "192.0.2.12"],
        ["2001:db8:1::10", "2001:db8:2::11", "2001:db8:3::12"],
    ] {
        let local = addresses.map(|addr| addr.parse::<IpAddr>().unwrap());
        let endpoint = Interfaces::pair(local[0], local[1])?;
        let remote = if local[0].is_ipv6() {
            IpAddr::V6(Ipv6Addr::LOCALHOST)
        } else {
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        };
        let observe = |index: usize, public: bool, enabled: bool, outbound: bool| -> Result<_> {
            let discovery = if public {
                Discovery::Public
            } else {
                Discovery::TrackerOnly
            };
            let swarm = SwarmIdentity::new(HASH, discovery).on(Some(endpoint.handle.clone()));
            let scoped = swarm.on_interface(local[index]);
            let mut peer = Handshake::new(HASH, [1; 20]);
            if enabled {
                peer = peer.advertising(Capabilities::BASE.with_dht());
            }
            let protocol = if outbound {
                scoped.accept(&scoped.offer([2; 20]), &peer)?.1
            } else {
                scoped.answer(&peer, [2; 20])?.2
            };
            let advertised = match swarm.port_message(protocol, SocketAddr::new(remote, 41200)) {
                Some(PeerMessage::Port { port }) => i32::from(port) - 46001,
                None => -1,
                _ => unreachable!(),
            };
            Ok(json!({"negotiated":protocol.dht(),"advertised":advertised}))
        };
        let mut observations = vec![json!({"state":observe(2,true,true,false)?})];
        for i in [0, 1, 2] {
            for public in [true, false] {
                for remote in [true, false] {
                    for outbound in [true, false] {
                        observations.push(json!({"action":"connect","args":[i,public,remote],"state":observe(i,public,remote,outbound)?}));
                    }
                }
            }
        }
        trace_model("bep_0045_port", 45, observations);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0045_spacing() -> Result<()> {
    for write in [false, true] {
        let mut endpoints = Interfaces::pair("192.0.2.1".parse()?, "192.0.2.2".parse()?)?;
        let handle = endpoints.handle.clone();
        let request = tokio::spawn(async move {
            if write {
                handle.announce(HASH, 6881).await
            } else {
                handle.get_peers(HASH).await.map(|_| ())
            }
        });
        let mut started = endpoints.drain();
        let mut log = vec![json!({"state":{"started":started}})];
        tokio::task::yield_now().await;
        started |= endpoints.drain();
        log.push(json!({"action":"launch","args":[],"state":{"started":started}}));
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        started |= endpoints.drain();
        log.push(json!({"action":"tick","args":[],"state":{"started":started}}));
        request.await??;
        trace_model("bep_0045_spacing", 45, log);
    }
    Ok(())
}

const ROUTER_ID: [u8; 20] = *b"abcdefghij0123456789";

struct Probe(UdpSocket);

impl Probe {
    async fn local() -> Result<Self> {
        Ok(Self(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?))
    }

    async fn receive(&self) -> Result<(SocketAddr, KrpcMessage)> {
        let mut bytes = [0; MAX_PACKET_SIZE];
        let (len, from) = self.0.recv_from(&mut bytes).await?;
        Ok((from, KrpcMessage::decode(&bytes[..len])?))
    }

    async fn answer(
        &self,
        to: SocketAddr,
        transaction_id: TransactionId,
        response: ResponseKind,
    ) -> Result<()> {
        let bytes = KrpcMessage::Response {
            transaction_id,
            response,
        }
        .encode()?;
        self.0.send_to(&bytes, to).await?;
        Ok(())
    }

    async fn grant(
        &self,
        to: SocketAddr,
        transaction: &TransactionId,
        token: [u8; 2],
    ) -> Result<()> {
        let wire = [
            b"d1:rd2:id20:".as_slice(),
            &ROUTER_ID,
            b"5:nodes0:5:token2:",
            &token,
            format!("e1:t{}:", transaction.0.len()).as_bytes(),
            &transaction.0,
            b"1:y1:re",
        ]
        .concat();
        self.0.send_to(&wire, to).await?;
        Ok(())
    }

    // A ping queued behind a reply observes the actor after handling it.
    // A premature announce is evidence of an accepted foreign reply.
    async fn barrier(&self, to: SocketAddr, expected: NodeId) -> Result<bool> {
        let ping = KrpcMessage::Query {
            transaction_id: TransactionId(b"45".to_vec()),
            query: QueryKind::Ping {
                id: ROUTER_ID.into(),
            },
        };
        self.0.send_to(&ping.encode()?, to).await?;
        let mut wrote = false;
        loop {
            let (from, message) = self.receive().await?;
            assert_eq!(from, to);
            match message {
                KrpcMessage::Response {
                    transaction_id,
                    response: ResponseKind::Ping { id },
                } => {
                    assert_eq!(transaction_id.0, b"45");
                    assert_eq!(id, expected);
                    return Ok(wrote);
                }
                KrpcMessage::Query {
                    query: QueryKind::AnnouncePeer { .. },
                    ..
                } => wrote = true,
                other => panic!("unexpected KRPC {other:?}"),
            }
        }
    }

    async fn token(&self, node: &mut DhtNode) -> Result<(SocketAddr, Vec<u8>)> {
        let wire = [
            b"d1:ad2:id20:".as_slice(),
            &ROUTER_ID,
            b"9:info_hash20:",
            &HASH,
            b"e1:q9:get_peers1:t2:451:y1:qe",
        ]
        .concat();
        node.handle_incoming(&wire, self.0.local_addr()?).await;
        let (from, msg) = self.receive().await?;
        let KrpcMessage::Response {
            response: ResponseKind::GetPeers { token, .. },
            ..
        } = msg
        else {
            panic!("missing token")
        };
        Ok((from, token))
    }

    async fn use_token(
        &self,
        node: &mut DhtNode,
        token: &[u8],
        port: u16,
    ) -> Result<(SocketAddr, bool)> {
        let wire = [
            b"d1:ad2:id20:".as_slice(),
            &ROUTER_ID,
            b"9:info_hash20:",
            &HASH,
            format!("4:porti{port}e5:token{}:", token.len()).as_bytes(),
            token,
            b"e1:q13:announce_peer1:t2:451:y1:qe",
        ]
        .concat();
        node.handle_incoming(&wire, self.0.local_addr()?).await;
        let (from, msg) = self.receive().await?;
        let success = match msg {
            KrpcMessage::Response {
                response: ResponseKind::Ping { .. } | ResponseKind::AnnouncePeer { .. },
                ..
            } => true,
            KrpcMessage::Error {
                code: ERR_PROTOCOL, ..
            } => false,
            other => panic!("unexpected KRPC {other:?}"),
        };
        Ok((from, success))
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0045_tokens() -> Result<()> {
    let remote = Probe::local().await?;
    let mut endpoints = Interfaces::pair("192.0.2.1".parse()?, "192.0.2.2".parse()?)?;
    let began = Instant::now();
    let mut issued = Vec::new();
    for actor in &mut endpoints.nodes {
        issued.push(remote.token(actor).await?);
    }
    let sources = issued
        .iter()
        .zip(&endpoints.nodes)
        .all(|((sender, _), node)| *sender == node.socket.local_addr());
    let mut log = vec![json!({"state":{"sourced":sources}})];
    for round in 0..=2 {
        if round > 0 {
            tokio::time::advance(TOKEN_ROTATE_INTERVAL).await;
            let age = began.elapsed().as_secs() / TOKEN_ROTATE_INTERVAL.as_secs();
            log.push(json!({"action":"rotate","args":[],"state":{"age":age}}));
        }
        for (issuer, (origin, token)) in issued.iter().enumerate() {
            for (via, node) in endpoints.nodes.iter_mut().enumerate() {
                let port = 6800 + log.len() as u16;
                let (from, success) = remote.use_token(node, token, port).await?;
                let stored = node
                    .peer_store
                    .recent(&HASH)
                    .any(|addr| addr.port() == port);
                log.push(json!({"action":"announce","args":[issuer,via],"state":{
                    "sourced":from==node.socket.local_addr(),"owner":from==*origin,"success":success,"stored":stored
                }}));
            }
        }
    }
    trace_model("bep_0045_tokens", 45, log);
    Ok(())
}

// Use two distinct loopback ports to exercise the real KRPC actors even
// when the host has only one local IPv4 address. The operator-facing
// binding policy is checked separately on two different IP addresses.
#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0045_traffic() -> Result<()> {
    let cancel = CancellationToken::new();
    let sockets =
        [0, 1].map(|_| Datagrams::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap());
    let local = sockets.each_ref().map(|socket| socket.local_addr());
    let node = DhtNode::start_all(sockets.into(), cancel.clone())?.unwrap();
    let router = Probe::local().await?;
    let foreign = Probe::local().await?;
    let mut log = vec![
        json!({"state":{"joined":node.bootstrap_contacts().await?.into_iter().next().is_some()}}),
    ];
    let mut identities = HashMap::new();
    let mut home = true;
    let id = NodeId::from(ROUTER_ID);

    let exchange = async {
        node.add_bootstrap_node(router.0.local_addr()?).await?;
        for _ in &local {
            let (via, msg) = router.receive().await?;
            let KrpcMessage::Query {
                transaction_id,
                query:
                    QueryKind::FindNode {
                        id: caller, target, ..
                    },
            } = msg
            else {
                panic!("expected bootstrap")
            };
            home &= caller == target;
            assert!(local.contains(&via));
            assert!(identities.insert(via, caller).is_none());
            router
                .answer(
                    via,
                    transaction_id,
                    ResponseKind::FindNode {
                        id,
                        nodes: Referrals::v4(vec![]),
                    },
                )
                .await?;
        }
        for via in local {
            assert!(!router.barrier(via, identities[&via]).await?);
        }
        let count = node.bootstrap_contacts().await?.into_iter().count();
        log.push(json!({"action":"bootstrap","args":[],"state":{
            "joined": count == 1, "distinct": identities[&local[0]] != identities[&local[1]], "home":home
        }}));

        for (epoch, order) in [(1_u8, [1, 0]), (2, [0, 1])] {
            let mut pending = HashMap::new();
            let mut queried = 0;
            node.announce(HASH, 6881).await?;
            for _ in &local {
                let (via, msg) = router.receive().await?;
                let KrpcMessage::Query {
                    transaction_id,
                    query: QueryKind::GetPeers { id, info_hash, .. },
                } = msg
                else {
                    panic!("expected get_peers")
                };
                assert_eq!(info_hash, HASH);
                assert_eq!(id, identities[&via]);
                queried |= 1 << local.iter().position(|a| *a == via).unwrap();
                assert!(pending.insert(via, transaction_id).is_none());
            }
            log.push(json!({"action":"lookup","args":[],"state":{"queried":queried}}));
            let mut written = 0;
            for (i, via) in local.iter().enumerate() {
                foreign.grant(*via, &pending[via], [0, 9]).await?;
                let swapped = &pending[&local[1 - i]];
                // IDs are random per actor. Equal IDs would be an ordinary response.
                if swapped != &pending[via] {
                    router.grant(*via, swapped, [0, 8]).await?;
                }
                let wrong_sender = foreign.barrier(*via, identities[via]).await?;
                let wrong_tx = router.barrier(*via, identities[via]).await?;
                if wrong_sender || wrong_tx {
                    written |= 1 << i;
                }
            }
            log.push(json!({"action":"crossed","args":[],"state":{"written":written}}));

            for route in order {
                let to = local[route];
                router
                    .grant(to, &pending[&to], [epoch, route as u8])
                    .await?;
                let (via, msg) = router.receive().await?;
                let KrpcMessage::Query {
                    transaction_id,
                    query:
                        QueryKind::AnnouncePeer {
                            id: from,
                            info_hash,
                            port,
                            token,
                            ..
                        },
                } = msg
                else {
                    panic!("expected announce")
                };
                assert_eq!((info_hash, port), (HASH, 6881));
                written |= 1 << local.iter().position(|a| *a == via).unwrap();
                log.push(json!({"action":"reply","args":[route],"state":{
                    "written":written,
                    "same_source":via==to && from==identities[&to] && token.get(1)==Some(&(route as u8)),
                    "fresh":token.first()==Some(&epoch)
                }}));
                router
                    .answer(via, transaction_id, ResponseKind::Ping { id })
                    .await?;
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(5), exchange).await??;
    cancel.cancel();
    trace_model("bep_0045_traffic", 45, log);
    Ok(())
}

#[tokio::test]
async fn bep_0045_bootstrap_reaches_each_home_bucket_through_the_other_family() -> Result<()> {
    use crate::bep::bep_0005::rpc::CompactNodeInfo;
    let cancel = CancellationToken::new();
    let local_v4 = Datagrams::bind("127.0.0.1:0".parse()?)?;
    let local_v6 = [
        Datagrams::bind("[::1]:0".parse()?)?,
        Datagrams::bind("[::1]:0".parse()?)?,
    ];
    let dest = local_v6.each_ref().map(|socket| socket.local_addr());
    let sockets = std::iter::once(local_v4).chain(local_v6).collect();
    let client = DhtNode::start_all(sockets, cancel.clone())?.unwrap();
    let v4 = Probe::local().await?;
    let v6 = Probe(UdpSocket::bind("[::1]:0").await?);
    let contact = CompactNodeInfo {
        id: ROUTER_ID.into(),
        addr: v6.0.local_addr()?,
    };
    let exchange = async {
        client.add_bootstrap_node(v4.0.local_addr()?).await?;
        let (local, msg) = v4.receive().await?;
        let KrpcMessage::Query {
            transaction_id,
            query: QueryKind::FindNode { want, .. },
        } = msg
        else {
            panic!("missing bootstrap")
        };
        let nodes = want.referrals(
            local,
            |ipv6| if ipv6 { vec![contact.clone()] } else { vec![] },
        );
        v4.answer(
            local,
            transaction_id,
            ResponseKind::FindNode {
                id: ROUTER_ID.into(),
                nodes,
            },
        )
        .await?;

        let mut probes = HashMap::new();
        for _ in dest {
            let (via, msg) = v6.receive().await?;
            let KrpcMessage::Query {
                transaction_id,
                query: QueryKind::FindNode { id, target, .. },
            } = msg
            else {
                panic!("missing cross-family bootstrap")
            };
            assert_eq!(id, target);
            assert!(probes.insert(via, (id, transaction_id)).is_none());
        }
        assert_ne!(probes[&dest[0]].0, probes[&dest[1]].0);

        // Only the second path works. It can supply a verified referral
        // even while the first path lacks any known contacts.
        let (id, tx) = probes.remove(&dest[1]).unwrap();
        let nodes = Want::default().referrals(dest[1], |_| vec![]);
        v6.answer(
            dest[1],
            tx,
            ResponseKind::FindNode {
                id: contact.id,
                nodes,
            },
        )
        .await?;
        assert!(!v6.barrier(dest[1], id).await?);
        let lookup = KrpcMessage::Query {
            transaction_id: TransactionId(vec![46]),
            query: QueryKind::FindNode {
                id: ROUTER_ID.into(),
                target: contact.id,
                want: Want::both(),
            },
        };
        v4.0.send_to(&lookup.encode()?, local).await?;
        let (_, response) = v4.receive().await?;
        let KrpcMessage::Response {
            response: ResponseKind::FindNode { nodes, .. },
            ..
        } = response
        else {
            panic!("missing cross-family referral")
        };
        assert_eq!(nodes.contacts(true), &[contact]);
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(3), exchange).await??;
    cancel.cancel();
    Ok(())
}
