//! BEP 33 and 45 share a read-only caller. Distinct local sockets own
//! independent stores and routing tables. Observe real loopback traffic.
use super::*;
use crate::bep::conformance::trace_model;
use btdefrag_proto::btdefrag::SwarmEstimate;
use serde_json::{Value as Json, json};

const TOPIC: [u8; 20] = [0x42; 20];

struct Listeners {
    handle: DhtHandle,
    stop: CancellationToken,
    responder: UdpSocket,
    remote: NodeId,
}

impl Drop for Listeners {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Listeners {
    async fn open(saved: [u8; 2], responses: [&str; 2]) -> Result<Self> {
        let stop = CancellationToken::new();
        let responder = UdpSocket::bind("127.0.0.1:0").await?;
        let remote = NodeId::from([0x55; 20]);
        let mut routes = Vec::new();
        for (index, (record, response)) in saved.into_iter().zip(responses).enumerate() {
            let socket = Datagrams::bind("127.0.0.1:0".parse()?)?;
            let id = NodeId::from([index as u8 + 1; 20]);
            let (mut node, route) = DhtNode::bound(socket, id, stop.clone());
            if record != 0 {
                let addr = SocketAddr::from(([192, 0, 2, record], 6881 + index as u16));
                node.peer_store.record(TOPIC, addr, record != 3);
            }
            if response != "NoRoute" {
                node.routing_table.apply(RoutingEvent::NodeResponded {
                    id: remote,
                    addr: responder.local_addr()?,
                });
            }
            tokio::spawn(node.run());
            routes.push(route);
        }
        let handle = DhtHandle {
            nodes: routes.into(),
            mode: Default::default(),
            peer_sources: None,
            scrapes: Default::default(),
        };
        Ok(Self {
            handle,
            stop,
            responder,
            remote,
        })
    }

    async fn observe(&self, responses: [&str; 2]) -> Result<Json> {
        let mut packet = [0; 1024];
        let mut contacted = [false; 2];
        let query = self.handle.scrape(TOPIC);
        tokio::pin!(query);
        let answer = loop {
            tokio::select! {
                result=&mut query=>break result,
                received=self.responder.recv_from(&mut packet)=>{
                    let (len,from)=received?;
                    let index=self.handle.nodes.iter().position(|route|route.local==from).unwrap();
                    assert!(!contacted[index],"duplicate probe from one address");
                    contacted[index]=true;
                    let KrpcMessage::Query{transaction_id,query:QueryKind::GetPeers{options,info_hash,..}}=KrpcMessage::decode(&packet[..len])? else{unreachable!()};
                    assert_eq!(options,PeerQuery::SCRAPE);
                    assert_eq!(info_hash,TOPIC);
                    let reply=match responses[index]{
                        "KrpcError"=>KrpcMessage::Error{transaction_id,code:201,message:"busy".into()},
                        "ZeroRow"=>KrpcMessage::Response{transaction_id,response:ResponseKind::FindNode{id:self.remote,nodes:Referrals::v4(vec![])}},
                        "RemotePeer"=>KrpcMessage::Response{transaction_id,response:ResponseKind::GetPeers{id:self.remote,token:vec![],filters:None,nodes:Default::default(),values:vec![CompactPeerInfo{addr:"192.0.2.1:6881".parse()?}]}},
                        _=>panic!("query without a route"),
                    };
                    self.responder.send_to(&reply.encode()?,from).await?;
                }
            }
        };
        let available = answer.is_ok();
        let counts = answer.map(SwarmEstimate::from).unwrap_or_default();
        Ok(
            json!({"first":contacted[0],"second":contacted[1],"available":available,
        "seeds":counts.seeds.round() as u64,"peers":counts.peers.round() as u64}),
        )
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0033_listeners() -> Result<()> {
    let none = ["NoRoute"; 2];
    let initial = Listeners::open([0, 0], none).await?.observe(none).await?;
    let mut rows = vec![json!({"state":initial})];
    for saved in [[1, 0], [0, 1]] {
        let state = Listeners::open(saved, none).await?.observe(none).await?;
        rows.push(
            json!({"action":"scrape","args":[saved[0],saved[1],none[0],none[1]],"state":state}),
        );
    }
    let kinds = ["NoRoute", "KrpcError", "ZeroRow", "RemotePeer"];
    for saved in [
        [1, 0],
        [0, 1],
        [1, 1],
        [1, 2],
        [2, 1],
        [3, 2],
        [0, 0],
        [3, 3],
        [3, 0],
        [0, 3],
    ] {
        for first in kinds {
            for second in kinds {
                let responses = [first, second];
                let pair = Listeners::open(saved, responses).await?;
                let state =
                    tokio::time::timeout(Duration::from_secs(2), pair.observe(responses)).await??;
                rows.push(json!({"action":"scrape","args":[saved[0],saved[1],first,second],"state":state}));
            }
        }
    }
    trace_model("bep_0033_listeners", 33, rows);
    Ok(())
}

// 32 filled K-buckets. Prefixes get closer to the local ID with each
// group of eight. The synthetic table is never attached to a socket.
#[test]
#[ignore = "requires spock"]
fn spock_bep_0033_expansion() {
    let target = NodeId::from([0; 20]);
    let table = SharedTable::new(target);
    for prefix in 0..32 {
        for slot in 0..8 {
            let mut bytes = [0u8; 20];
            bytes[prefix / 8] = 0x80 >> (prefix % 8);
            bytes[19] = slot as u8;
            let rank = (31 - prefix) * 8 + slot + 1;
            let addr = SocketAddr::from(([127, 0, 0, 1], 10000 + rank as u16));
            table.apply(RoutingEvent::NodeResponded {
                id: NodeId::from(bytes),
                addr,
            });
        }
    }
    let mut newcomer = [0; 20];
    newcomer[19] = 1;
    let closer = (
        NodeId::from(newcomer),
        SocketAddr::from(([127, 0, 0, 1], 10000)),
    );
    let mut rows = vec![json!({"state":{"sent":[],"learned":false}})];
    for referral in [false, true] {
        for writes in [true, false] {
            let initial = table.storage_candidates(&target);
            let mut lookup = IterativeLookup::new(target, initial).for_storage();
            let mut actions = lookup.start();
            let mut learned = false;
            while let Some(LookupAction::SendQuery { id, addr }) = actions.pop() {
                let rank = addr.port() - 10000;
                learned |= id == closer.0;
                let nodes = if referral && rank == 1 {
                    vec![closer]
                } else {
                    Vec::new()
                };
                let token = (writes || rank != 1).then(|| rank.to_be_bytes().to_vec());
                actions.extend(lookup.apply(LookupEvent::Response {
                    from_id: id,
                    nodes,
                    peers: vec![],
                    token,
                }));
            }
            assert!(lookup.is_converged());
            let sent = lookup
                .announcements()
                .map(|(_, addr, token)| {
                    let rank = addr.port() - 10000;
                    assert_eq!(token, rank.to_be_bytes());
                    rank
                })
                .collect::<Vec<_>>();
            rows.push(json!({"action":"look","args":[referral,writes],"state":{"sent":sent,"learned":learned}}));
        }
    }
    trace_model("bep_0033_expansion", 33, rows);
}
