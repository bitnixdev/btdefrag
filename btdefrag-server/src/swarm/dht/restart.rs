//! Restart hints must survive temporarily unavailable address families.
//! Exercise the production database, command queues and UDP packets.
use super::*;
use crate::bep::{
    bep_0005::{
        node::DhtNode,
        rpc::{KrpcMessage, QueryKind, ResponseKind},
    },
    bep_0032::Want,
    conformance::trace_model,
};
use crate::protocol::datagram::Datagrams;
use anyhow::ensure;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
};
use tokio::net::UdpSocket;

const LOCAL: [IpAddr; 2] = [
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    IpAddr::V6(Ipv6Addr::LOCALHOST),
];

struct Routers<'a> {
    contacts: RoutingContacts<'a>,
    sockets: [[UdpSocket; 2]; 2],
}

impl<'a> Routers<'a> {
    async fn open(db: &'a OwnDb) -> Result<Self> {
        let bind = |i: usize| UdpSocket::bind((LOCAL[i], 0));
        let sockets = [
            [bind(0).await?, bind(0).await?],
            [bind(1).await?, bind(1).await?],
        ];
        Ok(Self {
            contacts: RoutingContacts::new(db),
            sockets,
        })
    }

    // Distinct UDP ports on the two loopback IPs stand in for multiple
    // interfaces. This bypasses CLI policy without altering host aliases.
    fn client(counts: [usize; 2], quiet: bool) -> Result<DhtHandle> {
        let mut sockets = Vec::new();
        for (ip, count) in LOCAL.into_iter().zip(counts) {
            for _ in 0..count {
                sockets.push(Datagrams::bind(SocketAddr::new(ip, 0))?);
            }
        }
        Ok(DhtNode::start_all_with_mode(sockets, quiet.into(), CancellationToken::new())?.unwrap())
    }

    async fn hints(&self) -> Result<Value> {
        let saved = self.contacts.0.get_setting(CONTACTS).await?;
        let addresses: Vec<SocketAddr> = serde_json::from_str(saved.as_deref().unwrap_or("[]"))?;
        let mut hints = [0; 2];
        for addr in addresses {
            let family = usize::from(addr.is_ipv6());
            ensure!(hints[family] == 0, "stale or duplicate hint");
            hints[family] = 1 + self.sockets[family]
                .iter()
                .position(|s| s.local_addr().unwrap() == addr)
                .unwrap();
        }
        Ok(json!({"ipv4":hints[0],"ipv6":hints[1]}))
    }

    async fn save(&self, versions: [usize; 2]) -> Result<Value> {
        let active = match versions {
            [0, 0] => [1, 1],
            _ => versions.map(|v| usize::from(v != 0)),
        };
        let client = Self::client(active, false)?;
        for (pair, version) in self.sockets.iter().zip(versions) {
            if version == 0 {
                continue;
            }
            let socket = &pair[version - 1];
            client.add_bootstrap_node(socket.local_addr()?).await?;
            let mut bytes = [0; 1024];
            let (len, src) = socket.recv_from(&mut bytes).await?;
            let KrpcMessage::Query { transaction_id, .. } = KrpcMessage::decode(&bytes[..len])?
            else {
                unreachable!()
            };
            let reply = KrpcMessage::Response {
                transaction_id,
                response: ResponseKind::FindNode {
                    id: [version as u8; 20].into(),
                    nodes: Want::default().referrals(src, |_| vec![]),
                },
            };
            socket.send_to(&reply.encode()?, src).await?;
        }
        let expected = versions.into_iter().filter(|&v| v != 0).count();
        while client.bootstrap_contacts().await?.into_iter().count() < expected {
            tokio::task::yield_now().await;
        }
        self.contacts.checkpoint(&client).await?;
        Ok(json!({"action":"save","args":versions,"state":self.hints().await?}))
    }

    async fn restart(&self, counts: [usize; 2], quiet: bool) -> Result<Value> {
        #[derive(serde::Deserialize)]
        struct Header {
            ro: Option<i64>,
        }
        let client = Self::client(counts, quiet)?;
        self.contacts.restore(&client).await?;
        // Each actor has processed its preceding bootstrap commands once
        // the command-channel reply arrives. Bound the loopback reads
        // with a final datagram instead of interpreting timeouts as silence.
        let trusted = client.bootstrap_contacts().await?.into_iter().count();
        let mut probes = [0; 2];
        let mut identities = HashSet::new();
        let mut sources = HashSet::new();
        let mut marked = 0;
        let mut home = true;
        for (family, pair) in self.sockets.iter().enumerate() {
            for socket in pair {
                socket.send_to(b"end", socket.local_addr()?).await?;
                let mut bytes = [0; 1024];
                loop {
                    let (len, src) = socket.recv_from(&mut bytes).await?;
                    let packet = &bytes[..len];
                    if packet == b"end" {
                        break;
                    }
                    let KrpcMessage::Query {
                        query: QueryKind::FindNode { id, target, .. },
                        ..
                    } = KrpcMessage::decode(packet)?
                    else {
                        unreachable!()
                    };
                    probes[family] += 1;
                    identities.insert(id);
                    home &= id == target && sources.insert(src);
                    marked +=
                        usize::from(serde_bencode::from_bytes::<Header>(packet)?.ro == Some(1));
                }
            }
        }
        Ok(
            json!({"action":"restart","args":[counts[0],counts[1],quiet],"state":{
                "probes4":probes[0],"probes6":probes[1],"identities":identities.len(),"home":home,"trusted":trusted,"marked":marked
            }}),
        )
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0045_restart() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let db = OwnDb::connect_in_memory().await?;
        let routers = Routers::open(&db).await?;
        let mut trace = vec![json!({"state":routers.hints().await?})];
        for generation in [[0, 0], [0, 1], [1, 0], [2, 2], [2, 0], [0, 1], [0, 0]] {
            trace.push(routers.save(generation).await?);
            for v4 in 0..=2 {
                for v6 in 0..=2 {
                    if v4 + v6 != 0 {
                        for quiet in [false, true] {
                            trace.push(routers.restart([v4, v6], quiet).await?);
                        }
                    }
                }
            }
        }
        trace_model("bep_0045_restart", 45, trace);
        Ok(())
    })
    .await?
}
