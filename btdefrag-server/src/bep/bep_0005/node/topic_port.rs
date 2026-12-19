//! BEP 50 discovery goes through ordinary BEP 5 token handling. A
//! loopback UDP relay changes the source port without editing any packet.
use super::*;
use crate::bep::{bep_0044::MutableTarget, bep_0050::Subscription, conformance};
use serde_json::json;
use tokio::{sync::watch, time::timeout};

struct Path(Option<UdpSocket>);

impl Path {
    async fn deliver(&self, recipient: &mut DhtNode) -> Result<KrpcMessage> {
        let mut bytes = [0; MAX_PACKET_SIZE];
        if let Some(relay) = &self.0 {
            let n = relay.recv(&mut bytes).await?;
            relay
                .send_to(&bytes[..n], recipient.socket.local_addr())
                .await?;
        }
        let (n, from) = recipient.socket.recv_from(&mut bytes).await?;
        recipient.handle_incoming(&bytes[..n], from).await;
        KrpcMessage::decode(&bytes[..n])
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0050_port() -> Result<()> {
    let mut observations = Vec::new();
    let bind = "127.0.0.1:0";
    for translated in [true, false] {
        for service in ["Shared", "Peer", "Topic"] {
            let (mut publisher, _) =
                DhtNode::with_socket(UdpSocket::bind(bind).await?, CancellationToken::new())?;
            let (mut router, _) =
                DhtNode::with_socket(UdpSocket::bind(bind).await?, CancellationToken::new())?;
            let relay = UdpSocket::bind(bind).await?;
            let local = publisher.socket.local_addr().port();
            let external = relay.local_addr()?.port();
            let tcp = (6881..=6883)
                .find(|p| ![local, external].contains(p))
                .unwrap();
            let via = if translated {
                relay.local_addr()?
            } else {
                router.socket.local_addr()
            };
            let path = Path(translated.then_some(relay));
            publisher.routing_table.apply(RoutingEvent::NodeResponded {
                id: router.own_id,
                addr: via,
            });
            let owner = MutableTarget::salted([5; 32], b"ports")?;
            let info_hash = owner.target();
            if observations.is_empty() {
                observations
                    .push(json!({"state":{"stored":router.peer_store.live(&info_hash).count()}}));
            }
            let (updates, _watch) = watch::channel(None);
            if service == "Topic" {
                publisher
                    .subscribe_to(Subscription::Follow { owner, updates })
                    .await?;
            } else {
                publisher
                    .handle_command(DhtCommand::Announce {
                        info_hash,
                        port: if service == "Shared" { local } else { tcp },
                        seed: service == "Shared",
                    })
                    .await;
            }
            let announce = timeout(Duration::from_secs(2), async {
                let lookup = path.deliver(&mut router).await?;
                assert!(matches!(
                    lookup,
                    KrpcMessage::Query { query: QueryKind::GetPeers { info_hash: h, .. }, .. }
                        if h == info_hash
                ));
                path.deliver(&mut publisher).await?;
                path.deliver(&mut router).await
            })
            .await??;
            let KrpcMessage::Query {
                query:
                    QueryKind::AnnouncePeer {
                        port, implied_port, ..
                    },
                ..
            } = announce
            else {
                panic!("missing announcement")
            };
            let classify = |port| {
                [0, local, tcp, external]
                    .iter()
                    .position(|p| *p == port)
                    .unwrap()
            };
            let mut endpoints = router.peer_store.live(&info_hash);
            let (endpoint, seed) = endpoints.next().expect("one token-authorized record");
            assert!(endpoints.next().is_none());
            observations.push(json!({"action":"announce","args":[service,translated],"state":{
                "implied":implied_port,"declared":classify(port),"stored":classify(endpoint.port()),"seed":seed
            }}));
        }
    }
    conformance::trace_model("bep_0050_port", 50, observations);
    Ok(())
}
