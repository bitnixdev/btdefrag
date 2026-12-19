//! Two loopback sockets with distinct IDs and routing tables. One or both
//! can reach a store. The second can hold an independent live revision.
use super::*;
use crate::bep::conformance::trace_model;
use serde_bencode::value::Value;
use serde_json::json;

struct Trial {
    first: bool,
    online: bool,
    local: i64,
}

impl Trial {
    async fn exchange(&self, op: u8, first_reply: Option<u8>) -> Result<serde_json::Value> {
        let cancel = CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        let actor = |byte| -> Result<_> {
            let socket = Datagrams::bind("127.0.0.1:0".parse()?)?;
            Ok(DhtNode::bound(
                socket,
                NodeId::from([byte; 20]),
                cancel.clone(),
            ))
        };
        let (mut server, _) = actor(3)?;
        let (active, route) = actor(1)?;
        let (mut idle, other) = actor(2)?;
        let revision =
            |seq| MutableItem::sign(&[8; 32], b"news", seq, format!("i{seq}e").as_bytes());
        let remember = |node: &mut DhtNode, seq| {
            let item = Item::Mutable(revision(seq)?);
            node.items.apply(
                node.socket.local_addr().ip(),
                &item.proposal(None),
                true,
                |_| true,
            )
        };
        remember(&mut server, 1)?;
        if self.local >= 0 {
            remember(&mut idle, self.local)?;
        }
        if self.online {
            active.routing_table.apply(RoutingEvent::NodeResponded {
                id: server.own_id,
                addr: server.socket.local_addr(),
            });
        }
        if first_reply.is_some() {
            idle.routing_table.apply(RoutingEvent::NodeResponded {
                id: server.own_id,
                addr: server.socket.local_addr(),
            });
        }
        let routes = if self.first {
            [route, other]
        } else {
            [other, route]
        };
        let handle = DhtHandle {
            nodes: Arc::new(routes),
            mode: Default::default(),
            peer_sources: None,
            scrapes: Default::default(),
        };
        tokio::spawn(active.run());
        tokio::spawn(idle.run());
        let next = revision(2)?;
        let operation = async {
            if op == 2 {
                Ok::<_, anyhow::Error>(
                    handle
                        .put_mutable(&next, Some(1))
                        .await
                        .map(|n| n as i64)
                        .unwrap_or(-1),
                )
            } else {
                let found = handle
                    .get_mutable(next.public_key(), next.salt(), (op == 1).then_some(1))
                    .await?;
                Ok(found.map(|item| item.sequence()).unwrap_or(-1))
            }
        };
        tokio::pin!(operation);
        let mut retried = false;
        let mut get = -1;
        let mut put = -1;
        let mut packet = [0u8; 1500];
        let value = loop {
            let (len, source) = tokio::select! {
                result = &mut operation => break result?,
                result = server.socket.recv_from(&mut packet) => result?,
            };
            let via = handle
                .nodes
                .iter()
                .position(|route| route.local == source)
                .unwrap() as i64;
            let bytes = &packet[..len];
            match KrpcMessage::decode(bytes)? {
                KrpcMessage::Query {
                    transaction_id,
                    query: QueryKind::ItemGet { .. },
                } => {
                    if get >= 0 {
                        assert_eq!((get, via), (0, 1));
                        retried = true;
                    }
                    get = via;
                    if via == 0
                        && let Some(response) = first_reply
                    {
                        let reply = match response {
                            0 => KrpcMessage::Error {
                                transaction_id,
                                code: 204,
                                message: "Unknown method".into(),
                            },
                            1 => KrpcMessage::Response {
                                transaction_id,
                                response: ResponseKind::Item {
                                    id: server.own_id,
                                    token: server.announce_tokens.generate_token(&source),
                                    nodes: Want::both().referrals(source, |_| Vec::new()),
                                    content: Content::default(),
                                },
                            },
                            _ => {
                                server.handle_incoming(bytes, source).await;
                                continue;
                            }
                        };
                        server.send_krpc(&reply, source).await;
                        continue;
                    }
                }
                KrpcMessage::Query {
                    query: QueryKind::ItemPut { .. },
                    ..
                } => {
                    assert_eq!(put, -1);
                    put = via;
                }
                _ => {}
            }
            server.handle_incoming(bytes, source).await;
        };
        let fields = server.items.resolve(&next.target(), None).metadata();
        let Some(Value::Int(stored)) = fields.get(b"seq".as_slice()) else {
            anyhow::bail!("lost stored revision")
        };
        Ok(json!({"value":value,"get":get,"put":put,"stored":stored,"retried":retried}))
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0044_listeners() -> Result<()> {
    let empty = Trial {
        first: true,
        online: false,
        local: -1,
    };
    let mut log = vec![json!({"state":empty.exchange(0,None).await?})];
    for first in [false, true] {
        for online in [false, true] {
            for local in [0, 1, 2, 3, -1] {
                let trial = Trial {
                    first,
                    online,
                    local,
                };
                for op in 0..=2 {
                    let state =
                        tokio::time::timeout(Duration::from_secs(4), trial.exchange(op, None))
                            .await??;
                    log.push(
                        json!({"action":"trial","args":[first,online,local,op],"state":state}),
                    );
                }
            }
        }
    }
    let both = Trial {
        first: true,
        online: true,
        local: -1,
    };
    for answer in 0..=2 {
        for write in [false, true] {
            let state = tokio::time::timeout(
                Duration::from_secs(4),
                both.exchange(if write { 2 } else { 0 }, Some(answer)),
            )
            .await??;
            log.push(json!({"action":"route","args":[answer,write],"state":state}));
        }
    }
    trace_model("bep_0044_listeners", 44, log);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn bep_0044_live_immutable_is_readable_locally_without_granting_a_write_token() -> Result<()>
{
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let socket = Datagrams::bind("127.0.0.1:0".parse()?)?;
    let (mut node, route) = DhtNode::bound(socket, NodeId::from([4; 20]), cancel);
    let data = ImmutableItem::try_from(b"d1:xi4ee".as_slice())?;
    let item = Item::Immutable(data.clone());
    node.items
        .apply(route.local.ip(), &item.proposal(None), true, |_| true)?;
    let handle = DhtHandle {
        nodes: Arc::new([route]),
        mode: Default::default(),
        peer_sources: None,
        scrapes: Default::default(),
    };
    tokio::spawn(node.run());
    assert_eq!(
        handle.get_immutable(data.target()).await?.as_ref(),
        Some(&data)
    );
    assert!(handle.put_immutable(&data).await.is_err());
    tokio::time::advance(Duration::from_secs(7200)).await;
    assert!(handle.get_immutable(data.target()).await?.is_none());
    Ok(())
}
