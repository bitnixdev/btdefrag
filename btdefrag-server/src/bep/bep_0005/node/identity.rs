//! Exercise the same transaction, KRPC decoding and identity logic as the
//! socket loop. Public endpoints here are packet metadata only. No requests
//! leave the test process.
use super::*;
use crate::bep::conformance::trace_model;
use serde_json::json;

#[derive(Clone, Copy)]
enum Packet {
    Reply,
    Error,
    Unsolicited,
    OtherPort,
    WrongMethod,
    Expired,
    NoHint,
}

impl Packet {
    async fn deliver(self, node: &mut DhtNode, source: SocketAddr, claim: IpAddr) -> Result<()> {
        let tid = TransactionId(vec![0x42, 0x24]);
        let id = NodeId::from([0x31; 20]).bound_to(source.ip());
        let mut addr = source;
        if matches!(self, Self::OtherPort) {
            addr.set_port(9000);
        }
        if !matches!(self, Self::Unsolicited) {
            node.pending_queries.insert(
                tid.clone(),
                PendingQuery {
                    node_id: Some(id),
                    addr,
                    sent_at: Instant::now(),
                    query: QueryKind::FindNode {
                        id: node.own_id,
                        target: node.own_id,
                        want: Want::default(),
                    },
                    lookup: None,
                },
            );
        }
        if matches!(self, Self::Expired) {
            tokio::time::advance(TRANSACTION_TIMEOUT).await;
        }
        let packet = match self {
            Self::Error | Self::OtherPort | Self::Expired => KrpcMessage::Error {
                transaction_id: tid.clone(),
                code: ERR_PROTOCOL,
                message: "unrecognized id".into(),
            },
            _ => KrpcMessage::Response {
                transaction_id: tid.clone(),
                response: if matches!(self, Self::WrongMethod) {
                    ResponseKind::Ping { id }
                } else {
                    ResponseKind::FindNode {
                        id,
                        nodes: Want::default().referrals(source, |_| vec![]),
                    }
                },
            },
        };
        let report = (!matches!(self, Self::NoHint)).then_some(SocketAddr::new(claim, 6881));
        node.handle_incoming(&packet.encode_for(report)?, source)
            .await;
        node.pending_queries.remove(&tid);
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0042_consensus() -> Result<()> {
    for (bind, first, alias, second, claims) in [
        (
            "127.0.0.1:0",
            "124.31.75.21",
            "124.31.75.22",
            "21.75.31.124",
            ["65.23.51.170", "84.124.73.14"],
        ),
        (
            "[::1]:0",
            "2606:4700:1ab:92fe::1",
            "2606:4700:1ab:80::2",
            "2001:4860:abcd:5555::1",
            ["2404:6800:4001::1", "2a01:4f8:1::1"],
        ),
    ] {
        let seed = NodeId::from([0x44; 20]);
        let socket = UdpSocket::bind(bind).await?;
        let (mut node, _route) = DhtNode::bound(socket.try_into()?, seed, CancellationToken::new());
        let contacts = node.routing_table.clone();
        let [first, alias, second] =
            [first, alias, second].map(|ip| SocketAddr::new(ip.parse().unwrap(), 6881));
        let claims = claims.map(|ip| ip.parse().unwrap());
        let observe = |node: &DhtNode| {
            let bound = if node.own_id == seed {
                0
            } else {
                claims
                    .iter()
                    .position(|ip| node.own_id.valid_for(*ip))
                    .expect("unrecognized DHT binding")
                    + 1
            };
            json!({"bound":bound})
        };
        let mut log = vec![json!({"state":observe(&node)})];
        for reporter in [first, alias] {
            Packet::Reply
                .deliver(&mut node, reporter, claims[0])
                .await?;
            log.push(json!({"action":"report","args":[false,1],"state":observe(&node)}));
        }
        for stray in [
            Packet::Unsolicited,
            Packet::OtherPort,
            Packet::WrongMethod,
            Packet::Expired,
            Packet::NoHint,
        ] {
            stray.deliver(&mut node, second, claims[0]).await?;
            log.push(json!({"action":"stray","args":[],"state":observe(&node)}));
        }
        for (source, packet, choice) in [
            (second, Packet::Error, 1usize),
            (second, Packet::Reply, 2),
            (alias, Packet::Error, 2),
            (first, Packet::Reply, 2),
            (second, Packet::Reply, 1),
            (first, Packet::Reply, 1),
        ] {
            let previous = node.own_id;
            packet
                .deliver(&mut node, source, claims[choice - 1])
                .await?;
            if previous.valid_for(claims[choice - 1]) {
                assert_eq!(previous, node.own_id);
            }
            log.push(
                json!({"action":"report","args":[source==second,choice],"state":observe(&node)}),
            );
        }
        trace_model("bep_0042_consensus", 42, log);
        // A partner reading the original shared table must still see all
        // live respondents, including the first contact before rebinding.
        let known: Vec<_> = contacts
            .lookup_seeds(&seed)
            .into_iter()
            .map(|(_, addr)| addr)
            .collect();
        assert_eq!(known.len(), 3);
        assert!(
            [first, alias, second]
                .iter()
                .all(|peer| known.contains(peer))
        );
    }
    Ok(())
}

#[tokio::test]
async fn unbound_remote_can_still_announce_but_cannot_become_a_routing_contact() -> Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let (mut node, _route) = DhtNode::bound(
        socket.try_into()?,
        NodeId::from([0x44; 20]),
        CancellationToken::new(),
    );
    let addr = "124.31.75.21:6811".parse()?;
    let id = NodeId::from([0x11; 20]);
    node.routing_table
        .apply(RoutingEvent::NodeResponded { id, addr });
    assert!(node.routing_table.is_empty());
    let info_hash = [0x77; 20];
    let tid = TransactionId(b"42".to_vec());
    let KrpcMessage::Response {
        response: ResponseKind::GetPeers { token, .. },
        ..
    } = node.answer(
        tid.clone(),
        QueryKind::GetPeers {
            options: Default::default(),
            id,
            info_hash,
            want: Want::default(),
        },
        addr,
    )
    else {
        panic!("missing token")
    };
    let reply = node.answer(
        tid,
        QueryKind::AnnouncePeer {
            seed: false,
            id,
            info_hash,
            port: 0,
            token,
            implied_port: true,
        },
        addr,
    );
    assert!(matches!(
        reply,
        KrpcMessage::Response {
            response: ResponseKind::AnnouncePeer { .. },
            ..
        }
    ));
    assert!(node.peer_store.recent(&info_hash).eq([addr]));
    assert!(node.routing_table.is_empty());
    Ok(())
}

#[test]
fn malformed_or_nested_hints_cannot_vote_or_discard_an_otherwise_usable_reply() -> Result<()> {
    let reply = b"1:rd2:id20:abcdefghij01234567892:ip6:abcdefe1:t2:421:y1:re";
    for bytes in (0..=19)
        .map(|width| vec![42; width])
        .chain([vec![0; 6], vec![0; 18]])
    {
        let mut wire = format!("d2:ip{}:", bytes.len()).into_bytes();
        wire.extend_from_slice(&bytes);
        wire.extend_from_slice(reply);
        let (msg, report) = KrpcMessage::received(&wire)?;
        assert!(matches!(msg, KrpcMessage::Response { .. }));
        assert_eq!(
            report.is_some(),
            matches!(bytes.len(), 6 | 18) && bytes[0] != 0
        );
    }
    let mut nested = vec![b'd'];
    nested.extend_from_slice(reply);
    assert_eq!(KrpcMessage::received(&nested)?.1, None);
    Ok(())
}
