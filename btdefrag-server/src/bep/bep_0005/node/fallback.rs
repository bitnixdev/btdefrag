//! Ordinary get_peers must survive a missed contact without advertising a
//! larger neighborhood to other nodes. Only rank nine has both peer families.
use super::*;
use crate::bep::conformance::trace_model;
use serde_json::json;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0005_fallback() -> Result<()> {
    let mut trace = Vec::new();
    let mut packet = [0; MAX_PAYLOAD];
    let topic = [0; 20];
    let v4 = "192.0.2.1:6881".parse::<SocketAddr>()?;
    let v6 = "[2001:db8::1]:6882".parse::<SocketAddr>()?;
    for missing in 0..=8 {
        let (mut node, _route) = DhtNode::bound(
            Datagrams::bind("127.0.0.1:0".parse()?)?,
            NodeId::from(topic),
            CancellationToken::new(),
        );
        let mut routers = Vec::new();
        for rank in 1..=9 {
            let router = UdpSocket::bind("127.0.0.1:0").await?;
            node.routing_table.apply(RoutingEvent::NodeResponded {
                id: NodeId::from([rank; 20]),
                addr: router.local_addr()?,
            });
            routers.push(router);
        }
        let advertised: Vec<_> = node
            .routing_table
            .referrals(&NodeId::from(topic))
            .iter()
            .map(|contact| contact.id[0])
            .collect();
        if trace.is_empty() {
            trace.push(json!({"state":{"advertised":advertised, "contacted":[], "lost":0,"ipv4":false,"ipv6":false}}));
        }
        let (reply, result) = oneshot::channel();
        node.handle_command(DhtCommand::GetPeers {
            info_hash: topic,
            options: PeerQuery::default(),
            reply,
        })
        .await;
        let mut contacted = HashSet::new();
        let mut lost = 0;
        while let Some(next) = node
            .pending_queries
            .values()
            .min_by_key(|pending| pending.node_id.unwrap()[0])
        {
            let id = next.node_id.unwrap();
            let rank = id[0];
            assert!(contacted.insert(rank));
            let addr = next.addr;
            let (len, source) = tokio::time::timeout(
                Duration::from_secs(2),
                routers[usize::from(rank - 1)].recv_from(&mut packet),
            )
            .await??;
            assert_eq!(source, node.socket.local_addr());
            let KrpcMessage::Query {
                transaction_id,
                query: QueryKind::GetPeers { info_hash, .. },
            } = KrpcMessage::decode(&packet[..len])?
            else {
                unreachable!()
            };
            assert_eq!(info_hash, topic);
            if rank == missing {
                node.fail_query(&transaction_id, true).await;
                lost = rank;
                continue;
            }
            let values = if rank == 9 {
                [v4, v6].map(|addr| CompactPeerInfo { addr }).to_vec()
            } else {
                Vec::new()
            };
            let response = KrpcMessage::Response {
                transaction_id,
                response: ResponseKind::GetPeers {
                    id,
                    token: vec![rank],
                    nodes: Referrals::v4(Vec::new()),
                    filters: None,
                    values,
                },
            };
            node.handle_incoming(&response.encode()?, addr).await;
        }
        let peers = tokio::time::timeout(Duration::from_secs(2), result).await??;
        trace.push(json!({
            "action":"lookup","args":[missing],
            "state":{"advertised":advertised,"contacted":contacted,"lost":lost,
            "ipv4":peers.contains(&v4),"ipv6":peers.contains(&v6)}
        }));
    }
    trace_model("bep_0005_fallback", 5, trace);
    Ok(())
}
