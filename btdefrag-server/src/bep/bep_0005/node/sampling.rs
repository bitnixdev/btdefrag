//! Exercise actual KRPC response packing, expiry and endpoint-specific timeouts.
use super::*;
use crate::bep::{bep_0005::rpc::CompactNodeInfo, conformance::trace_model};
use serde_bencode::value::Value::{self, Bytes, Dict, Int};
use serde_json::json;
use std::collections::HashSet;

#[tokio::test(start_paused = true)]
async fn sampling_follows_peer_expiry_while_target_only_changes_referrals() -> Result<()> {
    use btdefrag_proto::btdefrag::DhtSampleResponse;
    let listener = UdpSocket::bind("127.0.0.1:0").await?;
    let (mut dht, _handle) = DhtNode::with_socket(listener, CancellationToken::new())?;
    let requester = "127.0.0.1:1440".parse()?;
    for b in [1u8, 2] {
        dht.routing_table.apply(RoutingEvent::NodeResponded {
            id: NodeId::from([b; 20]),
            addr: SocketAddr::new([127, 0, 0, b].into(), 6881),
        });
        dht.peer_store.announce([b; 20], requester);
    }
    let sample = |dht: &mut DhtNode, key: u8| -> Result<DhtSampleResponse> {
        let target = NodeId::from([key; 20]);
        let packet = dht.answer(
            TransactionId(vec![key]),
            QueryKind::SampleInfoHashes {
                id: NodeId::from([7; 20]),
                target,
                want: Want::default(),
            },
            requester,
        );
        let KrpcMessage::Response {
            response: ResponseKind::SampleInfoHashes(page),
            ..
        } = KrpcMessage::decode(&packet.encode_for(Some(requester))?)?
        else {
            anyhow::bail!("missing samples")
        };
        Ok(page.into())
    };
    for key in [1, 2] {
        let mut report = sample(&mut dht, key)?;
        report.samples.sort();
        assert_eq!(report.contacts[0].node_id, hex::encode([key; 20]));
        assert_eq!(report.num, 2);
        assert_eq!(report.samples, ["01".repeat(20), "02".repeat(20)]);
    }
    tokio::time::advance(PEER_TTL - Duration::from_secs(1)).await;
    dht.peer_store.announce([2; 20], requester);
    tokio::time::advance(Duration::from_secs(1)).await;
    // No periodic cleanup ran. The response still excludes expired keys.
    let report = sample(&mut dht, 1)?;
    assert_eq!(report.num, 1);
    assert_eq!(report.samples, ["02".repeat(20)]);
    tokio::time::advance(PEER_TTL).await;
    let empty = sample(&mut dht, 2)?;
    assert_eq!(empty.num, 0);
    assert!(empty.samples.is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn sampling_releases_a_timeout_without_waiting_for_an_interval() -> Result<()> {
    let (mut dht, _handle) = DhtNode::with_socket(
        UdpSocket::bind("127.0.0.1:0").await?,
        CancellationToken::new(),
    )?;
    let remote = UdpSocket::bind("127.0.0.1:0").await?;
    let addr = remote.local_addr()?;
    let (reply, rx) = oneshot::channel();
    dht.handle_command(DhtCommand::SampleInfoHashes {
        addr,
        target: NodeId::generate(),
        reply,
    })
    .await;
    assert_eq!(dht.pending_queries.len(), 1);
    tokio::time::advance(TRANSACTION_TIMEOUT).await;
    dht.cleanup_transactions().await;
    assert!(dht.pending_queries.is_empty());
    assert!(rx.await?.unwrap_err().to_string().contains("timed out"));
    let (reply, _result) = oneshot::channel();
    dht.handle_command(DhtCommand::SampleInfoHashes {
        addr,
        target: NodeId::generate(),
        reply,
    })
    .await;
    assert_eq!(dht.pending_queries.len(), 1);
    Ok(())
}

/// Determine the true capacity by serializing a candidate string of each
/// length in the observed envelope. Preserve both referral arrays and ip.
#[test]
#[ignore = "requires spock"]
fn spock_bep_0051_budget() -> Result<()> {
    let mut trace = vec![];
    for via in ["127.0.0.1:1917", "[::1]:1917"] {
        let via = via.parse::<SocketAddr>()?;
        for routes in [0, 8] {
            let contacts = Want::both().referrals(via, |ipv6| {
                (1..=routes)
                    .map(|b| CompactNodeInfo {
                        id: NodeId::from([b; 20]),
                        addr: if ipv6 { "[::1]:1221" } else { "127.0.0.1:1321" }
                            .parse()
                            .unwrap(),
                    })
                    .collect()
            });
            for width in [1, 90, 99, 100, 254, 320] {
                for (store, total) in [("none", 0u8), ("some", 3), ("large", 120)] {
                    let response = KrpcMessage::Response {
                        transaction_id: TransactionId(vec![7; width]),
                        response: ResponseKind::SampleInfoHashes(NodeSample::draw(
                            NodeId::from([44; 20]),
                            contacts.clone(),
                            (0..total).map(|i| [i; 20]),
                        )),
                    };
                    let encoded = response.encode_for(Some(via))?;
                    let mut envelope: Value = serde_bencode::from_bytes(&encoded)?;
                    let Dict(dict) = &mut envelope else {
                        unreachable!()
                    };
                    assert_eq!(
                        dict[b"ip".as_slice()],
                        Bytes(CompactPeerInfo { addr: via }.encode())
                    );
                    assert_eq!(dict[b"t".as_slice()], Bytes(vec![7; width]));
                    let Dict(body) = dict.get_mut(b"r".as_slice()).unwrap() else {
                        unreachable!()
                    };
                    assert_eq!(Referrals::try_from(&*body)?, contacts);
                    let Int(count) = body[b"num".as_slice()] else {
                        unreachable!()
                    };
                    let Bytes(packed) = &body[b"samples".as_slice()] else {
                        unreachable!()
                    };
                    let (hashes, tail) = packed.as_chunks::<20>();
                    let distinct = hashes.iter().collect::<HashSet<_>>().len() == hashes.len();
                    let bounded = encoded.len() <= MAX_PAYLOAD
                        && tail.is_empty()
                        && hashes.iter().all(|h| h[0] < total && *h == [h[0]; 20]);
                    let state = json!({"returned":hashes.len(),"count":count,"distinct":distinct,"bounded":bounded});
                    let space = (0..=50)
                        .rev()
                        .find(|size| {
                            let Dict(dict) = &mut envelope else {
                                unreachable!()
                            };
                            let Dict(body) = dict.get_mut(b"r".as_slice()).unwrap() else {
                                unreachable!()
                            };
                            body.insert(b"samples".to_vec(), Bytes(vec![0; size * 20]));
                            serde_bencode::to_bytes(&envelope).unwrap().len() <= MAX_PAYLOAD
                        })
                        .expect("metadata fits");
                    if trace.is_empty() {
                        trace.push(json!({"state":state}));
                    }
                    trace.push(json!({"action":"draw","args":[space,store],"state":state}));
                }
            }
        }
    }
    trace_model("bep_0051_budget", 51, trace);
    Ok(())
}
