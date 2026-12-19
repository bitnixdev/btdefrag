use super::*;
use crate::bep::{
    bep_0005::{
        node::DhtNode,
        rpc::{KrpcMessage, QueryKind, ResponseKind, TransactionId},
    },
    conformance::trace_model,
};
use btdefrag_proto::btdefrag::{DhtSampleRequest, DhtSampleResponse};
use serde_bencode::value::Value::{Bytes, Dict, Int};
use serde_json::json;
use tokio::{
    net::UdpSocket,
    time::{advance, timeout},
};
use tokio_util::sync::CancellationToken;

/// Build a remote envelope independently of the production sampler.
fn envelope(
    transaction: Vec<u8>,
    interval: i64,
    num: i64,
    samples: Option<Value>,
) -> Result<Vec<u8>> {
    let mut body = Body::from([
        (b"id".to_vec(), Bytes(vec![0x71; 20])),
        (b"nodes".to_vec(), Bytes(vec![])),
        (b"nodes6".to_vec(), Bytes(vec![])),
        (b"num".to_vec(), Int(num)),
        (b"interval".to_vec(), Int(interval)),
    ]);
    if let Some(samples) = samples {
        body.insert(b"samples".to_vec(), samples);
    }
    Ok(serde_bencode::to_bytes(&Dict(
        [
            (b"t".to_vec(), Bytes(transaction)),
            (b"y".to_vec(), Bytes(b"r".to_vec())),
            (b"r".to_vec(), Dict(body)),
        ]
        .into(),
    ))?)
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0051_packet() -> Result<()> {
    let observe = |packet: &[u8]| match KrpcMessage::decode(packet) {
        Ok(KrpcMessage::Response {
            response: ResponseKind::SampleInfoHashes(page),
            ..
        }) => {
            json!({"usable":true,"length":page.hashes.len()})
        }
        _ => json!({"usable":false,"length":0}),
    };
    let mut trace = vec![json!({"state":observe(&[])})];
    for (form, sample) in [
        ("absent", None),
        ("empty", Some(Bytes(vec![]))),
        ("single", Some(Bytes(vec![4; 20]))),
        ("partial", Some(Bytes(vec![4; 21]))),
        ("pair", Some(Bytes([vec![1; 20], vec![2; 20]].concat()))),
        ("integer", Some(Int(0))),
    ] {
        for (wait, interval) in [
            ("below", -1),
            ("now", 0),
            ("limit", 21600),
            ("above", 21601),
        ] {
            for num in -1..=2 {
                let packet = envelope(vec![0, 7], interval, num, sample.clone())?;
                trace
                    .push(json!({"action":"read","args":[form,wait,num],"state":observe(&packet)}));
            }
        }
    }
    trace_model("bep_0051_packet", 51, trace);
    Ok(())
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0051_pace() -> Result<()> {
    const STEP: u64 = 10800;
    let peers = ["127.0.0.1:1".parse()?, "127.0.0.1:2".parse()?];
    let mut gate = Sampling::default();
    let reading = |sampling: &Sampling| {
        let [a, b] = peers.map(|addr| {
            sampling.retry.get(&addr).map_or(0, |deadline| {
                deadline.saturating_duration_since(Instant::now()).as_secs() / STEP
            })
        });
        json!({"a":a,"b":b})
    };
    let mut trace = vec![json!({"state":reading(&gate)})];
    for second in [false, true] {
        for hold in [0, 1, 2] {
            for _ in 0..2 {
                for endpoint in [second, second, !second] {
                    let addr = peers[usize::from(endpoint)];
                    let (tx, rx) = oneshot::channel();
                    let sent = gate.begin(addr, tx);
                    if sent {
                        let packet = envelope(vec![1], STEP as i64 * hold, 0, Some(Bytes(vec![])))?;
                        let KrpcMessage::Response {
                            response: ResponseKind::SampleInfoHashes(page),
                            ..
                        } = KrpcMessage::decode(&packet)?
                        else {
                            bail!("invalid sample")
                        };
                        gate.resolve(addr, Ok(page));
                    }
                    let mut observed = reading(&gate);
                    observed["sent"] = json!(rx.await?.is_ok());
                    trace.push(json!({"action":"request","args":[endpoint,hold],"state":observed}));
                }
                advance(Duration::from_secs(STEP)).await;
                trace.push(json!({"action":"tick","args":[],"state":reading(&gate)}));
            }
        }
    }
    trace_model("bep_0051_pace", 51, trace);
    Ok(())
}

#[test]
fn rpc_requires_a_public_numeric_endpoint_and_a_wire_target() {
    let request = |addr: &str, target: Option<String>| {
        SampleRequest::try_from(DhtSampleRequest {
            node_addr: addr.to_owned(),
            target,
        })
    };
    assert!(request("8.8.8.8:6881", None).is_ok());
    assert!(request("[2606:4700:4700::1111]:6881", Some("01".repeat(20))).is_ok());
    for addr in [
        "127.0.0.1:1",
        "[::1]:6881",
        "10.0.0.1:6881",
        "8.8.8.8:0",
        "host.invalid:1",
    ] {
        assert!(request(addr, None).is_err());
    }
    for target in ["".into(), "xx".repeat(20), "aa".repeat(21)] {
        assert!(request("8.8.8.8:6881", Some(target)).is_err());
    }
}

#[tokio::test]
async fn cancellation_does_not_forget_received_backoff() -> Result<()> {
    let mut gate = Sampling::default();
    let endpoint = "127.0.0.1:1".parse()?;
    let (tx, rx) = oneshot::channel();
    assert!(gate.begin(endpoint, tx));
    drop(rx);
    let mut page = NodeSample::draw(NodeId::generate(), Referrals::default(), std::iter::empty());
    page.interval = 21600;
    gate.resolve(endpoint, Ok(page));
    let (tx, rx) = oneshot::channel();
    assert!(!gate.begin(endpoint, tx));
    assert!(rx.await?.is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn saturation_keeps_every_active_deadline() -> Result<()> {
    let mut gate = Sampling::default();
    let endpoint = |index| SocketAddr::new([127, 0, 0, 1].into(), index as u16 + 1);
    let mut page = NodeSample::draw(NodeId::generate(), Referrals::default(), std::iter::empty());
    page.interval = 1;
    for index in 0..Sampling::MAX_TRACKED - Sampling::MAX_PENDING {
        let (tx, rx) = oneshot::channel();
        assert!(gate.begin(endpoint(index), tx));
        gate.resolve(endpoint(index), Ok(page.clone()));
        rx.await??;
    }
    let mut pending = Vec::new();
    for index in Sampling::MAX_TRACKED - Sampling::MAX_PENDING..Sampling::MAX_TRACKED {
        let (tx, rx) = oneshot::channel();
        assert!(gate.begin(endpoint(index), tx));
        pending.push((endpoint(index), rx));
    }
    let extra = endpoint(Sampling::MAX_TRACKED);
    let (tx, rx) = oneshot::channel();
    assert!(!gate.begin(extra, tx));
    assert!(rx.await?.is_err());
    for (addr, rx) in pending {
        gate.resolve(addr, Ok(page.clone()));
        rx.await??;
    }
    let (tx, rx) = oneshot::channel();
    assert!(!gate.begin(extra, tx));
    assert!(rx.await?.is_err());
    let (tx, rx) = oneshot::channel();
    assert!(!gate.begin(endpoint(0), tx));
    assert!(rx.await?.unwrap_err().to_string().contains("deferred"));
    advance(Duration::from_secs(1)).await;
    let (tx, _rx) = oneshot::channel();
    assert!(gate.begin(extra, tx));
    Ok(())
}

/// Exercise both UDP families through the same DhtHandle used by the RPC.
/// A legacy target reply is distinct from a supported zero-length sample.
/// Duplicate requests and replies from an unrelated source cannot race it.
#[tokio::test]
async fn unicast_keeps_the_remote_deadline_across_targets() -> Result<()> {
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        timeout(Duration::from_secs(6), async {
            let cancel = CancellationToken::new();
            let node = DhtNode::start(bind.parse()?, cancel.clone()).await?;
            let _close = cancel.drop_guard();
            let remote = UdpSocket::bind(bind).await?;
            let addr = remote.local_addr()?;
            for supported in [false, true] {
                let target = NodeId::generate();
                let reply = async {
                    let mut buffer = [0; 1500];
                    let (size, requester) = remote.recv_from(&mut buffer).await?;
                    let KrpcMessage::Query {
                        transaction_id: TransactionId(tid),
                        query:
                            QueryKind::SampleInfoHashes {
                                target: asked,
                                want,
                                ..
                            },
                    } = KrpcMessage::decode(&buffer[..size])?
                    else {
                        bail!("unexpected sampling query")
                    };
                    assert_eq!(asked, target);
                    assert!(want.requests(addr, true) && want.requests(addr, false));
                    let parallel = node.sample_infohashes(addr, NodeId::generate()).await;
                    assert!(parallel.unwrap_err().to_string().contains("outstanding"));
                    let decoy = UdpSocket::bind(bind).await?;
                    decoy
                        .send_to(
                            &envelope(tid.clone(), 21600, 0, Some(Bytes(vec![])))?,
                            requester,
                        )
                        .await?;
                    remote
                        .send_to(&envelope(vec![0], 0, 0, Some(Bytes(vec![])))?, requester)
                        .await?;
                    let sample = supported.then_some(Bytes(vec![0x77; 20]));
                    remote
                        .send_to(&envelope(tid, 21600, 3, sample)?, requester)
                        .await?;
                    Ok::<_, anyhow::Error>(())
                };
                let (page, delivered) = tokio::join!(node.sample_infohashes(addr, target), reply);
                delivered?;
                if supported {
                    let outcome = DhtSampleResponse::from(page?);
                    assert_eq!(outcome.num, 3);
                    assert_eq!(outcome.interval, 21600);
                    assert_eq!(outcome.samples, ["77".repeat(20)]);
                } else {
                    assert!(page.unwrap_err().to_string().contains("does not support"));
                }
            }
            let blocked = node.sample_infohashes(addr, NodeId::generate()).await;
            assert!(blocked.unwrap_err().to_string().contains("deferred"));
            let mut packet = [0; 1024];
            assert_eq!(
                remote.try_recv_from(&mut packet).unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    }
    Ok(())
}
