//! Replay live BEP 9 sessions. Observations come from the peer, trackers,
//! KRPC responder and the resolver's return value.
use super::*;
use crate::bep::{
    bep_0003::handshake::Handshake,
    bep_0005::{
        node::DhtNode,
        node_id::NodeId,
        rpc::{CompactPeerInfo, KrpcMessage, QueryKind, ResponseKind},
    },
    bep_0010::UT_METADATA_ID,
    bep_0052::layers::PieceLayers,
    conformance::trace_model,
};
use axum::{Router, routing::get};
use serde_bencode::value::Value::{Bytes, Dict, Int, List};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use tokio::net::{TcpListener, UdpSocket};
use tokio_util::sync::CancellationToken;

#[derive(Copy, Clone, Debug, PartialEq)]
enum Scenario {
    PrivateNoTracker,
    PrivateWithTracker,
    PrivateFallback,
    Trackerless,
    DirectV2,
    ProofRetry,
    SizeFirst,
    Noise,
    Reenabled,
    V1Only,
    EmptyFirst,
    OnlyV2,
    Split,
    Remap,
    Delayed,
    Idle,
}

#[derive(Default)]
struct Observed {
    requested: AtomicBool,
    disabled_request: AtomicBool,
    replacement: AtomicBool,
    v1_proof: AtomicBool,
    v2_proof: AtomicBool,
    proof: AtomicBool,
    answered: AtomicBool,
    dht: AtomicBool,
    first: AtomicBool,
    second: AtomicBool,
    alternate: AtomicBool,
}

struct Seed {
    info: Vec<u8>,
    layers: PieceLayers,
}

impl Seed {
    fn library(private: bool) -> Result<Self> {
        let mut files = Vec::new();
        let mut tree = HashMap::new();
        let mut pieces = Vec::new();
        let mut layers = Vec::new();
        for name in [b'a', b'b'] {
            let data = [name; 16384];
            let layer = Sha256::digest(data).repeat(2);
            let root = Sha256::digest(&layer).to_vec();
            pieces.extend_from_slice(&Sha1::digest(data).repeat(2));
            files.push(Dict(
                [
                    (b"length".to_vec(), Int(32768)),
                    (b"path".to_vec(), List(vec![Bytes(vec![name])])),
                ]
                .into(),
            ));
            let leaf = Dict(
                [
                    (b"length".to_vec(), Int(32768)),
                    (b"pieces root".to_vec(), Bytes(root.clone())),
                ]
                .into(),
            );
            tree.insert(vec![name], Dict([(Vec::new(), leaf)].into()));
            layers.push((root, layer));
        }
        let info = serde_bencode::to_bytes(&Dict(
            [
                (b"file tree".to_vec(), Dict(tree)),
                (b"files".to_vec(), List(files)),
                (b"meta version".to_vec(), Int(2)),
                (b"name".to_vec(), Bytes(b"library".to_vec())),
                (b"piece length".to_vec(), Int(16384)),
                (b"pieces".to_vec(), Bytes(pieces)),
                (b"private".to_vec(), Int(i64::from(private))),
            ]
            .into(),
        ))?;
        Metainfo::restore(&info, layers.clone(), vec![])?;
        Ok(Self {
            info,
            layers: PieceLayers::from_rows(16384, layers),
        })
    }

    async fn serve(
        &self,
        listener: TcpListener,
        case: Scenario,
        direct: bool,
        seen: &Observed,
    ) -> Result<()> {
        let v1 = MetadataIdentity::V1(Sha1::digest(&self.info).into()).wire_hash();
        let v2 = MetadataIdentity::V2(Sha256::digest(&self.info).into()).wire_hash();
        let (mut socket, hash) = loop {
            let (mut stream, _) = listener.accept().await?;
            let handshake = Handshake::read(&mut stream).await?;
            if handshake.identifies(&v2) {
                seen.alternate.store(true, SeqCst);
                break (stream, v2);
            }
            ensure!(handshake.identifies(&v1));
            if !matches!(case, Scenario::OnlyV2 | Scenario::DirectV2)
                && (direct || case != Scenario::PrivateFallback)
            {
                break (stream, v1);
            }
        };
        Handshake::new(hash, [8; 20]).write(&mut socket).await?;
        let mut wire = Framed::new(socket, PeerCodec::default());
        assert_eq!(wire.next().await.unwrap()?, PeerMessage::HaveNone);
        assert!(matches!(
            wire.next().await.unwrap()?,
            PeerMessage::Extended { ext_id: 0, .. }
        ));
        let extension = |body: String| PeerMessage::Extended {
            ext_id: 0,
            payload: body.into_bytes(),
        };
        let size = self.info.len();
        if case == Scenario::SizeFirst {
            wire.feed(extension(format!("d13:metadata_sizei{size}ee")))
                .await?;
            wire.send(extension("d1:md11:ut_metadatai77eee".into()))
                .await?;
        } else if case == Scenario::Split {
            wire.feed(extension("d1:md11:ut_metadatai77eee".into()))
                .await?;
            wire.send(extension(format!("d13:metadata_sizei{size}ee")))
                .await?;
        } else {
            wire.send(extension(format!(
                "d1:md11:ut_metadatai77ee13:metadata_sizei{size}ee"
            )))
            .await?;
        }
        let Some(Ok(PeerMessage::Extended {
            ext_id: 77,
            payload,
        })) = wire.next().await
        else {
            return Ok(());
        };
        assert_eq!(
            UtMetadataMessage::decode(&payload)?,
            UtMetadataMessage::Request { piece: 0 }
        );
        if direct {
            seen.requested.store(true, SeqCst);
        }
        let dictionary = || PeerMessage::Extended {
            ext_id: UT_METADATA_ID,
            payload: UtMetadataMessage::Data {
                piece: 0,
                total_size: size as u64,
                data: self.info.clone(),
            }
            .encode(),
        };
        if case == Scenario::Reenabled {
            wire.send(extension("d1:md11:ut_metadatai0eee".into()))
                .await?;
            wire.send(dictionary()).await?; // Stale reply while disabled.
            seen.disabled_request.store(
                timeout(Duration::from_millis(20), wire.next())
                    .await
                    .is_ok(),
                SeqCst,
            );
            wire.send(extension("d1:md11:ut_metadatai88eee".into()))
                .await?;
            let Ok(Some(Ok(PeerMessage::Extended {
                ext_id: 88,
                payload,
            }))) = timeout(Duration::from_millis(500), wire.next()).await
            else {
                return Ok(());
            };
            seen.replacement.store(
                UtMetadataMessage::decode(&payload)? == UtMetadataMessage::Request { piece: 0 },
                SeqCst,
            );
        }
        wire.send(dictionary()).await?;
        if hash == v1 {
            // A v1 metadata seed does not recognize message 21. The same
            // address also hosts a v2 proof-only swarm on the SHA256 prefix.
            if let Some(Ok(message)) = wire.next().await {
                seen.v1_proof
                    .store(matches!(message, PeerMessage::HashRequest(_)), SeqCst);
                return Ok(());
            }
            let (mut stream, _) = listener.accept().await?;
            ensure!(Handshake::read(&mut stream).await?.identifies(&v2));
            if case == Scenario::ProofRetry {
                // A mismatched answer cannot downgrade a proof socket. A dual
                // magnet may still try a new metadata session on its v2 topic.
                Handshake::new(v1, [9; 20]).write(&mut stream).await?;
                let mut refused = Framed::new(stream, PeerCodec::default());
                ensure!(refused.next().await.is_none());
                (stream, _) = listener.accept().await?;
                ensure!(Handshake::read(&mut stream).await?.identifies(&v2));
                seen.alternate.store(true, SeqCst);
            }
            let capabilities = if case == Scenario::V1Only {
                crate::bep::bep_0004::Capabilities::default()
            } else {
                crate::bep::bep_0004::Capabilities::BASE
            };
            Handshake::new(v2, [9; 20])
                .advertising(capabilities)
                .write(&mut stream)
                .await?;
            wire = Framed::new(stream, PeerCodec::default());
            if capabilities.fast() {
                assert_eq!(wire.next().await.unwrap()?, PeerMessage::HaveNone);
            }
            if capabilities.extensions() {
                assert!(matches!(
                    wire.next().await.unwrap()?,
                    PeerMessage::Extended { ext_id: 0, .. }
                ));
            }
            if case == Scenario::ProofRetry {
                wire.send(extension(format!(
                    "d1:md11:ut_metadatai77ee13:metadata_sizei{size}ee"
                )))
                .await?;
                let Some(Ok(PeerMessage::Extended {
                    ext_id: 77,
                    payload,
                })) = wire.next().await
                else {
                    return Ok(());
                };
                assert_eq!(
                    UtMetadataMessage::decode(&payload)?,
                    UtMetadataMessage::Request { piece: 0 }
                );
                wire.send(dictionary()).await?;
            }
        }
        for index in 0..2 {
            let Some(Ok(PeerMessage::HashRequest(request))) = wire.next().await else {
                return Ok(());
            };
            seen.v2_proof.store(true, SeqCst);
            if direct {
                seen.proof.store(true, SeqCst);
            }
            if index == 0 && case == Scenario::Remap {
                wire.feed(extension("d1:md11:ut_metadatai88eee".into()))
                    .await?;
                wire.send(PeerMessage::Extended {
                    ext_id: UT_METADATA_ID,
                    payload: UtMetadataMessage::Request { piece: 7 }.encode(),
                })
                .await?;
                if let Ok(Some(Ok(PeerMessage::Extended {
                    ext_id: 88,
                    payload,
                }))) = timeout(Duration::from_millis(500), wire.next()).await
                {
                    seen.answered.store(
                        UtMetadataMessage::decode(&payload)?
                            == UtMetadataMessage::Reject { piece: 7 },
                        SeqCst,
                    );
                }
            }
            if case == Scenario::Noise {
                for _ in 0..2 {
                    wire.send(extension("d1:md11:ut_metadatai77eee".into()))
                        .await?;
                    tokio::time::pause();
                    tokio::time::advance(Duration::from_secs(8)).await;
                    tokio::time::resume();
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
            if matches!(case, Scenario::Delayed | Scenario::Idle) {
                // Advance only after observing a real request. Keep the TCP I/O clock live.
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(if case == Scenario::Idle {
                    16
                } else {
                    8
                }))
                .await;
                tokio::time::resume();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            if matches!(case, Scenario::Idle | Scenario::Noise) {
                // On deadline the resolver closes the socket before requesting
                // another layer. A peer kept alive by noise gets a valid reply
                // after the deadline, which must fail the replay.
                if let Ok(closed) = timeout(Duration::from_millis(500), wire.next()).await {
                    ensure!(
                        matches!(closed, None | Some(Err(_))),
                        "expected closed metadata socket"
                    );
                    return Ok(());
                }
            }
            wire.send(self.layers.answer(request).into()).await?;
        }
        Ok(())
    }
}

async fn routes(seen: Arc<Observed>, cancel: CancellationToken, port: u16) -> Result<SwarmRoutes> {
    let addr = SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), port);
    let node = DhtNode::start("127.0.0.1:0".parse()?, cancel.clone()).await?;
    let router = UdpSocket::bind("127.0.0.1:0").await?;
    let endpoint = router.local_addr()?;
    tokio::spawn(async move {
        let id = NodeId::from([77; 20]);
        let mut data = [0; 1500];
        loop {
            let (n, source) = tokio::select! {
                _ = cancel.cancelled()=>return Ok::<_,anyhow::Error>(()),
                result = router.recv_from(&mut data)=>result?,
            };
            let KrpcMessage::Query {
                transaction_id,
                query,
            } = KrpcMessage::decode(&data[..n])?
            else {
                continue;
            };
            let response = match query {
                QueryKind::GetPeers { .. } => {
                    seen.dht.store(true, SeqCst);
                    ResponseKind::GetPeers {
                        filters: None,
                        nodes: Default::default(),
                        id,
                        token: vec![0],
                        values: vec![CompactPeerInfo { addr }],
                    }
                }
                QueryKind::Ping { .. } => ResponseKind::Ping { id },
                _ => continue,
            };
            router
                .send_to(
                    &KrpcMessage::Response {
                        transaction_id,
                        response,
                    }
                    .encode()?,
                    source,
                )
                .await?;
        }
    });
    node.ping(endpoint).await?;
    timeout(Duration::from_secs(3), async {
        while node
            .bootstrap_contacts()
            .await?
            .into_iter()
            .next()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(SwarmRoutes::new(Some(node)))
}

impl Scenario {
    async fn observe(self) -> Result<Vec<Value>> {
        let direct = !matches!(self, Self::EmptyFirst | Self::OnlyV2 | Self::Trackerless);
        let private = matches!(
            self,
            Self::PrivateNoTracker | Self::PrivateWithTracker | Self::PrivateFallback
        );
        let listed = matches!(
            self,
            Self::PrivateWithTracker | Self::EmptyFirst | Self::OnlyV2 | Self::PrivateFallback
        );
        let empty = matches!(self, Self::EmptyFirst | Self::PrivateFallback);
        let alternate = matches!(
            self,
            Self::OnlyV2 | Self::DirectV2 | Self::ProofRetry | Self::PrivateFallback
        );
        let seed = Seed::library(private)?;
        let mut uri = format!(
            "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}",
            hex::encode(Sha1::digest(&seed.info)),
            hex::encode(Sha256::digest(&seed.info))
        );
        if self == Self::V1Only {
            uri.truncate(uri.find("&xt=urn:btmh:").unwrap());
        }
        let seen = Arc::new(Observed::default());
        let hints = TcpListener::bind("127.0.0.1:0").await?;
        let authorized = TcpListener::bind("127.0.0.1:0").await?;
        let peer_port = authorized.local_addr()?.port();
        if direct {
            uri.push_str(&format!("&x.pe={}", hints.local_addr()?));
        }
        let http = TcpListener::bind("127.0.0.1:0").await?;
        let tracker = format!("http://{}", http.local_addr()?);
        if listed {
            uri.push_str(&format!("&tr={tracker}/first"));
            if empty {
                uri.push_str(&format!("&tr={tracker}/second"));
            }
        }
        let cancel = CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        let calls = seen.clone();
        let app = Router::new().route(
            "/{tier}",
            get(
                move |axum::extract::Path(tier): axum::extract::Path<String>| async move {
                    if tier == "first" {
                        calls.first.store(true, SeqCst);
                    } else {
                        calls.second.store(true, SeqCst);
                    }
                    if empty && tier == "first" {
                        return b"d8:intervali60e5:peers0:e".to_vec();
                    }
                    [
                        b"d8:intervali60e5:peers6:\x7f\0\0\x01".as_slice(),
                        &peer_port.to_be_bytes(),
                        b"e",
                    ]
                    .concat()
                },
            ),
        );
        let routes = if private || self == Self::Trackerless {
            routes(seen.clone(), cancel.clone(), peer_port).await?
        } else {
            SwarmRoutes::default()
        };
        let resolver = MagnetLookup::new(
            routes,
            Arc::new(TrackerClient::new()),
            [7; 20],
            std::num::NonZeroU16::new(6881),
        );
        let magnet = Magnet::try_from(uri.as_str())?;
        let mut trace = vec![json!({"state":{"requested":seen.requested.load(SeqCst)}})];
        let services = async {
            tokio::try_join!(
                seed.serve(hints, self, true, &seen),
                seed.serve(authorized, self, false, &seen)
            )?;
            Ok::<_, anyhow::Error>(())
        };
        let result = tokio::select! {
            value=resolver.routed(&magnet) => value,
            value=axum::serve(http,app) => {value?;bail!("tracker stopped")},
            Err(error)=services=>return Err(error)
        };
        let retained = result
            .as_ref()
            .is_ok_and(|link| link.hints.contacts().next().is_some());
        if let Ok(ResolvedMagnet { meta, hints }) = &result {
            let expected = if alternate {
                magnet.identity().alternate().unwrap()
            } else {
                magnet.wire_hash()
            };
            assert!(hints.on_secondary(expected));
            if empty {
                assert_eq!(
                    meta.tracker_url_tiers,
                    vec![
                        vec![format!("{tracker}/second")],
                        vec![format!("{tracker}/first")]
                    ]
                );
            }
        }
        let resolved = result
            .as_ref()
            .is_ok_and(|link| link.meta.info_dict_bytes == seed.info);
        if direct {
            trace.push(json!({"action":"offer","args":[],"state":{"requested":seen.requested.load(SeqCst)}}));
            if self == Self::Reenabled {
                trace.push(json!({"action":"disable","args":[],"state":{"pending":seen.disabled_request.load(SeqCst)}}));
                trace.push(json!({"action":"enable","args":[],"state":{"reissued":seen.replacement.load(SeqCst)}}));
            }
            trace.push(json!({"action":"dictionary","args":[private],"state":{"v1Proof":seen.v1_proof.load(SeqCst),"directProof":seen.proof.load(SeqCst)}}));
        }
        if self == Self::Trackerless {
            trace.push(json!({"action":"locate","args":[], "state":{"dht":seen.dht.load(SeqCst),"retained":retained,"resolved":resolved}}));
        } else if listed || private {
            trace.push(json!({"action":"route","args":[listed,empty,alternate],
                "state":{"dht":seen.dht.load(SeqCst),"tracker":seen.first.load(SeqCst),"second":seen.second.load(SeqCst),
                "alternate":seen.alternate.load(SeqCst),"resolved":resolved,"retained":retained}}));
        } else {
            trace.push(
                json!({"action":"proofs","args":[self==Self::Remap,!matches!(self,Self::Idle|Self::Noise),alternate],"state":{"alternate":seen.alternate.load(SeqCst),
                "answered":seen.answered.load(SeqCst),"resolved":resolved,"retained":retained}}),
            );
        }
        let last = &mut trace.last_mut().unwrap()["state"];
        last["v1Proof"] = json!(seen.v1_proof.load(SeqCst));
        last["v2Proof"] = json!(seen.v2_proof.load(SeqCst));
        Ok(trace)
    }

    async fn replay(self) -> Result<()> {
        let trace = self.observe().await?;
        trace_model("bep_0009_discovery", 9, trace);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_private() -> Result<()> {
    Scenario::PrivateWithTracker.replay().await?;
    Scenario::PrivateFallback.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_no_dht() -> Result<()> {
    Scenario::Trackerless.replay().await?;
    Scenario::PrivateNoTracker.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_empty_first() -> Result<()> {
    Scenario::EmptyFirst.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_alternate() -> Result<()> {
    Scenario::OnlyV2.replay().await?;
    Scenario::DirectV2.replay().await?;
    Scenario::ProofRetry.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_gate_v1() -> Result<()> {
    Scenario::V1Only.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_gate_reenable() -> Result<()> {
    Scenario::Reenabled.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_split() -> Result<()> {
    Scenario::Split.replay().await?;
    Scenario::SizeFirst.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_remap() -> Result<()> {
    Scenario::Remap.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_delayed() -> Result<()> {
    Scenario::Delayed.replay().await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_discovery_idle() -> Result<()> {
    Scenario::Idle.replay().await?;
    Scenario::Noise.replay().await
}

mod budget;

mod utp;

#[tokio::test]
async fn trackerless_magnet_uses_extra_trackers_for_public_and_rejects_private() -> Result<()> {
    for private in [false, true] {
        let seed = Seed::library(private)?;
        let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer_addr = peer_listener.local_addr()?;
        let observed = Arc::new(Observed::default());
        let seen = observed.clone();
        let seed_task = tokio::spawn(async move {
            let _ = seed
                .serve(peer_listener, Scenario::Trackerless, false, &seen)
                .await;
        });

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await?;
        let tracker_addr = tracker_listener.local_addr()?;
        let mut peers = Vec::with_capacity(6);
        let std::net::IpAddr::V4(ip) = peer_addr.ip() else {
            unreachable!();
        };
        peers.extend_from_slice(&ip.octets());
        peers.extend_from_slice(&peer_addr.port().to_be_bytes());
        let mut reply = b"d8:intervali60e5:peers6:".to_vec();
        reply.extend_from_slice(&peers);
        reply.push(b'e');
        let app = Router::new().route("/announce", get(move || std::future::ready(reply.clone())));
        let tracker_task = tokio::spawn(async move {
            let _ = axum::serve(tracker_listener, app).await;
        });

        let extra = crate::tracker::ExtraTrackers::static_trackers(vec![format!(
            "http://{tracker_addr}/announce"
        )]);
        let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
        let lookup = MagnetLookup::new(SwarmRoutes::default(), client, [1; 20], None);

        let v1_hash = hex::encode(Sha1::digest(&Seed::library(private)?.info));
        let uri = format!("magnet:?xt=urn:btih:{v1_hash}");
        let magnet = Magnet::try_from(uri.as_str())?;
        let outcome = timeout(Duration::from_secs(5), lookup.routed(&magnet)).await?;

        tracker_task.abort();
        seed_task.abort();

        if private {
            assert!(
                outcome.is_err(),
                "private metadata discovered via extra public tracker must be rejected"
            );
        } else {
            let resolved = outcome?;
            let (meta, _) = resolved.into_parts();
            assert!(
                meta.tracker_url_tiers.is_empty(),
                "extra public trackers must not be persisted into torrent tiers"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn feed_filtered_magnet_never_falls_back_to_extra_trackers() -> Result<()> {
    let tracker_listener = TcpListener::bind("127.0.0.1:0").await?;
    let tracker_addr = tracker_listener.local_addr()?;
    let contacted = Arc::new(AtomicBool::new(false));
    let flag = contacted.clone();
    let app = Router::new().route(
        "/announce",
        get(move || {
            flag.store(true, SeqCst);
            std::future::ready(b"d8:intervali60e5:peers0:e".to_vec())
        }),
    );
    let tracker_task = tokio::spawn(async move {
        let _ = axum::serve(tracker_listener, app).await;
    });

    let extra = crate::tracker::ExtraTrackers::static_trackers(vec![format!(
        "http://{tracker_addr}/announce"
    )]);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let lookup = MagnetLookup::new(SwarmRoutes::default(), client, [2; 20], None);

    let hash = hex::encode([0xab; 20]);
    let uri = format!("magnet:?xt=urn:btih:{hash}&tr=http://127.0.0.1:1/rejected");
    let raw = Magnet::try_from(uri.as_str())?;
    let filtered = raw.in_feed(|_| false);
    assert!(!filtered.is_trackerless());

    let outcome = timeout(Duration::from_secs(3), lookup.routed(&filtered)).await?;
    tracker_task.abort();

    assert!(outcome.is_err());
    assert!(
        !contacted.load(SeqCst),
        "feed-filtered tracker magnet must never query pulled public trackers"
    );
    Ok(())
}

#[tokio::test]
async fn extra_magnet_lookup_reaches_ninth_tracker_past_eight_silent_udp_endpoints() -> Result<()> {
    let seed = Seed::library(false)?;
    let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
    let peer_addr = peer_listener.local_addr()?;
    let observed = Arc::new(Observed::default());
    let seen = observed.clone();
    let seed_task = tokio::spawn(async move {
        let _ = seed
            .serve(peer_listener, Scenario::Trackerless, false, &seen)
            .await;
    });

    // Bind 8 silent UDP sockets that never reply.
    let mut silent_sockets = Vec::new();
    let mut urls = Vec::new();
    for _ in 0..8 {
        let sock = UdpSocket::bind("127.0.0.1:0").await?;
        urls.push(format!("udp://{}/announce", sock.local_addr()?));
        silent_sockets.push(sock);
    }

    // 9th endpoint is a responsive HTTP tracker pointing to `peer_addr`.
    let tracker_listener = TcpListener::bind("127.0.0.1:0").await?;
    let tracker_addr = tracker_listener.local_addr()?;
    let std::net::IpAddr::V4(ip) = peer_addr.ip() else {
        unreachable!();
    };
    let mut reply = b"d8:intervali60e5:peers6:".to_vec();
    reply.extend_from_slice(&ip.octets());
    reply.extend_from_slice(&peer_addr.port().to_be_bytes());
    reply.push(b'e');
    let app = Router::new().route("/announce", get(move || std::future::ready(reply.clone())));
    let tracker_task = tokio::spawn(async move {
        let _ = axum::serve(tracker_listener, app).await;
    });
    urls.push(format!("http://{tracker_addr}/announce"));

    let extra = crate::tracker::ExtraTrackers::static_trackers(urls);
    let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
    let lookup = MagnetLookup::new(SwarmRoutes::default(), client, [3; 20], None);

    let v1_hash = hex::encode(Sha1::digest(&Seed::library(false)?.info));
    let uri = format!("magnet:?xt=urn:btih:{v1_hash}");
    let magnet = Magnet::try_from(uri.as_str())?;
    let resolved = timeout(Duration::from_secs(12), lookup.routed(&magnet)).await??;
    assert!(resolved.into_parts().0.tracker_url_tiers.is_empty());

    drop(silent_sockets);
    tracker_task.abort();
    seed_task.abort();
    Ok(())
}
