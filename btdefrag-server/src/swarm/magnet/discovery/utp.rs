//! A UDP-only hybrid seed. Never bind a TCP peer at the seed's address.
//! A real HTTP tracker, when selected, refers the client to the same seed.
use super::*;
use crate::bep::{
    bep_0004::Capabilities,
    bep_0011::PexMessage,
    bep_0029::{UtpPort, UtpStream},
};

#[derive(Default)]
struct Traffic {
    metadata: bool,
    alternate: bool,
    proofs: usize,
    dht: bool,
    pex: bool,
    punch: bool,
}

impl Traffic {
    async fn accept(
        &mut self,
        port: &mut UtpPort,
        topic: [u8; 20],
    ) -> Result<Framed<UtpStream, PeerCodec>> {
        let (mut socket, _) = port.accept().await?;
        let request = Handshake::read(&mut socket).await?;
        ensure!(request.identifies(&topic), "incorrect metadata topic");
        let (answer, _, common) = request.response([8; 20], Capabilities::BASE.with_dht(), None)?;
        self.dht |= common.dht();
        answer.write(&mut socket).await?;
        let mut wire = Framed::new(socket, PeerCodec::default());
        ensure!(wire.next().await.context("inventory")?? == PeerMessage::HaveNone);
        let PeerMessage::Extended { ext_id: 0, payload } =
            wire.next().await.context("extensions")??
        else {
            bail!("missing extension map")
        };
        let map = PeerExtensionMap::default().negotiated(&payload)?;
        self.pex |= map.supports::<PexMessage>();
        self.punch |= map.advertises_holepunch();
        ensure!(map.supports::<UtMetadataMessage>());
        Ok(wire)
    }

    async fn upload(&mut self, port: &mut UtpPort, seed: &Seed) -> Result<()> {
        let v1 = MetadataIdentity::V1(Sha1::digest(&seed.info).into()).wire_hash();
        let v2 = MetadataIdentity::V2(Sha256::digest(&seed.info).into()).wire_hash();
        let mut wire = self.accept(port, v1).await?;
        let size = seed.info.len();
        wire.send(PeerMessage::Extended {
            ext_id: 0,
            payload: format!("d1:md11:ut_metadatai77ee13:metadata_sizei{size}ee").into_bytes(),
        })
        .await?;
        let PeerMessage::Extended {
            ext_id: 77,
            payload,
        } = wire.next().await.context("metadata request")??
        else {
            bail!("missing ut_metadata request")
        };
        self.metadata =
            UtMetadataMessage::decode(&payload)? == UtMetadataMessage::Request { piece: 0 };
        wire.send(PeerMessage::Extended {
            ext_id: UT_METADATA_ID,
            payload: UtMetadataMessage::Data {
                piece: 0,
                total_size: size as u64,
                data: seed.info.clone(),
            }
            .encode(),
        })
        .await?;
        // Keep the UDP actor alive until the client consumes its dictionary.
        ensure!(
            !matches!(wire.next().await, Some(Ok(_))),
            "proof on v1 socket"
        );
        let mut wire = self.accept(port, v2).await?;
        self.alternate = true;
        for _ in 0..2 {
            let PeerMessage::HashRequest(request) =
                wire.next().await.context("layer request")??
            else {
                bail!("missing hash request")
            };
            self.proofs += 1;
            wire.send(seed.layers.answer(request).into()).await?;
        }
        let _ = wire.next().await;
        Ok(())
    }
}

async fn port(stop: &CancellationToken) -> Result<UtpPort> {
    let (port, _) = UtpPort::bind(Some("127.0.0.1:0".parse()?), None, stop.clone()).await?;
    port.context("missing UDP endpoint")
}

async fn resolve(route: u8, private: bool) -> Result<Vec<Value>> {
    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let seed = Seed::library(private)?;
    let mut server = port(&stop).await?;
    let remote = server.outbound().local_addr();
    let client = port(&stop).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/announce", listener.local_addr()?);
    let contacted = Arc::new(AtomicBool::new(false));
    let seen = contacted.clone();
    let tracker = Router::new().route(
        "/announce",
        get(move || async move {
            seen.store(true, SeqCst);
            [
                b"d8:intervali60e5:peers6:\x7f\0\0\x01".as_slice(),
                &remote.port().to_be_bytes(),
                b"e",
            ]
            .concat()
        }),
    );
    let (routes, trackers) = match route {
        0 => (SwarmRoutes::default(), TrackerClient::new()),
        3 => {
            let proxy = remote.to_string().parse().map_err(anyhow::Error::msg)?;
            (
                SwarmRoutes::anonymous(proxy).with_utp(Some(&client)),
                TrackerClient::anonymous(proxy)?,
            )
        }
        _ => {
            let (dht, _) =
                DhtNode::start_with_socket(UdpSocket::bind("127.0.0.1:0").await?, stop.clone())
                    .await?;
            (
                SwarmRoutes::new(Some(dht)).with_utp(Some(&client)),
                TrackerClient::new(),
            )
        }
    };
    let resolver = MagnetLookup::new(
        routes,
        Arc::new(trackers),
        [7; 20],
        std::num::NonZeroU16::new(6881),
    );
    let source = if route == 2 {
        format!("tr={url}")
    } else {
        format!("x.pe={remote}")
    };
    let uri = format!(
        "magnet:?xt=urn:btih:{}&{source}",
        hex::encode(Sha1::digest(&seed.info))
    );
    let magnet = Magnet::try_from(uri.as_str())?;
    let mut traffic = Traffic::default();
    let mut trace =
        vec![json!({"state":{"metadata":traffic.metadata,"tracker":contacted.load(SeqCst)}})];
    let result = tokio::select! {
        result=resolver.routed(&magnet)=>result,
        value=axum::serve(listener,tracker)=>{value?;bail!("tracker stopped")},
        Err(error)=traffic.upload(&mut server,&seed)=>return Err(error),
    };
    trace.push(json!({"action":"request","args":[route,private],"state":{
        "metadata":traffic.metadata,"tracker":contacted.load(SeqCst),
    }}));
    trace.push(json!({"action":"layers","args":[],"state":{
        "alternate":traffic.alternate,"proofs":traffic.proofs,"dht":traffic.dht,"pex":traffic.pex,"punch":traffic.punch,
    }}));
    trace.push(json!({"action":"finish","args":[],"state":{
        "resolved":result.as_ref().is_ok_and(|link|link.meta.info_dict_bytes==seed.info),
        "retained":result.as_ref().is_ok_and(|link|link.hints.contacts().any(|(address,_)|address==remote)),
    }}));
    Ok(trace)
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0029_magnet() -> Result<()> {
    for route in [1, 2, 0, 3] {
        for private in [false, true] {
            let trace = timeout(Duration::from_secs(8), resolve(route, private)).await??;
            trace_model("bep_0029_magnet", 29, trace);
        }
    }
    Ok(())
}

// Retain the metadata channel after connect() returns. A private tracker
// change must still release the independent UDP actor and its retries.
async fn revoke(proof: bool) -> Result<Vec<Value>> {
    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let mut server = port(&stop).await?;
    let client = port(&stop).await?;
    let routes = SwarmRoutes::default().with_utp(Some(&client));
    let seed = Seed::library(true)?;
    let expected = MetadataIdentity::V1(Sha1::digest(&seed.info).into());
    let hash = expected.wire_hash();
    let alternate =
        proof.then(|| MetadataIdentity::V2(Sha256::digest(&seed.info).into()).wire_hash());
    let access = routes
        .network(SwarmIdentity::new(hash, Discovery::TrackerOnly))
        .join_trackers();
    let mut round = access.begin().await;
    round.select("https://first.invalid").await;
    let trackers = Arc::new(TrackerClient::new());
    let tracker = TrackerSession::new(
        trackers.clone(),
        AnnounceList::from_tiers(vec![]),
        access.clone(),
        hash,
        [7; 20],
        std::num::NonZeroU16::new(6881),
        1,
    );
    let resolver = MagnetLookup::new(routes, trackers, [7; 20], std::num::NonZeroU16::new(6881));
    let peer = resolver.peer(expected, hash);
    let mut traffic = Traffic::default();
    let mut trace = vec![json!({"state":{"alternate":traffic.alternate}})];
    let endpoint = server.outbound().local_addr().into();
    let (held, remote) = tokio::join!(
        tracker.peer_task(peer.connect(endpoint, alternate, Origin::Tracker(&tracker))),
        traffic.accept(&mut server, alternate.unwrap_or(hash))
    );
    let held = held.context("tracker ended prematurely")??;
    let mut remote = remote?;
    trace.push(json!({"action":"hold","args":[proof],"state":{
        "alternate":held.v2,"dht":traffic.dht,"pex":traffic.pex,"punch":traffic.punch,
    }}));
    round.select("https://second.invalid").await;
    let closed = matches!(
        timeout(Duration::from_millis(750), remote.next()).await,
        Ok(None | Some(Err(_)))
    );
    trace.push(json!({"action":"switch","args":[],"state":{"closed":closed}}));
    drop(held);
    Ok(trace)
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0029_magnet_scope() -> Result<()> {
    for proof in [false, true] {
        let trace = timeout(Duration::from_secs(8), revoke(proof)).await??;
        trace_model("bep_0029_magnet", 29, trace);
    }
    Ok(())
}
