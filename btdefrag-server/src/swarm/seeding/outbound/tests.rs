use super::*;
use crate::{
    bep::{
        bep_0009::MetadataSource, bep_0010::PeerExtensionMap, bep_0011::PexMessage,
        bep_0027::Discovery, bep_0029::UtpPort, bep_0052::metainfo::TorrentVersion,
        bep_0055::Holepunch, conformance::trace_model,
    },
    swarm::{inbound::SwarmRoutes, network::SwarmIdentity, rendezvous::Rendezvous},
};
use anyhow::Result;
use serde_json::json;

const LOCAL: [u8; 20] = [1; 20];
const RELAY: [u8; 20] = [2; 20];
const TOPIC: [u8; 20] = [3; 20];

fn peer(id: [u8; 20]) -> (PeerHandle, mpsc::Receiver<PeerCommand>) {
    let (cmd_tx, rx) = mpsc::channel(4);
    (
        PeerHandle {
            cmd_tx,
            stats: PeerStats::connected(id, Instant::now().into_std()),
            addr: SocketAddr::from(([11, 22, 33, id[0]], 6881)),
            named: None,
            outbound_since: Some(Instant::now()),
        },
        rx,
    )
}

fn seed(network: SwarmNetwork, db: &OwnDb) -> Result<SeedingSwarm> {
    let layout = TorrentLayout::from_resolved(TOPIC, 16384, TorrentVersion::V1Only, vec![]);
    let hashes = HashSource::new(16384, Default::default(), &layout, vec![]);
    let view = SeedView::measured(layout, Bitfield::empty(0))?;
    let (_, updates) = tokio::sync::watch::channel(Arc::new(view));
    let (event_tx, event_rx) = mpsc::channel(8);
    let (_, incoming_rx) = mpsc::channel(1);
    let trackers = TrackerSession::new(
        Arc::new(TrackerClient::new()),
        AnnounceList::from_tiers(vec![]),
        network.join_trackers(),
        TOPIC,
        LOCAL,
        None,
        0,
    );
    let rendezvous = Rendezvous::new(LOCAL, &network, trackers.observations());
    Ok(SeedingSwarm {
        outbound: SeedDials::new(LOCAL, SeedBudget::default()),
        distribution: None,
        network,
        info_hash: TOPIC,
        updates,
        trackers,
        db: db.clone(),
        listen_port: None,
        cancel: CancellationToken::new(),
        incoming_rx,
        peers: HashMap::new(),
        published_peers: PublishedPeers::default(),
        choking: UploadSlots::new(4),
        event_tx,
        event_rx,
        activity: Default::default(),
        http_uploads: tokio::sync::watch::channel(0).1,
        info_metadata: MetadataSource::verified(TOPIC, None),
        hashes,
        rendezvous,
        pex_state: PexState::default(),
    })
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055_seed() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let cancel = CancellationToken::new();
    let (port, _) = UtpPort::bind(Some("127.0.0.1:0".parse()?), None, cancel.clone()).await?;
    let routes = SwarmRoutes::default().with_utp(port.as_ref());
    let target: SocketAddr = "12.34.56.78:9000".parse()?;
    let priority = PeerPriority::new(6881);
    let extensions =
        PeerExtensionMap::default().negotiated(b"d1:md6:ut_pexi6e12:ut_holepunchi7eee")?;
    for case in 0..16 {
        let (public, willing, idle, withdrew) =
            (case & 1 != 0, case & 2 != 0, case & 4 != 0, case & 8 != 0);
        let policy = if public {
            Discovery::Public
        } else {
            Discovery::TrackerOnly
        };
        let mut swarm = seed(routes.network(SwarmIdentity::new(TOPIC, policy)), &db)?;
        let (handle, mut commands) = peer(RELAY);
        swarm
            .pex_state
            .connected(RELAY, handle.addr, Direction::Outbound);
        swarm.peers.insert(RELAY, handle);
        swarm
            .handle_peer_event(PeerEvent::ExtensionHandshake {
                peer_id: RELAY,
                negotiated: Arc::new(extensions.clone()),
            })
            .await;
        let mut run = vec![json!({"state":{"pending":!swarm.outbound.pending.is_empty()}})];
        let mut data = b"d5:added6:\x0c\x22\x38\x4e\x23\x287:added.f1:".to_vec();
        data.extend([if willing { 8 } else { 0 }, b'e']);
        swarm
            .handle_peer_event(PeerEvent::PexReceived {
                peer_id: RELAY,
                message: PexMessage::decode(&data)?,
            })
            .await;
        if !idle {
            swarm
                .handle_peer_event(PeerEvent::Interested { peer_id: RELAY })
                .await;
            assert!(matches!(commands.try_recv(), Ok(PeerCommand::Unchoke)));
        }
        // Select through the real queue, but inject the failure before
        // opening a socket. Only the local µTP listener is real.
        swarm.outbound.next = Instant::now();
        let attempt =
            swarm
                .outbound
                .sample(&swarm.network, &priority, &swarm.peers, &swarm.pex_state);
        run.push(
            json!({"action":"offer","args":[public,willing,idle],"state":{
                "pending":swarm.outbound.pending.contains(&target)
            }}),
        );
        if withdrew {
            swarm
                .handle_peer_event(PeerEvent::PexReceived {
                    peer_id: RELAY,
                    message: PexMessage::decode(b"d7:dropped6:\x0c\x22\x38\x4e\x23\x28e")?,
                })
                .await;
        }
        if let Some((peer, _)) = attempt {
            swarm
                .finish_dial(peer, Err(anyhow::anyhow!("connection timeout")))
                .await;
        }
        let requested = matches!(commands.try_recv(), Ok(PeerCommand::SendHolepunch(Holepunch::Rendezvous(addr))) if addr == target);
        run.push(json!({"action":"timeout","args":[withdrew],"state":{
            "pending":!swarm.outbound.pending.is_empty(), "requested":requested
        }}));
        trace_model("bep_0055_seed", 55, run);
    }
    cancel.cancel();
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn seed_limits_span_views_and_cooldowns_survive_rediscovery() {
    let budget = SeedBudget::default();
    let network = SwarmIdentity::new(TOPIC, Discovery::Public).on(None);
    let priority = PeerPriority::new(6881);
    let peers = HashMap::new();
    let pex = PexState::default();
    let pick = |s: &mut SeedDials| s.sample(&network, &priority, &peers, &pex);
    let mut first = SeedDials::new(LOCAL, budget.clone());
    let mut second = SeedDials::new(LOCAL, budget.clone());
    let addr = "127.0.0.1:1234".parse().unwrap();
    for s in [&mut first, &mut second] {
        s.contacts.learn(addr, None);
        assert!(
            (Duration::from_secs(1)..=Duration::from_secs(4)).contains(&(s.next - Instant::now()))
        );
        assert!(pick(s).is_none());
    }
    tokio::time::advance(Duration::from_secs(4)).await;
    let (target, _) = pick(&mut first).unwrap();
    assert!(pick(&mut second).is_none());
    assert!(
        (Duration::from_secs(15)..=Duration::from_secs(30))
            .contains(&(first.next - Instant::now()))
    );
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(pick(&mut first).is_none());
    assert!(pick(&mut second).is_some());
    first.contacts.complete(
        &mut first.pending,
        target,
        Err(anyhow::anyhow!("refused")),
        |a| assert_eq!(a, addr),
    );
    first.contacts.learn(addr, None);
    tokio::time::advance(Duration::from_secs(29)).await;
    assert!(pick(&mut first).is_none());
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(pick(&mut first).is_some());
    first.connections.spawn(std::future::pending());
    first.revoke().await;
    assert!(first.contacts.is_empty() && first.pending.is_empty() && first.connections.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_full_sample_rotates_only_when_idle_with_another_contact() {
    let network = SwarmIdentity::new(TOPIC, Discovery::Public).on(None);
    let mut s = SeedDials::new(LOCAL, SeedBudget::default());
    let mut peers = HashMap::new();
    let mut replies = vec![];
    for i in 1..=SAMPLE_SIZE as u8 {
        let (handle, commands) = peer([i; 20]);
        peers.insert([i; 20], handle);
        replies.push(commands);
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    let priority = PeerPriority::new(6881);
    let pex = PexState::default();
    assert!(!s.room(&peers));
    s.contacts.learn("127.0.0.1:6543".parse().unwrap(), None);
    assert!(s.sample(&network, &priority, &peers, &pex).is_none());
    assert!(replies.iter().all(mpsc::Receiver::is_empty));
    tokio::time::advance(IDLE_LIFETIME).await;
    assert!(s.sample(&network, &priority, &peers, &pex).is_none());
    assert!(matches!(replies[0].try_recv(), Ok(PeerCommand::Shutdown)));
    assert!(replies.iter().all(mpsc::Receiver::is_empty));
}
