//! Loopback peer with an independent wire codec. Hold an accepted connection
//! outside a swarm until its private tracker has changed. The UDP dispatcher
//! and DHT both remain alive, even after this particular peer is revoked.
use super::*;
use crate::{
    bep::{
        bep_0004::Capabilities, bep_0005::node::DhtNode, bep_0012::AnnounceList,
        bep_0052::metainfo::TorrentVersion, conformance,
    },
    swarm::outbound::OutboundHandshake,
    tracker::{TrackerClient, TrackerSession},
};
use serde_json::{Value, json};
use tokio::net::UdpSocket;

const TOPIC: [u8; 20] = [9; 20];
const LOCAL: [u8; 20] = [1; 20];
const TIMEOUT: Duration = Duration::from_secs(5);

struct Endpoint(UdpSocket);

impl Endpoint {
    async fn send(&self, kind: u8, id: u16, seq: u16, ack: u16) -> Result<()> {
        let mut wire = vec![kind, 0];
        wire.extend(id.to_be_bytes());
        wire.extend(15u32.to_be_bytes());
        wire.extend(0u32.to_be_bytes());
        wire.extend(65536u32.to_be_bytes());
        wire.extend(seq.to_be_bytes());
        wire.extend(ack.to_be_bytes());
        if kind == 1 {
            Handshake::new(TOPIC, [8; 20])
                .advertising(Capabilities::BASE.with_dht())
                .write(&mut wire)
                .await?;
        }
        self.0.send(&wire).await?;
        Ok(())
    }

    async fn receive(&self) -> Result<Vec<u8>> {
        let mut wire = vec![0; 2048];
        let size = self.0.recv(&mut wire).await?;
        wire.truncate(size);
        Ok(wire)
    }

    async fn initial(&self, incoming: bool) -> Result<Vec<u8>> {
        if incoming {
            self.send(0x41, 65535, 1, 0).await?;
            let state = self.receive().await?;
            assert_eq!(&state[..4], &[0x21, 0, 255, 255]);
            let seq = u16::from_be_bytes([state[16], state[17]]);
            self.send(1, 0, 2, seq.wrapping_sub(1)).await?;
            assert_eq!(self.receive().await?[0], 0x21);
            self.receive().await
        } else {
            let (id, offer) = self.outgoing_offer().await?;
            // Deliver a valid handshake while withholding its cumulative ACK.
            self.send(1, id, 99, 1).await?;
            assert_eq!(self.receive().await?[0], 0x21);
            Ok(offer)
        }
    }

    async fn outgoing_offer(&self) -> Result<(u16, Vec<u8>)> {
        let syn = self.receive().await?;
        assert_eq!(syn[0], 0x41);
        let id = u16::from_be_bytes([syn[2], syn[3]]);
        self.send(0x21, id, 99, 1).await?;
        let offer = self.receive().await?;
        assert_eq!(&offer[48..68], &TOPIC);
        Ok((id, offer))
    }

    async fn after_switch(&self, initial: Option<&[u8]>) -> Result<Value> {
        self.0
            .send(b"d1:ad2:id20:abcdefghijklmnopqrste1:q4:ping1:t2:aa1:y1:qe")
            .await?;
        let mut shared = false;
        let mut repeated = false;
        let mut reset = false;
        while !shared || (initial.is_some() && !repeated && !reset) {
            let reply = self.receive().await?;
            match reply.first() {
                Some(b'd') => {
                    shared |= reply.windows(6).any(|p| p == b"1:y1:r")
                        && reply.windows(7).any(|p| p == b"1:t2:aa")
                }
                Some(0x31) => {
                    let initial = initial.context("reset without a dial")?;
                    assert_eq!(&reply[2..4], &initial[2..4]);
                    reset = true;
                }
                Some(1) => {
                    let initial = initial.context("data without a dial")?;
                    assert_eq!(&reply[16..18], &initial[16..18]);
                    assert_eq!(&reply[20..], &initial[20..]);
                    repeated = true;
                }
                _ => anyhow::bail!("unexpected UDP frame: {:?}", reply.first()),
            }
        }
        Ok(json!({"shared":shared,"reset":reset,"repeated":repeated}))
    }
}

enum Remote {
    Utp(Endpoint, Vec<u8>),
    Tcp(TcpStream),
}

impl Remote {
    async fn observed(&mut self) -> Result<Value> {
        use tokio::io::AsyncReadExt;
        match self {
            Self::Utp(peer, offer) => peer.after_switch(Some(offer)).await,
            Self::Tcp(socket) => {
                // Hold the local IncomingPeer throughout the read. A detached
                // socket must close even when its consumer never polls it.
                let mut data = [0; 1];
                let closed = match timeout(Duration::from_millis(250), socket.read(&mut data)).await
                {
                    Ok(Ok(0)) => true,
                    Ok(Err(error)) if error.kind() == std::io::ErrorKind::ConnectionReset => true,
                    Err(_) => false,
                    Ok(result) => anyhow::bail!("unexpected TCP traffic: {result:?}"),
                };
                Ok(json!({"closed":closed}))
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0029_handoff() -> Result<()> {
    replay("bep_0029_handoff", 29, true).await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0027_queue() -> Result<()> {
    replay("bep_0027_queue", 27, false).await
}

async fn replay(model: &str, bep: u16, utp: bool) -> Result<()> {
    let mut runs = Vec::new();
    for private in [true, false] {
        for incoming in [true, false] {
            for changed in [true, false] {
                runs.push(timeout(TIMEOUT, exercise(private, incoming, changed, utp)));
            }
        }
    }
    for trace in futures::future::join_all(runs).await {
        conformance::trace_model(model, bep, trace??);
    }
    Ok(())
}

async fn exercise(private: bool, incoming: bool, changed: bool, utp: bool) -> Result<Vec<Value>> {
    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let addr = tcp.local_addr()?;
    let (port, routes) = if utp {
        let (port, dht) = UtpPort::bind(Some(addr), Some(addr), stop.clone()).await?;
        let (node, _) = DhtNode::start_with_socket(dht.unwrap(), stop.clone()).await?;
        let routes = SwarmRoutes::new(Some(node)).with_utp(port.as_ref());
        (port, routes)
    } else {
        (None, SwarmRoutes::default())
    };
    let info = if private {
        b"d7:privatei1ee".as_slice()
    } else {
        b"de".as_slice()
    };
    let network = routes.network(SwarmIdentity::from_info(
        TOPIC,
        TorrentVersion::V1Only,
        Some(info),
    )?);
    let access = network.join_trackers();
    let tracker = TrackerSession::new(
        Arc::new(TrackerClient::new()),
        AnnounceList::from_tiers(vec![]),
        access.clone(),
        TOPIC,
        LOCAL,
        std::num::NonZeroU16::new(addr.port()),
        1,
    );
    let mut round = access.begin().await;
    round.select("https://a.invalid").await;
    let (sender, mut peers) = mpsc::channel(1);
    routes.register(&network, &sender, true).await;
    let pending = if utp { "queued" } else { "pending" };
    let mut trace = vec![json!({"state":{(pending):!peers.is_empty()}})];
    let service = tokio::spawn(
        InboundPeers::new(tcp, LOCAL, routes, stop.clone())
            .with_utp(port)
            .run(),
    );
    let (queued, mut remote) = if utp {
        let peer = Endpoint(UdpSocket::bind("127.0.0.1:0").await?);
        peer.0.connect(addr).await?;
        let (queued, offer) = if incoming {
            let packet = peer.initial(true).await?;
            (peers.recv().await.context("missing queued peer")?, packet)
        } else {
            let connector = OutboundHandshake::new(LOCAL, network).for_tracker(&tracker);
            let target = peer.0.local_addr()?;
            let queue = tracker.peer_task(connector.dial_utp(target.into(), TIMEOUT));
            let (result, packet) = tokio::join!(queue, peer.initial(false));
            (
                result.context("private scope closed prematurely")??,
                packet?,
            )
        };
        assert_eq!(&offer[48..68], &TOPIC);
        trace.push(json!({"action":"queue","args":[private,incoming],
        "state":{"queued":queued.is_utp(),"dht":offer[47]&1==1}}));
        (queued, Remote::Utp(peer, offer))
    } else {
        let (queued, peer) = if incoming {
            let mut remote = TcpStream::connect(addr).await?;
            Handshake::new(TOPIC, [8; 20]).write(&mut remote).await?;
            assert!(Handshake::read(&mut remote).await?.identifies(&TOPIC));
            (
                peers.recv().await.context("missing queued TCP peer")?,
                remote,
            )
        } else {
            let target = TcpListener::bind("127.0.0.1:0").await?;
            let connector = OutboundHandshake::new(LOCAL, network).for_tracker(&tracker);
            let queue = tracker.peer_task(connector.connect(target.local_addr()?, TIMEOUT));
            let serve = async {
                let (mut socket, _) = target.accept().await?;
                assert!(Handshake::read(&mut socket).await?.identifies(&TOPIC));
                Handshake::new(TOPIC, [8; 20]).write(&mut socket).await?;
                Ok::<_, anyhow::Error>(socket)
            };
            let (queued, peer) = tokio::join!(queue, serve);
            (queued.context("tracker ended")??, peer?)
        };
        trace.push(json!({"action":"enqueue","args":[private,incoming],"state":{"pending":!queued.is_utp()}}));
        (queued, Remote::Tcp(peer))
    };
    round
        .select(if changed {
            "https://b.invalid"
        } else {
            "https://a.invalid"
        })
        .await;
    trace.push(json!({"action":"select","args":[changed],"state":remote.observed().await?}));
    let released = queued.admit::<()>(&HashMap::new());
    trace.push(json!({"action":"admit","args":[],"state":{"admitted":released.is_some(),(pending):!peers.is_empty()}}));
    stop.cancel();
    service.await??;
    Ok(trace)
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055_shared() -> Result<()> {
    for private in [true, false] {
        for enabled in [true, false] {
            let trace = timeout(TIMEOUT, traverse(private, enabled)).await??;
            conformance::trace_model("bep_0055_shared", 55, trace);
        }
    }
    Ok(())
}

async fn traverse(private: bool, enabled: bool) -> Result<Vec<Value>> {
    use crate::{
        bep::{
            bep_0010::PeerExtensionMap,
            bep_0011::{Direction, PexState},
            bep_0055::Holepunch,
        },
        swarm::rendezvous::Rendezvous,
    };
    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let addr = tcp.local_addr()?;
    let (port, dht) = UtpPort::bind(Some(addr), Some(addr), stop.clone()).await?;
    let (node, _) = DhtNode::start_with_socket(dht.unwrap(), stop.clone()).await?;
    let local = LocalDiscovery::loopback();
    let routes = SwarmRoutes::new(Some(node))
        .with_utp(port.as_ref())
        .with_local_discovery(Some(local.clone()));
    let swarm = |hash, restricted| -> Result<_> {
        let info = if restricted {
            b"d7:privatei1ee".as_slice()
        } else {
            b"de".as_slice()
        };
        Ok(routes.network(SwarmIdentity::from_info(
            hash,
            TorrentVersion::V1Only,
            Some(info),
        )?))
    };
    let second = [42; 20];
    let active = swarm(TOPIC, private)?;
    let sibling = swarm(second, !private)?;
    let mut actor = Rendezvous::new(LOCAL, &active, Default::default());
    let mut trace = vec![json!({"state":{"pending":actor.pending()}})];
    let mut first = active.discover(std::num::NonZeroU16::new(addr.port()), stop.clone());
    let mut other = sibling.discover(std::num::NonZeroU16::new(addr.port()), stop.clone());
    let emitted = local.replay(&[TOPIC, second]).await?;
    assert_eq!(emitted.len(), 1);
    let learned = |item: (SocketAddr, [u8; 20]), hash| {
        assert_eq!(item.0, "127.0.0.1:9001".parse().unwrap());
        item.1 == hash
    };
    let alternate = other.try_recv().is_ok_and(|p| learned(p, second));
    assert_eq!(alternate, emitted.contains(&second));
    trace.push(json!({"action":"discover","args":[private,enabled],"state":{
        "published":emitted.contains(&TOPIC),"learned":first.try_recv().is_ok_and(|p|learned(p,TOPIC)),"other":alternate
    }}));

    let mut peers = PexState::default();
    let id = if enabled { 7 } else { 0 };
    let extensions = PeerExtensionMap::default()
        .negotiated(format!("d1:md12:ut_holepunchi{id}eee").as_bytes())?;
    let (tx, mut commands) = mpsc::channel(10);
    let mut attempts = Vec::new();
    for n in 1..=5 {
        let peer = Endpoint(UdpSocket::bind("127.0.0.1:0").await?);
        peer.0.connect(addr).await?;
        let local = peer.0.local_addr()?;
        let relay = [n + 10; 20];
        let target = SocketAddr::from(([11, 22, 33, n], 6881));
        peers.connected(
            relay,
            SocketAddr::from(([12, 22, 33, n], 6881)),
            Direction::Outbound,
        );
        peers.negotiated(relay, &extensions);
        let connect = Holepunch::Connect(target);
        // Authenticate the selected target before mapping its logical
        // Internet address to a real loopback peer. No outside datagrams.
        let selected = actor.receive(
            &peers,
            relay,
            connect,
            |_| Some(&tx),
            |address| {
                assert_eq!(address, target);
                Some(local.into())
            },
        );
        let duplicate = actor.receive(
            &peers,
            relay,
            connect,
            |_| Some(&tx),
            |_| panic!("duplicate dial"),
        );
        assert!(duplicate.is_none());
        let offer = if selected.is_some() {
            Some(peer.outgoing_offer().await?.1)
        } else {
            None
        };
        trace.push(json!({"action":"connect","args":[],"state":{
            "pending":actor.pending(),"dialed":selected==Some(target),"answered":commands.try_recv().is_ok(),
            "dht":offer.as_ref().is_some_and(|wire|wire[47]&1==1),
        }}));
        attempts.push((peer, offer));
    }
    // All admitted dials still await a BT response. Cancel the swarm while
    // leaving the public UDP dispatcher and its KRPC endpoint running.
    drop(actor);
    let (mut resets, mut repeats, mut shared) = (0, 0, true);
    for (peer, offer) in attempts {
        let receipt = peer.after_switch(offer.as_deref()).await?;
        resets += usize::from(receipt["reset"] == true);
        repeats += usize::from(receipt["repeated"] == true);
        shared &= receipt["shared"] == true;
    }
    trace.push(json!({"action":"close","args":[],"state":{"resets":resets,"repeats":repeats,"shared":shared}}));
    Ok(trace)
}
