use super::*;
use crate::{
    bep::{
        bep_0003::handshake::Handshake,
        bep_0004::Capabilities,
        bep_0010::{ExtensionMessage, PeerExtensionMap},
        bep_0011::{PexMessage, PexSession},
        bep_0029::UtpPort,
        bep_0052::metainfo::TorrentVersion,
        conformance::trace_model,
    },
    swarm::{inbound::SwarmRoutes, network::SwarmIdentity, transport::PeerStream},
};
use anyhow::{Context, Result};
use serde_json::json;
use tokio::{
    sync::mpsc,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

const A: PeerId = [1; 20];
const B: PeerId = [2; 20];
const C: PeerId = [3; 20];

struct Node {
    port: UtpPort,
    cancel: CancellationToken,
    network: SwarmNetwork,
}

impl Node {
    async fn open() -> Result<Self> {
        let cancel = CancellationToken::new();
        let (port, _) = UtpPort::bind(Some("127.0.0.1:0".parse()?), None, cancel.clone()).await?;
        let port = port.unwrap();
        let network =
            SwarmRoutes::new(None)
                .with_utp(Some(&port))
                .network(SwarmIdentity::from_info(
                    [77; 20],
                    TorrentVersion::Hybrid,
                    Some(b"de"),
                )?);
        Ok(Self {
            port,
            cancel,
            network,
        })
    }

    fn relay(&self, id: PeerId) -> Rendezvous {
        Rendezvous::new(id, &self.network, Default::default())
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.cancel.cancel()
    }
}

fn extensions(enabled: bool) -> PeerExtensionMap {
    let id = if enabled { 7 } else { 0 };
    PeerExtensionMap::default()
        .negotiated(format!("d1:md6:ut_pexi6e12:ut_holepunchi{id}eee").as_bytes())
        .unwrap()
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055() -> Result<()> {
    let node = Node::open().await?;
    let mut run = Vec::new();
    for (caller, other) in [
        ("11.22.33.44:6881", "12.34.56.78:9000"),
        ("[2400:1010::2]:8443", "[2600:aaaa::3]:7890"),
    ] {
        let caller: SocketAddr = caller.parse()?;
        let other: SocketAddr = other.parse()?;
        for enabled in [false, true] {
            for kind in 0..=4 {
                let mut relay = node.relay(B);
                let (first, mut initiator) = mpsc::channel(1);
                let (second, mut target) = mpsc::channel(1);
                if run.is_empty() {
                    run.push(json!({"state":{"origin":initiator.try_recv().is_ok(),"target":target.try_recv().is_ok()}}));
                }
                let tx = |peer| match peer {
                    A => Some(&first),
                    C => Some(&second),
                    _ => None,
                };
                let mut peers = PexState::default();
                peers.connected(A, caller, Direction::Outbound);
                run.push(json!({"action":"join","args":[true,true],"state":{"offered":relay.policy.is_some()}}));
                peers.negotiated(A, &extensions(enabled));
                run.push(json!({"action":"negotiate","args":[enabled],"state":{"enabled":peers.punch_peer(A).is_some()}}));
                if kind != 2 {
                    peers.connected(C, other, Direction::Outbound);
                    peers.negotiated(C, &extensions(kind != 3));
                }
                let addr = match kind {
                    1 => SocketAddr::new(other.ip(), 0),
                    4 => node.port.outbound().local_addr(),
                    _ => other,
                };
                relay.receive(&peers, A, Holepunch::Rendezvous(addr), tx, |_| {
                    panic!("relay attempted to dial")
                });
                let response = initiator.try_recv().ok();
                let origin = matches!(response,Some(PeerCommand::SendHolepunch(Holepunch::Connect(a))) if a==other);
                let sent = matches!(target.try_recv(),Ok(PeerCommand::SendHolepunch(Holepunch::Connect(a))) if a==caller);
                let (error, echoed) = match response {
                    Some(PeerCommand::SendHolepunch(Holepunch::Error(a, code))) => {
                        (code as u32, addr == a)
                    }
                    _ => (0, false),
                };
                run.push(json!({"action":"request","args":[kind],"state":{"origin":origin,"target":sent,"error":error,"echoed":echoed}}));
                assert!(initiator.try_recv().is_err() && target.try_recv().is_err());
                if enabled && kind == 0 {
                    second.try_send(PeerCommand::Choke)?;
                    node.relay(B).receive(
                        &peers,
                        A,
                        Holepunch::Rendezvous(addr),
                        tx,
                        |_| unreachable!(),
                    );
                    assert!(initiator.try_recv().is_err());
                }
            }
        }
    }
    trace_model("bep_0055", 55, run);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055_connect() -> Result<()> {
    let source = Node::open().await?;
    let primary = source.network.wire_hashes().next().unwrap();
    let secondary = source.network.wire_hashes().nth(1).unwrap();
    let addr: SocketAddr = "12.34.56.78:9000".parse()?;
    let mut run = vec![json!({"state":{"dialed":source.relay(A).pending()>0}})];
    for v2 in [false, true] {
        for case in 0..6 {
            let mut target = Node::open().await?;
            let mut host = source.relay(A);
            let mut peers = PexState::default();
            let (cmd, mut commands) = mpsc::channel(4);
            let tx = |id| (id == B).then_some(&cmd);
            peers.connected_via(
                B,
                "11.11.11.11:6881".parse()?,
                Direction::Outbound,
                v2.then_some(secondary),
            );
            peers.negotiated(B, &extensions(true));
            let now = Instant::now();
            let flag = case != 1;
            // Simulate a translated uTP port distinct from the internal TCP listener.
            let mut publisher = PexState::default();
            publisher.connected(A, "11.22.33.44:6881".parse()?, Direction::Outbound);
            publisher.negotiated(A, &extensions(true));
            publisher.connected(C, addr, Direction::Inbound);
            publisher.observed_utp(C);
            let claimed_port = if flag { 9999 } else { 9000 };
            let target_extensions =
                extensions(flag).negotiated(format!("d1:pi{claimed_port}ee").as_bytes())?;
            publisher.negotiated(C, &target_extensions);
            let mut referral = None;
            publisher.broadcast(|id, contacts| {
                if id == A {
                    referral = PexSession::default().diff(A, &contacts, now);
                }
            });
            let raw = referral.context("missing advertised endpoint")?.encode();
            peers.received(B, PexMessage::decode(&raw)?, now);
            let candidates = peers.candidates(std::iter::empty(), 1);
            assert_eq!(candidates.len(), 1);
            let offered = candidates[0].0;
            run.push(json!({"action":"join","args":[v2,flag],"state":{"v2":candidates[0].1.is_some(),"referral":offered==addr && peers.relay_for(addr)==Some(B)}}));
            if case == 2 {
                peers.received(
                    B,
                    PexMessage::decode(b"d7:dropped6:\x0c\x22\x38\x4e\x23\x28e")?,
                    now + Duration::from_secs(61),
                );
                run.push(json!({"action":"withdraw","args":[],"state":{"referral":peers.relay_for(addr).is_some()}}));
            }
            let success = case == 3;
            if success {
                peers.connected(C, addr, Direction::Outbound)
            } else {
                host.failed(&peers, addr, tx)
            }
            let requested = matches!(commands.try_recv(), Ok(PeerCommand::SendHolepunch(Holepunch::Rendezvous(target))) if target==addr);
            run.push(json!({"action":"direct","args":[success],"state":{"connected":peers.connected_to(addr).is_some(),"requested":requested}}));
            let valid = case != 4;
            let willing = case != 5;
            let dest = if valid {
                addr
            } else {
                "127.0.0.1:9999".parse()?
            };
            // Keep every datagram on loopback. Validate the real selected
            // endpoint first, then supply the test peer's local socket.
            let accept = |endpoint| {
                assert_eq!(endpoint, addr);
                willing.then(|| target.port.outbound().local_addr().into())
            };
            let message = Holepunch::Connect(dest);
            let dialing = host.receive(&peers, B, message, tx, accept);
            let duplicate = host.receive(&peers, B, message, tx, |_| panic!("duplicate dial"));
            assert_eq!(duplicate, None);
            let dialed = host.pending();
            assert!(dialed <= 1);
            let mut alternate = false;
            if dialing.is_some() {
                let (mut stream, _) =
                    timeout(Duration::from_secs(5), target.port.accept()).await??;
                let hello = timeout(Duration::from_secs(5), Handshake::read(&mut stream)).await??;
                alternate = hello.identifies(&secondary);
                let hash = if alternate { secondary } else { primary };
                assert!(hello.identifies(&hash));
                Handshake::new(hash, C).write(&mut stream).await?;
                let (_, peer) = timeout(Duration::from_secs(5), host.next())
                    .await?
                    .context("dial result")?;
                assert!(peer.context("missing peer")?.is_utp());
            }
            let answered = commands.try_recv().is_ok();
            run.push(json!({"action":"connect","args":[valid,willing],"state":{"dialed":dialed==1,"alternate":alternate,"answered":answered}}));
        }
    }
    trace_model("bep_0055_connect", 55, run);
    Ok(())
}

// Two simultaneous opens. Feed completed streams to each actor in
// both orders. Check the kept endpoints can still exchange data.
fn choose_stream(
    mut actor: Rendezvous,
    remote: PeerId,
    addr: SocketAddr,
    first_out: bool,
    outbound: PeerStream,
    inbound: PeerStream,
) -> Result<(PeerStream, bool, usize)> {
    let mut peers = PexState::default();
    let (incumbent, other, first, second) = if first_out {
        (outbound, inbound, Direction::Outbound, Direction::Inbound)
    } else {
        (inbound, outbound, Direction::Inbound, Direction::Outbound)
    };
    peers.connected(remote, addr, first);
    peers.observed_utp(remote);
    let incoming = IncomingPeer::new(
        other,
        addr,
        remote,
        Capabilities::BASE.into(),
        Handshake::new([77; 20], remote),
    );
    let (commands, mut received) = mpsc::channel(4);
    if let Some(dup) = actor.candidate(incoming, second, &peers, |id| {
        (id == remote).then_some(&commands)
    }) {
        assert!(dup.admit(&HashMap::from([(remote, ())])).is_none());
        assert!(received.try_recv().is_err());
        return Ok((incumbent, first == Direction::Outbound, 0));
    }
    assert!(matches!(received.try_recv(), Ok(PeerCommand::Shutdown)));
    peers.disconnected(remote);
    let (next, admitted) = actor.released(remote).context("replacement missing")?;
    assert!(actor.released(remote).is_none());
    let (stream, ..) = next
        .admit::<()>(&HashMap::new())
        .context("admission failed")?;
    Ok((stream, admitted == Direction::Outbound, 1))
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055_cross() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut run = Vec::new();
    for first_low in [false, true] {
        for first_high in [false, true] {
            let mut low = Node::open().await?;
            let mut high = Node::open().await?;
            let a = low.port.outbound();
            let b = high.port.outbound();
            if run.is_empty() {
                run.push(json!({"state":{"chosen":low.relay(A).released(C).is_some()}}));
            }
            let (a_out, b_out, (a_in, from_b), (b_in, from_a)) =
                timeout(Duration::from_secs(5), async {
                    tokio::try_join!(
                        a.connect(b.local_addr()),
                        b.connect(a.local_addr()),
                        low.port.accept(),
                        high.port.accept()
                    )
                })
                .await??;
            run.push(json!({"action":"first","args":[first_low,first_high],"state":{"joined":from_b==b.local_addr() && from_a==a.local_addr()}}));
            let (mut left, low_out, x) = choose_stream(
                low.relay(A),
                C,
                from_b,
                first_low,
                PeerStream::Right(a_out),
                PeerStream::Right(a_in),
            )?;
            let (mut right, high_out, y) = choose_stream(
                high.relay(C),
                A,
                from_a,
                first_high,
                PeerStream::Right(b_out),
                PeerStream::Right(b_in),
            )?;
            left.write_all(b"hello").await?;
            let mut data = [0u8; 5];
            let result = timeout(Duration::from_secs(3), right.read_exact(&mut data)).await;
            run.push(json!({"action":"second","args":[],"state":{"chosen":matches!(result,Ok(Ok(5)))&& &data==b"hello","low_out":low_out,"high_out":high_out,"replaced":x+y}}));
        }
    }
    trace_model("bep_0055_cross", 55, run);
    Ok(())
}
