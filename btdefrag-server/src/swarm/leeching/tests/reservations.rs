use super::*;
use crate::{
    bep::{bep_0003::handshake::Handshake, bep_0004::Capabilities, bep_0029::UtpPort, conformance},
    swarm::{
        inbound::SwarmRoutes, network::SwarmIdentity, rendezvous::Rendezvous, transport::PeerStream,
    },
};
use anyhow::Result;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};

// The lower ID wins the inbound tie when both uTP opens succeed.
const REMOTE: [u8; 20] = [0xaa; 20];

struct Race {
    swarm: LeechingSwarm,
    target: SocketAddr,
}

impl Race {
    async fn begin() -> Result<Self> {
        let (mut swarm, _, _) = test_swarm().await;
        let (port, _) = UtpPort::in_memory("127.0.0.1:6882".parse()?);
        swarm.network = SwarmRoutes::new(None)
            .with_utp(Some(&port))
            .network(SwarmIdentity::new(swarm.info_hash, Discovery::Public));
        swarm.rendezvous = Rendezvous::new(swarm.peer_id, &swarm.network, Default::default());
        let target = "127.0.0.1:6881".parse()?;
        swarm.discovered(target, swarm.info_hash);
        // Suspend at the instant the selected outbound attempt is reserved.
        let batch = swarm.dial_batch();
        assert_eq!(batch[0].0, target);
        swarm.pending_addrs.insert(target);
        Ok(Self { swarm, target })
    }

    fn observe(&mut self) -> Value {
        json!({
            "active":self.swarm.peer_count() != 0,
            "retry":self.swarm.dial_batch().iter().any(|(addr, _)| *addr == self.target)
        })
    }

    fn peer(&self, stream: PeerStream, socket: SocketAddr) -> IncomingPeer {
        IncomingPeer::new(
            stream,
            socket,
            REMOTE,
            Capabilities::BASE.into(),
            Handshake::new(self.swarm.info_hash, REMOTE),
        )
    }

    fn utp(&self) -> IncomingPeer {
        let (_, stream) = UtpPort::in_memory(self.target);
        self.peer(PeerStream::Right(stream), self.target)
    }

    async fn inbound(&mut self, alias: bool) -> Result<Option<TcpStream>> {
        if !alias {
            self.swarm.handle_peer(self.utp(), Direction::Inbound).await;
            return Ok(None);
        }
        // The source of an incoming TCP stream is not its advertised listener.
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let sender = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, addr) = listener.accept().await?;
        self.swarm
            .handle_peer(
                self.peer(PeerStream::Left(socket), addr),
                Direction::Inbound,
            )
            .await;
        let handshake = format!("d1:pi{}ee", self.target.port());
        let negotiated = PeerExtensionMap::default().negotiated(handshake.as_bytes())?;
        self.swarm
            .handle_peer_event(PeerEvent::ExtensionHandshake {
                peer_id: REMOTE,
                negotiated: Arc::new(negotiated),
            })
            .await;
        assert_eq!(self.swarm.pex_state.connected_to(self.target), Some(REMOTE));
        Ok(Some(sender))
    }

    async fn disconnect(&mut self) -> Value {
        self.swarm
            .handle_peer_event(PeerEvent::Disconnected { peer_id: REMOTE })
            .await;
        json!({"action":"disconnect","args":[],"state":self.observe()})
    }

    async fn run(
        mut self,
        alias: bool,
        traversal: bool,
        success: bool,
        leave_first: bool,
    ) -> Result<()> {
        let mut trace = vec![json!({"state":self.observe()})];
        let _keep_open = self.inbound(alias).await?;
        tokio::time::pause();
        trace.push(json!({"action":"inbound","args":[],"state":self.observe()}));
        if leave_first {
            trace.push(self.disconnect().await);
        }
        let outcome = success.then(|| self.utp());
        if traversal {
            self.swarm.finish_traversal(self.target, outcome).await;
        } else {
            let target = PeerTarget::Socket(self.swarm.known_peers.target(self.target));
            self.swarm
                .finish_dial(
                    target,
                    outcome.ok_or_else(|| anyhow::anyhow!("dial timeout")),
                )
                .await;
        }
        trace.push(json!({"action":"finish","args":[traversal,success],"state":self.observe()}));
        if !leave_first || success {
            trace.push(self.disconnect().await);
        }
        assert!(!self.swarm.pending_addrs.contains(&self.target));
        tokio::time::advance(CONNECT_INTERVAL).await;
        trace.push(json!({"action":"cooled","args":[],"state":self.observe()}));
        tokio::time::resume();
        conformance::trace_model("bep_0055_reservations", 55, trace);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055_reservations() -> Result<()> {
    for alias in [false, true] {
        for traversal in [false, true] {
            for success in [true, false] {
                for leave_first in [false, true] {
                    Race::begin()
                        .await?
                        .run(alias, traversal, success, leave_first)
                        .await?;
                }
            }
        }
    }
    Ok(())
}
