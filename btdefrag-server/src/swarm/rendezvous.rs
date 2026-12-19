//! BEP 55 joins two connected peers without proxying their data. Hold
//! introductions in the swarm so cancellation drops every pending dial.
use super::{inbound::IncomingPeer, network::SwarmNetwork, outbound::OutboundHandshake};
use crate::{
    bep::{
        bep_0011::{Direction, PexState},
        bep_0023::PeerEndpoint,
        bep_0024::ExternalIpConsensus,
        bep_0055::{Action, Holepunch, Introductions},
    },
    protocol::peer::PeerCommand,
};
use std::{collections::HashMap, net::SocketAddr, time::Duration};
use tokio::{sync::mpsc::Sender, task::JoinSet};

type PeerId = [u8; 20];
type Commands = Sender<PeerCommand>;

pub(super) struct Rendezvous {
    local: PeerId,
    network: SwarmNetwork,
    policy: Option<Introductions>,
    attempts: JoinSet<(SocketAddr, Option<IncomingPeer>)>,
    replacements: HashMap<PeerId, (IncomingPeer, Direction)>,
}

impl Rendezvous {
    pub(super) fn new(local: PeerId, network: &SwarmNetwork, votes: ExternalIpConsensus) -> Self {
        let policy = network
            .utp_addr()
            .filter(|_| network.allows_exchange())
            .map(|addr| Introductions::new(addr, votes));
        Self {
            local,
            network: network.clone(),
            policy,
            attempts: JoinSet::new(),
            replacements: HashMap::new(),
        }
    }

    pub(super) fn pending(&self) -> usize {
        self.attempts.len()
    }

    pub(super) async fn next(&mut self) -> Option<(SocketAddr, Option<IncomingPeer>)> {
        self.attempts.join_next().await?.ok()
    }

    pub(super) fn failed<'a>(
        &mut self,
        peers: &PexState,
        addr: SocketAddr,
        command: impl Fn(PeerId) -> Option<&'a Commands>,
    ) {
        if let Some(policy) = &mut self.policy
            && let Some((id, request)) = policy.failed(peers, addr)
            && let Some(tx) = command(id)
        {
            let _ = tx.try_send(PeerCommand::SendHolepunch(request));
        }
    }

    pub(super) fn receive<'a>(
        &mut self,
        peers: &PexState,
        from: PeerId,
        message: Holepunch,
        command: impl Fn(PeerId) -> Option<&'a Commands>,
        endpoint: impl FnOnce(SocketAddr) -> Option<PeerEndpoint>,
    ) -> Option<SocketAddr> {
        let tx = command(from)?;
        let policy = self.policy.as_mut()?;
        match policy.receive(peers, from, message, self.attempts.len() < 4) {
            Action::Ignore => {}
            Action::Reply(reply) => {
                let _ = tx.try_send(PeerCommand::SendHolepunch(reply));
            }
            Action::Introduce { to, caller, target } => {
                // Reserve both queue slots before telling either peer to dial.
                let first = tx.try_reserve().ok()?;
                let second = command(to)?.try_reserve().ok()?;
                first.send(PeerCommand::SendHolepunch(Holepunch::Connect(target)));
                second.send(PeerCommand::SendHolepunch(Holepunch::Connect(caller)));
            }
            Action::Open { target, secondary } => {
                let addr = SocketAddr::from(target);
                let peer = endpoint(addr)?;
                let handshake =
                    OutboundHandshake::new(self.local, self.network.clone().via(secondary));
                self.attempts.spawn(async move {
                    let result = handshake.dial_utp(peer, Duration::from_secs(10)).await;
                    (addr, result.ok())
                });
                return Some(addr);
            }
        }
        None
    }

    /// Both peers may complete both opens. Keep the stream initiated by
    /// the lower peer ID. Wait for the incumbent's final disconnect event
    /// before reusing the ID so it cannot remove the replacement.
    pub(super) fn candidate<'a>(
        &mut self,
        incoming: IncomingPeer,
        direction: Direction,
        peers: &PexState,
        command: impl FnOnce(PeerId) -> Option<&'a Commands>,
    ) -> Option<IncomingPeer> {
        if self.policy.is_some()
            && let Some(id) = incoming.preferred_over(self.local, direction, peers)
            && let Some(tx) = command(id)
            && !self.replacements.contains_key(&id)
            && tx.try_send(PeerCommand::Shutdown).is_ok()
        {
            self.replacements.insert(id, (incoming, direction));
            return None;
        }
        Some(incoming)
    }

    pub(super) fn released(&mut self, peer: PeerId) -> Option<(IncomingPeer, Direction)> {
        self.replacements.remove(&peer)
    }
}

#[cfg(test)]
mod tests;
