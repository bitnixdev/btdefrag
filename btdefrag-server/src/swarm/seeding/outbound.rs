//! An idle seed samples one contact at a time. A live intermediary can
//! provide both PEX referrals and BEP 55 introductions after failed opens.
use super::*;
use crate::bep::bep_0023::PeerTarget;
use crate::bep::bep_0040::PeerPriority;
use crate::swarm::contacts::{Connections, DialQueue};
use crate::swarm::outbound::OutboundHandshake;
use rand::Rng;
use std::collections::HashSet;
use std::sync::Mutex;
use tokio::time::Instant;

#[cfg(test)]
mod tests;

const SAMPLE_SIZE: usize = 4;
const IDLE_LIFETIME: Duration = Duration::from_secs(120);

/// Bound simultaneous startup across the catalog. No token accumulation
/// and no queue of future reservations when thousands of views restart.
#[derive(Clone, Default)]
pub(in crate::swarm) struct SeedBudget(Arc<Mutex<Option<Instant>>>);

impl SeedBudget {
    fn claim(&self) -> bool {
        let mut until = self.0.lock().unwrap();
        let now = Instant::now();
        if until.is_some_and(|next| next > now) {
            return false;
        }
        *until = Some(now + Duration::from_millis(500));
        true
    }
}

pub(super) struct SeedDials {
    local: [u8; 20],
    budget: SeedBudget,
    pub(super) next: Instant,
    pub(super) contacts: DialQueue,
    pub(super) connections: Connections,
    pub(super) pending: HashSet<SocketAddr>,
    prefer_pex: bool,
}

impl SeedDials {
    pub(super) fn new(local: [u8; 20], budget: SeedBudget) -> Self {
        Self {
            local,
            budget,
            next: Self::soon(),
            contacts: DialQueue::default(),
            connections: Connections::new(),
            pending: HashSet::new(),
            prefer_pex: true,
        }
    }

    fn soon() -> Instant {
        Instant::now() + Duration::from_millis(rand::rng().random_range(1000..=4000))
    }

    pub(super) async fn revoke(&mut self) {
        self.connections.shutdown().await;
        *self = Self::new(self.local, self.budget.clone());
    }

    pub(super) fn room(&self, peers: &HashMap<[u8; 20], PeerHandle>) -> bool {
        peers
            .values()
            .filter(|p| p.outbound_since.is_some())
            .count()
            + self.pending.len()
            < SAMPLE_SIZE
    }

    fn sample(
        &mut self,
        network: &SwarmNetwork,
        priority: &PeerPriority,
        peers: &HashMap<[u8; 20], PeerHandle>,
        pex: &PexState,
    ) -> Option<(PeerTarget, Option<[u8; 20]>)> {
        if Instant::now() < self.next {
            return None;
        }
        self.next = Self::soon();
        self.contacts.prune();
        if !self.connections.is_empty()
            || !self.pending.is_empty()
            || peers.values().any(|p| p.stats.interested())
        {
            return None;
        }
        let mut busy: HashSet<_> = self.contacts.cooling().collect();
        busy.extend(peers.values().filter(|p| p.named.is_none()).map(|p| p.addr));
        busy.extend(pex.listeners());
        let direct = self.contacts.iter().any(|addr| !busy.contains(addr));
        let referral = if network.allows_exchange() && (self.prefer_pex || !direct) {
            pex.candidates(self.contacts.iter().chain(&busy), 1).pop()
        } else {
            None
        };
        let named = network.anonymous_mode() && !self.contacts.names.is_empty();
        if !direct && referral.is_none() && !named {
            return None;
        }
        if !self.room(peers) {
            // Preserve working relays while sampling. Retire at most one old,
            // uninterested connection when another candidate is waiting.
            if let Some((_, peer)) = peers
                .values()
                .filter_map(|p| Some((p.outbound_since?, p)))
                .filter(|(start, _)| start.elapsed() >= IDLE_LIFETIME)
                .min_by_key(|(start, _)| *start)
            {
                let _ = peer.cmd_tx.try_send(PeerCommand::Shutdown);
            }
            return None;
        }
        if !self.budget.claim() {
            return None;
        }
        let target = if named && let Some(name) = self.contacts.reserve_name() {
            (PeerTarget::Named(name), network.secondary_tracker())
        } else {
            let (addr, via) = if let Some(contact) = referral {
                self.prefer_pex = false;
                contact
            } else {
                self.prefer_pex = true;
                let addr = self.contacts.select(priority, &busy, 1).pop()?;
                (addr, self.contacts.via(addr))
            };
            self.pending.insert(addr);
            (PeerTarget::Socket(self.contacts.target(addr)), via)
        };
        self.next =
            Instant::now() + Duration::from_millis(rand::rng().random_range(15_000..=30_000));
        Some(target)
    }
}

impl SeedingSwarm {
    pub(super) fn sample_peer(&mut self) {
        let priority = self.trackers.observations().confirmed().fold(
            PeerPriority::new(self.listen_port.map_or(0, |port| port.get())),
            PeerPriority::observed,
        );
        let Some((target, via)) =
            self.outbound
                .sample(&self.network, &priority, &self.peers, &self.pex_state)
        else {
            return;
        };
        let connector = OutboundHandshake::new(self.outbound.local, self.network.clone().via(via))
            .for_tracker(&self.trackers);
        self.outbound.contacts.dial(
            &mut self.outbound.connections,
            &self.trackers,
            connector,
            target,
        );
    }

    pub(super) async fn finish_dial(
        &mut self,
        target: PeerTarget,
        result: anyhow::Result<IncomingPeer>,
    ) {
        if let Some((peer, named)) =
            self.outbound
                .contacts
                .complete(&mut self.outbound.pending, target, result, |addr| {
                    self.rendezvous.failed(&self.pex_state, addr, |id| {
                        self.peers.get(&id).map(|p| &p.cmd_tx)
                    })
                })
        {
            self.handle_peer(peer, Direction::Outbound, named).await;
        }
    }
}
