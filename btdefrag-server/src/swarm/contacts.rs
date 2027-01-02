//! Shared scheduling for ordinary peer connections. Rendezvous opens
//! bypass this queue so the participants can start µTP simultaneously.
use super::{
    inbound::IncomingPeer,
    outbound::{DialPace, DialReport, OutboundHandshake},
};
use crate::{
    bep::{
        bep_0023::{NamedPeer, PeerEndpoint, PeerTarget},
        bep_0040::PeerPriority,
    },
    tracker::TrackerSession,
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    time::Duration,
};
use tokio::time::Instant;

pub(super) const CONNECT_INTERVAL: Duration = Duration::from_secs(30);
pub(super) type Connections = tokio::task::JoinSet<(PeerTarget, anyhow::Result<IncomingPeer>)>;

#[derive(Debug, Default)]
pub(super) struct DialHistory {
    until: Option<Instant>,
    failures: u32,
    pub(super) attempts: u64,
}

impl DialHistory {
    pub(super) fn ready(&self) -> bool {
        self.until.is_none_or(|until| Instant::now() >= until)
    }
    fn recent(&self) -> bool {
        self.until
            .is_some_and(|until| until + Duration::from_secs(600) > Instant::now())
    }
    pub(super) fn disconnected(&mut self) {
        self.until = Some(Instant::now() + CONNECT_INTERVAL);
    }
    pub(super) fn finish(&mut self, failed: bool) {
        self.attempts += 1;
        let delay = if failed {
            30 << self.failures.min(4)
        } else {
            30
        };
        self.until = Some(Instant::now() + Duration::from_secs(delay));
        self.failures = if failed {
            self.failures.saturating_add(1)
        } else {
            0
        };
    }
}

/// Keep the v2 swarm identity and expected peer ID with the endpoint.
#[derive(Default)]
pub(super) struct DialQueue {
    pace: DialPace,
    pub(super) report: DialReport,
    contacts: Vec<(PeerEndpoint, Option<[u8; 20]>)>,
    pub(super) names: VecDeque<NamedPeer>,
    resolving: Vec<NamedPeer>,
    attempted: HashSet<SocketAddr>,
    pub(super) redial: HashMap<SocketAddr, DialHistory>,
    pub(super) named_redial: HashMap<String, DialHistory>,
}

impl DialQueue {
    /// SOCKS CONNECT resolves names remotely. The proxy address does not
    /// identify these peers or participate in IP-based scheduling.
    pub(super) fn referred(&mut self, name: NamedPeer) -> bool {
        if let Some(old) = self
            .names
            .iter_mut()
            .chain(&mut self.resolving)
            .find(|old| old.same_endpoint(&name))
        {
            *old = old.refreshed(name);
            return false;
        }
        if self.names.len() >= 32 {
            return false;
        }
        self.names.push_back(name);
        true
    }

    pub(super) fn reserve_name(&mut self) -> Option<NamedPeer> {
        let position = self.names.iter().position(|name| {
            self.named_redial
                .get(&name.endpoint_key())
                .is_none_or(DialHistory::ready)
        })?;
        let name = self.names.remove(position)?;
        self.resolving.push(name.clone());
        Some(name)
    }

    /// A later tracker answer may have supplied an identity while this
    /// endpoint was connecting. Check that identity before admitting it.
    pub(super) fn resolved(&mut self, name: &NamedPeer) -> Option<NamedPeer> {
        let slot = self
            .resolving
            .iter()
            .position(|peer| peer.same_endpoint(name))?;
        Some(self.resolving.swap_remove(slot))
    }

    pub(super) fn learn(&mut self, addr: SocketAddr, secondary: Option<[u8; 20]>) -> bool {
        self.remember(addr.into(), secondary)
    }
    pub(super) fn remember(&mut self, addr: PeerEndpoint, secondary: Option<[u8; 20]>) -> bool {
        if !addr.dialable() {
            return false;
        }
        if let Some((contact, known)) = self
            .contacts
            .iter_mut()
            .find(|(peer, _)| peer.as_ref() == addr.as_ref())
        {
            *contact = contact.refreshed(addr);
            *known = secondary.or(*known);
            return false;
        }
        if self.contacts.len() >= 4096 {
            return false;
        }
        self.contacts.push((addr, secondary));
        true
    }
    pub(super) fn target(&self, addr: SocketAddr) -> PeerEndpoint {
        let target = PeerEndpoint::from(addr);
        self.contacts
            .iter()
            .find(|(peer, _)| peer.as_ref() == target.as_ref())
            .map(|(peer, _)| *peer)
            .unwrap_or(target)
    }
    pub(super) fn via(&self, addr: SocketAddr) -> Option<[u8; 20]> {
        self.contacts
            .iter()
            .find(|(peer, _)| *peer.as_ref() == addr)
            .and_then(|(_, secondary)| *secondary)
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = &SocketAddr> {
        self.contacts.iter().map(|(peer, _)| peer.as_ref())
    }
    pub(super) fn len(&self) -> usize {
        self.contacts.len()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.contacts.is_empty()
    }

    /// Only scheduled attempts count. Give every eligible contact a turn
    /// before a refused connection can take another slot in the next round.
    pub(super) fn select(
        &mut self,
        priority: &PeerPriority,
        busy: &HashSet<SocketAddr>,
        limit: usize,
    ) -> Vec<SocketAddr> {
        let (fresh, retries): (Vec<_>, Vec<_>) = self
            .iter()
            .filter(|peer| !busy.contains(peer))
            .copied()
            .partition(|peer| !self.attempted.contains(peer));
        let mut selected = priority.prioritized(fresh);
        selected.truncate(limit);
        let mut start = 0;
        if selected.len() < limit && !retries.is_empty() {
            start = selected.len();
            self.attempted.clear();
            selected.extend(
                priority
                    .prioritized(retries)
                    .into_iter()
                    .take(limit - start),
            );
        }
        self.attempted.extend(&selected[start..]);
        selected
    }

    pub(super) fn prune(&mut self) {
        self.redial.retain(|_, history| history.recent());
        self.named_redial.retain(|_, history| history.recent());
    }

    pub(super) fn complete(
        &mut self,
        pending: &mut HashSet<SocketAddr>,
        target: PeerTarget,
        result: anyhow::Result<IncomingPeer>,
        failed: impl FnOnce(SocketAddr),
    ) -> Option<(IncomingPeer, Option<NamedPeer>)> {
        self.report.record(&result);
        match target {
            PeerTarget::Socket(peer) => {
                let addr = *peer.as_ref();
                pending.remove(&addr);
                self.redial.entry(addr).or_default().finish(result.is_err());
                match result {
                    Ok(incoming) => Some((incoming, None)),
                    Err(e) => {
                        log::trace!("outbound connection to {addr} failed: {e:#}");
                        failed(addr);
                        None
                    }
                }
            }
            PeerTarget::Named(name) => {
                self.named_redial
                    .entry(name.endpoint_key())
                    .or_default()
                    .finish(result.is_err());
                // Release the reservation even on failure. The proxy socket
                // cannot identify the remote peer for a BEP 55 introduction.
                let current = self.resolved(&name)?;
                Some((result.ok()?, Some(current)))
            }
        }
    }

    pub(super) fn cooling(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        self.redial
            .iter()
            .filter_map(|(addr, history)| (!history.ready()).then_some(*addr))
    }

    pub(super) fn reserve_start(
        &mut self,
        target: &PeerTarget,
        rng: &mut impl rand::Rng,
    ) -> Instant {
        let retry = match target {
            PeerTarget::Socket(peer) => self.redial.contains_key(peer.as_ref()),
            PeerTarget::Named(peer) => self.named_redial.contains_key(&peer.endpoint_key()),
        };
        self.pace.reserve(retry, rng)
    }

    pub(super) fn dial(
        &mut self,
        connections: &mut Connections,
        trackers: &TrackerSession,
        connector: OutboundHandshake,
        target: PeerTarget,
    ) {
        let pending = target.clone();
        let start = self.reserve_start(&target, &mut rand::rng());
        // Reserve capacity now, but let revocation interrupt the wait and
        // give the eventual connect and handshake their entire shared budget.
        let dial = trackers.peer_task(async move {
            tokio::time::sleep_until(start).await;
            connector.dial(pending, Duration::from_secs(10)).await
        });
        connections.spawn(async move {
            (
                target,
                dial.await
                    .unwrap_or_else(|| anyhow::bail!("private tracker changed")),
            )
        });
    }
}
