// Per-torrent swarm for downloading (leeching).
//
// Follows SeedingSwarm pattern but connects outbound to peers and
// requests pieces rather than serving them.

use super::multi_source::staged::Staged;
use crate::bep::bep_0003::choking::{PeerStats, UploadSlots};
use log::{debug, info, trace, warn};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, interval};
use tokio_util::sync::CancellationToken;

use super::{inbound::IncomingPeer, network::SwarmNetwork, peer_counts::PublishedPeers};
use crate::bep::bep_0003::bitfield::Bitfield;
use crate::bep::bep_0010::PeerExtensionMap;
use crate::bep::bep_0011::{Direction, PexState};
use crate::bep::bep_0012::AnnounceList;
use crate::bep::bep_0023::{NamedPeer, PeerEndpoint, PeerTarget};
use crate::bep::bep_0040::{PeerPriority, Rank};
use crate::db::own::OwnDb;
use crate::protocol::peer::{NegotiatedPeer, PeerCommand, PeerEvent};
use crate::swarm::outbound::{DialPace, DialReport, OutboundHandshake};
use crate::tracker::{Announcement, TrackerClient, TrackerSchedule, TrackerSession};

mod flow;
use flow::{DialHistory, Flow};

const PEER_CHANNEL_SIZE: usize = 128;
const MAX_PEERS: usize = 30;
const CONNECT_INTERVAL: Duration = Duration::from_secs(30);
// Start at 512 KiB, grow to 1 MiB within negotiated reqq.
const INITIAL_WINDOW: usize = 32;
const MAX_INFLIGHT_PER_PEER: usize = 64;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Events sent upstream from a leeching swarm to the multi-source download.
#[derive(Debug)]
pub enum SwarmEvent {
    Offers(Bitfield),
    BlockReceived {
        info_hash: [u8; 20],
        piece_index: u32,
        offset: u32,
        data: Vec<u8>,
    },
    PieceAvailabilityChanged {
        info_hash: [u8; 20],
        piece_index: u32,
        available: bool,
    },
    PeerConnected {
        info_hash: [u8; 20],
    },
    PeerDisconnected {
        info_hash: [u8; 20],
    },
}

/// Commands from multi-source download to a leeching swarm.
#[derive(Debug)]
pub enum SwarmCommand {
    /// A later public selection can contribute peers and new tracker tiers.
    Contacts(
        Vec<(SocketAddr, [u8; 20])>,
        crate::bep::bep_0012::TrackerTiers,
    ),
    RequestBlock {
        piece_index: u32,
        offset: u32,
        length: u32,
    },
    CancelBlock {
        piece_index: u32,
        offset: u32,
        length: u32,
    },
    Shutdown,
}

struct InFlight {
    raced: bool,
    block: (u32, u32, u32),
    sent: Instant,
}

// A dial authenticates a listening endpoint. An accepted TCP stream
// authenticates only its source IP until BEP 10 supplies a listening port.
#[derive(Clone, Copy)]
enum Reachability {
    Dialed,
    Accepted(Option<std::num::NonZeroU16>),
}

impl From<Direction> for Reachability {
    fn from(direction: Direction) -> Self {
        match direction {
            Direction::Inbound => Self::Accepted(None),
            Direction::Outbound => Self::Dialed,
        }
    }
}

impl Reachability {
    fn negotiated(self, peer: SocketAddr, handshake: &PeerExtensionMap) -> Self {
        match self {
            Self::Accepted(_) => handshake.listening_at(peer).map_or(self, |addr| {
                Self::Accepted(std::num::NonZeroU16::new(addr.port()))
            }),
            Self::Dialed => self,
        }
    }

    fn rank(self, priority: &PeerPriority, peer: SocketAddr) -> Option<Rank> {
        priority.rank(match self {
            Self::Accepted(port) => SocketAddr::new(peer.ip(), port.map_or(0, |port| port.get())),
            Self::Dialed => peer,
        })
    }
}

struct LeechingPeerHandle {
    stats: PeerStats,
    serving: bool,
    named: Option<NamedPeer>,
    reachability: Reachability,
    cmd_tx: mpsc::Sender<PeerCommand>,
    addr: SocketAddr,
    choking_us: bool,
    // V2 and FAST both keep requests across CHOKE. Only FAST can receive grants.
    allowed_fast: Option<Bitfield>,
    suggested: Option<u32>,
    request_window: usize,
    flow: Flow,
    inflight: Vec<InFlight>,
}

impl LeechingPeerHandle {
    fn permits(&self, index: u32) -> bool {
        !self.choking_us
            || self
                .allowed_fast
                .as_ref()
                .is_some_and(|set| set.contains(index))
    }

    fn choke(&mut self, retry: &mut VecDeque<(u32, u32, u32)>) {
        self.choking_us = true;
        self.flow.choked = Some(Instant::now());
        if self.allowed_fast.is_none() {
            retry.extend(self.inflight.drain(..).map(|r| r.block));
        }
    }

    fn reject(&mut self, block: (u32, u32, u32)) -> Option<(u32, u32, u32)> {
        let position = self.inflight.iter().position(|r| r.block == block)?;
        if let Some(grants) = &mut self.allowed_fast {
            grants.clear(block.0);
        }
        Some(self.inflight.swap_remove(position).block)
    }
}

/// Wire requests for a verified boundary are unnecessary as long as it
/// remains available to queued consumers in the shared cache.
#[derive(Clone)]
pub struct VerifiedPieces(Arc<[AtomicBool]>);

impl VerifiedPieces {
    pub(in crate::swarm) fn new(count: u32) -> Self {
        Self((0..count).map(|_| AtomicBool::new(false)).collect())
    }
    pub fn mark(&self, index: u32) {
        self.0[index as usize].store(true, Ordering::Relaxed);
    }
    pub(super) fn release(&self, index: u32) {
        self.0[index as usize].store(false, Ordering::Relaxed);
    }
    pub fn contains(&self, index: u32) -> bool {
        self.0
            .get(index as usize)
            .is_some_and(|v| v.load(Ordering::Relaxed))
    }
}

/// Keep the v2 swarm identity and expected peer ID with the endpoint.
#[derive(Default)]
struct DialQueue {
    pace: DialPace,
    report: DialReport,
    contacts: Vec<(PeerEndpoint, Option<[u8; 20]>)>,
    names: VecDeque<NamedPeer>,
    resolving: Vec<NamedPeer>,
    attempted: HashSet<SocketAddr>,
    redial: HashMap<SocketAddr, DialHistory>,
    named_redial: HashMap<String, DialHistory>,
}

impl DialQueue {
    /// SOCKS CONNECT resolves names remotely. The proxy address does not
    /// identify these peers or participate in IP-based scheduling.
    fn referred(&mut self, name: NamedPeer) -> bool {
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

    fn reserve_name(&mut self) -> Option<NamedPeer> {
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
    fn resolved(&mut self, name: &NamedPeer) -> Option<NamedPeer> {
        let slot = self
            .resolving
            .iter()
            .position(|peer| peer.same_endpoint(name))?;
        Some(self.resolving.swap_remove(slot))
    }

    fn learn(&mut self, addr: SocketAddr, secondary: Option<[u8; 20]>) -> bool {
        self.remember(addr.into(), secondary)
    }
    fn remember(&mut self, addr: PeerEndpoint, secondary: Option<[u8; 20]>) -> bool {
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
    fn target(&self, addr: SocketAddr) -> PeerEndpoint {
        let target = PeerEndpoint::from(addr);
        self.contacts
            .iter()
            .find(|(peer, _)| peer.as_ref() == target.as_ref())
            .map(|(peer, _)| *peer)
            .unwrap_or(target)
    }
    fn via(&self, addr: SocketAddr) -> Option<[u8; 20]> {
        self.contacts
            .iter()
            .find(|(peer, _)| *peer.as_ref() == addr)
            .and_then(|(_, secondary)| *secondary)
    }
    fn iter(&self) -> impl Iterator<Item = &SocketAddr> {
        self.contacts.iter().map(|(peer, _)| peer.as_ref())
    }
    fn len(&self) -> usize {
        self.contacts.len()
    }
    fn is_empty(&self) -> bool {
        self.contacts.is_empty()
    }

    /// Only scheduled attempts count. Give every eligible contact a turn
    /// before a refused connection can take another slot in the next round.
    fn select(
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
}

pub struct LeechingSwarm {
    pub(super) staged: Staged,
    choking: UploadSlots,
    races: HashSet<(u32, u32, u32)>,
    pub verified: VerifiedPieces,
    pub(super) demand: tokio::sync::watch::Sender<HashMap<i64, Bitfield>>,
    pub(super) peer_count: Arc<std::sync::atomic::AtomicUsize>,
    published_peers: PublishedPeers,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    trackers: TrackerSession,
    db: OwnDb,
    listen_port: Option<std::num::NonZeroU16>,
    cancel: CancellationToken,
    incoming_rx: mpsc::Receiver<IncomingPeer>,
    peers: HashMap<[u8; 20], LeechingPeerHandle>,
    event_tx: mpsc::Sender<PeerEvent>,
    event_rx: mpsc::Receiver<PeerEvent>,
    piece_count: u32,
    peer_bitfields: HashMap<[u8; 20], Bitfield>,
    swarm_event_tx: mpsc::Sender<SwarmEvent>,
    swarm_command_rx: mpsc::Receiver<SwarmCommand>,
    known_peers: DialQueue,
    /// Literal endpoints whose ordinary or holepunch dial has not finished.
    pending_addrs: HashSet<SocketAddr>,
    uploaded: u64,
    pub(super) account: super::accounting::Account,
    connections: tokio::task::JoinSet<(PeerTarget, anyhow::Result<IncomingPeer>)>,
    network: SwarmNetwork,
    /// Block requests that couldn't be dispatched (no eligible peer yet).
    pending_requests: VecDeque<(u32, u32, u32)>,
    /// BEP 11: PEX state machine for generating peer exchange messages.
    rendezvous: super::rendezvous::Rendezvous,
    pex_state: PexState,
}

impl LeechingSwarm {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        tracker_client: Arc<TrackerClient>,
        announce_list: AnnounceList,
        db: OwnDb,
        listen_port: Option<std::num::NonZeroU16>,
        cancel: CancellationToken,
        incoming_rx: mpsc::Receiver<IncomingPeer>,
        piece_count: u32,
        left: u64,
        swarm_event_tx: mpsc::Sender<SwarmEvent>,
        swarm_command_rx: mpsc::Receiver<SwarmCommand>,
        network: SwarmNetwork,
    ) -> Self {
        let (event_tx, event_rx) = mpsc::channel(256);
        Self {
            info_hash,
            peer_id,
            rendezvous: super::rendezvous::Rendezvous::new(
                peer_id,
                &network,
                tracker_client.observations(),
            ),
            trackers: TrackerSession::new(
                tracker_client,
                announce_list,
                network.join_trackers(),
                network.tracker_topic(),
                peer_id,
                listen_port,
                left,
            ),
            db,
            listen_port,
            cancel,
            incoming_rx,
            peers: HashMap::new(),
            event_tx,
            event_rx,
            piece_count,
            staged: Staged::new(piece_count),
            choking: UploadSlots::new(4),
            races: HashSet::new(),
            verified: VerifiedPieces::new(piece_count),
            demand: tokio::sync::watch::channel(HashMap::new()).0,
            peer_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            published_peers: PublishedPeers::default(),
            peer_bitfields: HashMap::new(),
            swarm_event_tx,
            swarm_command_rx,
            known_peers: DialQueue::default(),
            pending_addrs: HashSet::new(),
            uploaded: 0,
            account: super::accounting::Account::new(left),
            connections: tokio::task::JoinSet::new(),
            network,
            pending_requests: VecDeque::new(),
            pex_state: PexState::default(),
        }
    }

    // A full queue is temporary. A zero limit or CHOKE without a FAST
    // grant forbids new work. Keep replies already owed until resolved.
    async fn publish_offers(&self) {
        let mut union = vec![0; self.piece_count.div_ceil(8) as usize];
        for (id, peer) in &self.peers {
            let Some(bits) = self.peer_bitfields.get(id) else {
                continue;
            };
            if peer.request_window == 0 {
                continue;
            }
            if peer.choking_us {
                if let Some(grants) = &peer.allowed_fast {
                    for ((byte, held), allowed) in
                        union.iter_mut().zip(bits.as_bytes()).zip(grants.as_bytes())
                    {
                        *byte |= held & allowed;
                    }
                }
            } else {
                for (byte, held) in union.iter_mut().zip(bits.as_bytes()) {
                    *byte |= held;
                }
            }
        }
        let mut offers = Bitfield::from_wire(self.piece_count, union);
        for request in self.peers.values().flat_map(|p| &p.inflight) {
            offers.mark(request.block.0);
        }
        let _ = self.swarm_event_tx.send(SwarmEvent::Offers(offers)).await;
    }

    fn actionable(&self, index: u32) -> bool {
        self.peers.iter().any(|(id, peer)| {
            (peer.request_window > 0 && peer.permits(index) && self.peer_has_piece(id, index))
                || peer.inflight.iter().any(|r| r.block.0 == index)
        })
    }

    async fn publish_piece(&self, piece_index: u32) {
        let _ = self
            .swarm_event_tx
            .send(SwarmEvent::PieceAvailabilityChanged {
                info_hash: self.info_hash,
                piece_index,
                available: self.actionable(piece_index),
            })
            .await;
    }

    #[cfg(test)]
    fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Each peer contributes at most once, from its latest report.
    #[cfg(test)]
    fn piece_availability(&self, piece_index: u32) -> usize {
        self.peer_bitfields
            .values()
            .filter(|bits| bits.contains(piece_index))
            .count()
    }

    /// Run the leeching swarm loop. Blocks until cancelled or shutdown.
    pub async fn run(mut self) {
        let hash_hex = hex::encode(self.info_hash);
        info!(
            "leeching swarm starting for {} ({} trackers, {} pieces)",
            hash_hex,
            self.trackers.url_count(),
            self.piece_count
        );

        let mut discovered = self.network.discover(self.listen_port, self.cancel.clone());
        let mut schedule = TrackerSchedule::default();
        let Some(restored) = self
            .cancel
            .run_until_cancelled(self.db.verified_outputs(&self.info_hash))
            .await
        else {
            return;
        };
        match restored {
            Ok(files) => {
                for (offset, count) in files {
                    self.account.restored(offset, count);
                }
            }
            Err(error) => warn!("failed to restore published byte counts: {error}"),
        }
        let mut progress = self.account.progress();
        let mut demand = self.demand.subscribe();

        // Direct peers can be reached while the tracker is still pending.
        self.connect_to_new_peers().await;

        let mut choke_timer = interval(Duration::from_secs(10));
        choke_timer.tick().await;
        let mut maintenance = interval(Duration::from_secs(1));
        maintenance.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        maintenance.tick().await;
        let mut recorded = 0;
        let mut connect_timer = interval(CONNECT_INTERVAL);
        connect_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        connect_timer.tick().await;

        let mut pex_timer = interval(Duration::from_secs(60));
        pex_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        pex_timer.tick().await;

        loop {
            let state = progress.observe();
            if state.completed {
                schedule
                    .complete(&mut self.trackers, self.uploaded, state.downloaded)
                    .await;
            }
            let event = self.trackers.event();
            tokio::select! {
                Ok(()) = progress.changed() => {},
                _ = self.cancel.cancelled() => {
                    info!("leeching swarm shutting down for {}", hash_hex);
                    break;
                }
                Some(result) = self.connections.join_next(), if !self.connections.is_empty() => {
                    if let Ok((target, result)) = result {
                        self.finish_dial(target,result).await;
                    }
                }
                Some((addr,hash)) = discovered.recv(), if self.network.allows_exchange() => {
                    if self.discovered(addr,hash) {
                        self.connect_to_new_peers().await;
                    }
                }
                _ = demand.changed() => {
                    self.refresh_interest();
                    self.retry_pending_requests().await;
                }
                Some(event) = self.event_rx.recv() => {
                    self.handle_peer_event(event).await;
                }
                Some(cmd) = self.swarm_command_rx.recv() => {
                    match cmd {
                        SwarmCommand::Contacts(peers, tiers) => {
                            self.trackers.additional_trackers(tiers);
                            if self.network.allows_exchange() {
                                let mut learned = false;
                                for (addr, hash) in peers {
                                    learned |= self.discovered(addr,hash);
                                }
                                if learned { self.connect_to_new_peers().await; }
                            }
                        }
                        SwarmCommand::RequestBlock { piece_index, offset, length } => {
                            self.dispatch_request(piece_index, offset, length).await;
                        }
                        SwarmCommand::CancelBlock { piece_index, offset, length } => {
                            self.dispatch_cancel(piece_index, offset, length).await;
                        }
                        SwarmCommand::Shutdown => {
                            info!("leeching swarm received shutdown for {}", hash_hex);
                            break;
                        }
                    }
                }
                Some((addr, attempt)) = self.rendezvous.next() => {
                    self.finish_traversal(addr, attempt).await;
                }
                Some(incoming) = self.incoming_rx.recv() => {
                    self.handle_peer(incoming, Direction::Inbound).await;
                }
                _ = choke_timer.tick() => self.choking_round(),
                _ = maintenance.tick() => {
                    self.flush_uploads(&mut recorded).await;
                    let pending = self.pending_requests.len();
                    self.expire_requests();
                    self.maintain_flow();
                    if self.pending_requests.len() != pending {self.publish_offers().await;}
                    self.retry_pending_requests().await;
                }
                _ = connect_timer.tick() => {
                    self.report_dials();
                    self.rotate_idle();
                    self.connect_to_new_peers().await;
                    self.retry_pending_requests().await;
                }
                notice = schedule.next(&mut self.trackers, event, self.uploaded, state.downloaded, Some(state.left)) => {
                    if let Some(announcement) = notice {
                        self.handle_announcement(announcement).await;
                        self.connect_to_new_peers().await;
                    }
                }
                _ = pex_timer.tick(), if self.network.allows_exchange() => {
                    self.pex_state.broadcast(|id, contacts| {
                        if let Some(peer) = self.peers.get(&id) {
                            // A busy writer retains its last sent snapshot and retries next tick.
                            let _ = peer.cmd_tx.try_send(PeerCommand::SendPex { contacts });
                        }
                    });
                }
            }
        }

        self.report_dials();
        // Cancellation can win select! with completed uploads still queued.
        self.collect_uploads();
        self.flush_uploads(&mut recorded).await;
        // The last publication and cancellation may wake this actor together.
        schedule.settle(&mut self.trackers).await;
        let state = progress.observe();
        if state.completed {
            schedule
                .complete(&mut self.trackers, self.uploaded, state.downloaded)
                .await;
        }
        drop(schedule);
        self.trackers
            .stop(self.uploaded, state.downloaded, Some(state.left))
            .await;

        // Shut down all peers
        for (_pid, handle) in self.peers.drain() {
            let _ = handle.cmd_tx.send(PeerCommand::Shutdown).await;
        }
        self.peer_count
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    // On shutdown or private tracker replacement, discard stale peer
    // messages but retain accounting for bytes already sent on the wire.
    fn collect_uploads(&mut self) {
        for _ in 0..self.event_rx.len() {
            if let Ok(PeerEvent::BlockUploaded { bytes, .. }) = self.event_rx.try_recv() {
                self.uploaded += u64::from(bytes);
            }
        }
    }

    // Tracker counters stay immediate. Coalesce SQLite writes outside the
    // per-block path and retain the unrecorded delta on failure.
    async fn flush_uploads(&self, recorded: &mut u64) {
        while *recorded < self.uploaded {
            let delta = (self.uploaded - *recorded).min(u64::from(u32::MAX)) as u32;
            if let Err(e) = self.db.add_torrent_uploaded(&self.info_hash, delta).await {
                log::warn!("record upload: {e:#}");
                break;
            }
            *recorded += u64::from(delta);
        }
    }

    fn priority(&self) -> PeerPriority {
        self.trackers.observations().confirmed().fold(
            PeerPriority::new(self.listen_port.map_or(0, |port| port.get())),
            PeerPriority::observed,
        )
    }

    fn make_room(&self, reachability: Reachability, addr: SocketAddr) -> bool {
        // Keep the outgoing peer registered through its terminal event. This
        // bounds concurrent replacements at one and lets the normal disconnect
        // path reclaim its requests, bitfield, PEX entry and private scope.
        if self.peers.len() != MAX_PEERS {
            return self.peers.len() < MAX_PEERS;
        }
        let priority = self.priority();
        let Some(challenger) = reachability.rank(&priority, addr) else {
            return false;
        };
        self.peers
            .values()
            .filter_map(|peer| Some((peer.reachability.rank(&priority, peer.addr)?, peer)))
            .min_by_key(|(rank, _)| *rank)
            .is_some_and(|(rank, peer)| {
                challenger > rank && peer.cmd_tx.try_send(PeerCommand::Shutdown).is_ok()
            })
    }

    async fn finish_traversal(&mut self, addr: SocketAddr, attempt: Option<IncomingPeer>) {
        self.pending_addrs.remove(&addr);
        self.known_peers
            .redial
            .entry(addr)
            .or_default()
            .finish(attempt.is_none());
        if let Some(peer) = attempt {
            self.handle_peer(peer, Direction::Outbound).await;
        }
    }

    async fn finish_dial(&mut self, target: PeerTarget, result: anyhow::Result<IncomingPeer>) {
        self.known_peers.report.record(&result);
        match target {
            PeerTarget::Socket(peer) => {
                let addr = *peer.as_ref();
                self.pending_addrs.remove(&addr);
                self.known_peers
                    .redial
                    .entry(addr)
                    .or_default()
                    .finish(result.is_err());
                match result {
                    Ok(incoming) => self.handle_peer(incoming, Direction::Outbound).await,
                    Err(e) => {
                        trace!("outbound connection to {addr} failed: {e:#}");
                        self.rendezvous.failed(&self.pex_state, addr, |id| {
                            self.peers.get(&id).map(|p| &p.cmd_tx)
                        });
                    }
                }
            }
            PeerTarget::Named(name) => {
                self.known_peers
                    .named_redial
                    .entry(name.endpoint_key())
                    .or_default()
                    .finish(result.is_err());
                if let (Some(current), Ok(incoming)) = (self.known_peers.resolved(&name), result) {
                    self.admit_peer(incoming, Direction::Outbound, Some(current))
                        .await;
                }
            }
        }
        if self.connections.is_empty() {
            self.report_dials();
        }
    }

    fn report_dials(&mut self) {
        if let Some(report) = self.known_peers.report.take() {
            debug!(
                "outbound {}: {report}, {} live peers, {} pending",
                hex::encode(&self.info_hash[..6]),
                self.peers.len(),
                self.connections.len()
            );
        }
    }

    async fn handle_peer(&mut self, incoming: IncomingPeer, direction: Direction) {
        self.admit_peer(incoming, direction, None).await;
    }

    async fn admit_peer(
        &mut self,
        incoming: IncomingPeer,
        direction: Direction,
        named: Option<NamedPeer>,
    ) {
        // Refreshes can identify a compact referral during the dial or while
        // a crossed uTP replacement waits for its incumbent to disconnect.
        // Check before either admission can retire a live connection.
        if direction == Direction::Outbound
            && !incoming.matches_referral(named.as_ref(), |addr| self.known_peers.target(addr))
        {
            return;
        }
        let Some(incoming) =
            self.rendezvous
                .candidate(incoming, direction, &self.pex_state, |id| {
                    self.peers.get(&id).map(|p| &p.cmd_tx)
                })
        else {
            return;
        };
        let utp = incoming.is_utp();
        let Some((stream, addr, remote_peer_id, negotiated)) = incoming.admit(&self.peers) else {
            return;
        };

        let reachability = Reachability::from(direction);
        if !self.make_room(reachability, addr) {
            return;
        }
        let (cmd_tx, cmd_rx) = mpsc::channel(PEER_CHANNEL_SIZE);
        let peer_conn = NegotiatedPeer::new(stream, addr, remote_peer_id, negotiated)
            .on(
                &self.network,
                self.listen_port.map(std::num::NonZeroU16::get),
            )
            .leeching(self.piece_count, self.event_tx.clone(), cmd_rx)
            .sharing(self.staged.subscribe(negotiated.uses_v2()));

        self.peers.insert(
            remote_peer_id,
            LeechingPeerHandle {
                stats: PeerStats::connected(remote_peer_id, Instant::now().into_std()),
                serving: false,
                named,
                cmd_tx,
                reachability,
                addr,
                choking_us: true,
                allowed_fast: negotiated
                    .tracks_replies()
                    .then(|| Bitfield::empty(self.piece_count)),
                suggested: None,
                request_window: self.network.request_window(None, MAX_INFLIGHT_PER_PEER),
                flow: Flow::new(true),
                inflight: Vec::new(),
            },
        );

        if self.network.allows_exchange() {
            self.pex_state.connected_via(
                remote_peer_id,
                addr,
                direction,
                self.network.referral_topic(negotiated),
            );
            if utp {
                self.pex_state.observed_utp(remote_peer_id);
            }
        }

        info!(
            "peer {} connected (peer_id={}), {} peers total",
            addr,
            hex::encode(remote_peer_id),
            self.peers.len()
        );

        self.update_peer_count_in_db();

        tokio::spawn(self.trackers.peer_task(async move {
            if let Err(e) = peer_conn.run().await {
                debug!("leeching peer error for {addr}: {e}");
            }
        }));

        let _ = self
            .swarm_event_tx
            .send(SwarmEvent::PeerConnected {
                info_hash: self.info_hash,
            })
            .await;
    }

    fn choking_round(&mut self) {
        self.choking = self.choking.next_round(
            self.peers.values().map(|p| p.stats),
            Instant::now().into_std(),
            &mut rand::rng(),
        );
        for (id, p) in &mut self.peers {
            p.stats = p.stats.next_round();
            let serve = self.choking.serves(id);
            if serve != p.serving
                && p.cmd_tx
                    .try_send(if serve {
                        PeerCommand::Unchoke
                    } else {
                        PeerCommand::Choke
                    })
                    .is_ok()
            {
                p.serving = serve;
            }
        }
    }

    async fn handle_peer_event(&mut self, event: PeerEvent) {
        match event {
            PeerEvent::Connected { .. } => {}
            PeerEvent::Interested { peer_id } => {
                if let Some(peer) = self.peers.get_mut(&peer_id) {
                    peer.stats = peer.stats.became_interested();
                }
            }
            PeerEvent::NotInterested { peer_id } => {
                if let Some(peer) = self.peers.get_mut(&peer_id) {
                    peer.stats = peer.stats.lost_interest();
                }
            }
            PeerEvent::Disconnected { peer_id } => {
                if let Some(handle) = self.peers.remove(&peer_id) {
                    if let Some(name) = &handle.named {
                        self.known_peers
                            .named_redial
                            .entry(name.endpoint_key())
                            .or_default()
                            .disconnected();
                    } else {
                        let addr = match handle.reachability {
                            Reachability::Accepted(Some(port)) => {
                                SocketAddr::new(handle.addr.ip(), port.get())
                            }
                            _ => handle.addr,
                        };
                        self.known_peers
                            .redial
                            .entry(addr)
                            .or_default()
                            .disconnected();
                    }
                    info!(
                        "peer {} disconnected, {} peers remain",
                        handle.addr,
                        self.peers.len()
                    );
                    self.pending_requests
                        .extend(handle.inflight.into_iter().map(|r| r.block));
                    self.retry_pending_requests().await;
                    self.pex_state.disconnected(peer_id);
                    self.update_peer_count_in_db();
                    self.peer_bitfields.remove(&peer_id);
                    self.publish_offers().await;
                    let _ = self
                        .swarm_event_tx
                        .send(SwarmEvent::PeerDisconnected {
                            info_hash: self.info_hash,
                        })
                        .await;
                }
                if let Some((replacement, direction)) = self.rendezvous.released(peer_id) {
                    self.handle_peer(replacement, direction).await;
                }
            }
            PeerEvent::BlockUploaded { bytes, .. } => {
                self.uploaded += u64::from(bytes);
            }
            PeerEvent::BlockDownloaded {
                peer_id,
                piece_index,
                offset,
                data,
            } => {
                let Some(handle) = self.peers.get_mut(&peer_id) else {
                    return;
                };
                let Some(pos) = handle
                    .inflight
                    .iter()
                    .position(|r| r.block.0 == piece_index && r.block.1 == offset)
                else {
                    return;
                };
                let received = handle.inflight.swap_remove(pos);
                let request = received.block;
                if data.len() != request.2 as usize {
                    handle.flow.penalize(false);
                    self.pending_requests.push_back(request);
                    self.publish_piece(piece_index).await;
                    return;
                }
                // Rank reciprocal peers by their contribution to our download.
                handle.flow.delivered(received.sent, request.2);
                handle.stats = handle.stats.contributed(request.2);
                self.account.received(data.len() as u64);
                if received.raced {
                    self.cancel_copies(request).await;
                }
                let _ = self
                    .swarm_event_tx
                    .send(SwarmEvent::BlockReceived {
                        info_hash: self.info_hash,
                        piece_index,
                        offset,
                        data,
                    })
                    .await;
                // Block delivery and withdrawal must use the same ordered channel.
                if !self.actionable(piece_index) {
                    self.publish_piece(piece_index).await;
                }
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerBitfield { peer_id, bitfield } => {
                let bitfield = Bitfield::from_wire(self.piece_count, bitfield);
                let have_count = bitfield.count_ones();
                self.pex_state
                    .availability(peer_id, have_count == self.piece_count);
                if let Some(handle) = self.peers.get(&peer_id) {
                    info!(
                        "peer {} sent bitfield: has {}/{} pieces",
                        handle.addr, have_count, self.piece_count
                    );
                }
                self.peer_bitfields.insert(peer_id, bitfield);
                self.refresh_peer(peer_id);
                self.publish_offers().await;
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerHave {
                peer_id,
                piece_index,
            } => {
                if piece_index >= self.piece_count {
                    return;
                }
                let bits = self
                    .peer_bitfields
                    .entry(peer_id)
                    .or_insert_with(|| Bitfield::empty(self.piece_count));
                if !bits.mark(piece_index) {
                    return;
                }
                self.refresh_peer(peer_id);
                self.publish_piece(piece_index).await;
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerDontHave {
                peer_id,
                withdrawal,
            } => {
                let Some(handle) = self.peers.get_mut(&peer_id) else {
                    return;
                };
                if !self
                    .peer_bitfields
                    .get_mut(&peer_id)
                    .is_some_and(|bits| withdrawal.withdraw(bits))
                {
                    return;
                }
                self.pex_state.availability(peer_id, false);
                let fast = handle.allowed_fast.is_some();
                handle.inflight.retain(|request| {
                    if withdrawal.silently_cancels(request.block.0, fast) {
                        self.pending_requests.push_back(request.block);
                        return false;
                    }
                    true
                });
                self.refresh_peer(peer_id);
                self.publish_piece(withdrawal.into()).await;
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerChoked { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id)
                    && !handle.choking_us
                {
                    info!("peer {} choked us", handle.addr);
                    handle.choke(&mut self.pending_requests);
                    self.publish_offers().await;
                    self.retry_pending_requests().await;
                }
            }
            PeerEvent::PeerUnchoked { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id)
                    && handle.choking_us
                {
                    info!("peer {} unchoked us", handle.addr);
                    handle.choking_us = false;
                    handle.flow.choked = None;
                    self.publish_offers().await;
                }
                self.retry_pending_requests().await;
            }
            PeerEvent::Holepunch { peer_id, message } => {
                let space = self.peers.len() + self.connections.len() + self.rendezvous.pending()
                    < MAX_PEERS;
                if let Some(addr) = self.rendezvous.receive(
                    &self.pex_state,
                    peer_id,
                    message,
                    |id| self.peers.get(&id).map(|p| &p.cmd_tx),
                    |addr| {
                        (space && !self.pending_addrs.contains(&addr))
                            .then(|| self.known_peers.target(addr))
                    },
                ) {
                    self.pending_addrs.insert(addr);
                }
            }
            PeerEvent::ExtensionHandshake {
                peer_id,
                negotiated,
            } => {
                if let Some(peer) = self.peers.get(&peer_id) {
                    negotiated.observe_address(peer.addr.ip(), &self.trackers.observations());
                }
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    handle.reachability = handle.reachability.negotiated(handle.addr, &negotiated);
                    let previous = handle.request_window;
                    handle.request_window = self
                        .network
                        .request_window(Some(&negotiated), MAX_INFLIGHT_PER_PEER);
                    if self.network.allows_exchange() {
                        self.pex_state.negotiated(peer_id, &negotiated);
                    }
                    let current = handle.request_window;
                    if (previous == 0) != (current == 0) {
                        self.refresh_peer(peer_id);
                        self.publish_offers().await;
                    }
                    if previous < current {
                        self.retry_pending_requests().await;
                    }
                }
            }
            // BEP 6 Fast Extension events
            PeerEvent::PeerHaveAll { peer_id } => {
                self.pex_state.availability(peer_id, true);
                let bf = Bitfield::complete(self.piece_count);
                self.peer_bitfields.insert(peer_id, bf);
                self.refresh_peer(peer_id);
                self.publish_offers().await;
                if let Some(handle) = self.peers.get(&peer_id) {
                    debug!(
                        "peer {} sent HaveAll ({} pieces)",
                        handle.addr, self.piece_count
                    );
                }
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerHaveNone { peer_id } => {
                self.pex_state.availability(peer_id, false);
                self.peer_bitfields.remove(&peer_id);
                self.refresh_peer(peer_id);
                self.publish_offers().await;
                if let Some(handle) = self.peers.get(&peer_id) {
                    debug!("peer {} sent HaveNone", handle.addr);
                }
            }
            PeerEvent::SuggestPiece {
                peer_id,
                piece_index,
            } => {
                if piece_index < self.piece_count
                    && let Some(handle) = self.peers.get_mut(&peer_id)
                {
                    handle.suggested = Some(piece_index);
                }
            }
            PeerEvent::RequestRejected {
                peer_id,
                index,
                begin,
                length,
            } => {
                let withdrawn = !self.peer_has_piece(&peer_id, index);
                if let Some(handle) = self.peers.get_mut(&peer_id)
                    && let Some(block) = handle.reject((index, begin, length))
                {
                    self.pending_requests.push_back(block);
                    if !handle.choking_us && !withdrawn {
                        handle.flow.penalize(false);
                    }
                    self.publish_piece(index).await;
                    self.retry_pending_requests().await;
                }
            }
            PeerEvent::PeerAllowedFast {
                peer_id,
                piece_index,
            } => {
                if let Some(grants) = self
                    .peers
                    .get_mut(&peer_id)
                    .and_then(|h| h.allowed_fast.as_mut())
                    && grants.mark(piece_index)
                    && self.peer_has_piece(&peer_id, piece_index)
                {
                    self.publish_piece(piece_index).await;
                    self.retry_pending_requests().await;
                }
            }
            PeerEvent::PexReceived { peer_id, message } => {
                if self.network.allows_exchange() {
                    self.pex_state.received(peer_id, message, Instant::now());
                }
            }
            PeerEvent::DhtPort { peer_id, port } => {
                if let Some(peer) = self.peers.get(&peer_id) {
                    self.network.contact(peer.addr, port).await;
                }
            }
            // BEP 9 ut_metadata events — logged and ignored for leeching swarm
            // (metadata download state machine would be wired here in the future)
            PeerEvent::MetadataRequest { peer_id, piece } => {
                debug!(
                    "peer {} requested metadata piece {} (handled by peer connection)",
                    hex::encode(peer_id),
                    piece
                );
            }
            PeerEvent::MetadataData { peer_id, piece, .. } => {
                debug!(
                    "peer {} sent metadata piece {} (logged for future metadata download)",
                    hex::encode(peer_id),
                    piece
                );
            }
            PeerEvent::MetadataRejected { peer_id, piece } => {
                debug!(
                    "peer {} rejected metadata piece {} (logged for future metadata download)",
                    hex::encode(peer_id),
                    piece
                );
            }
            PeerEvent::HashRequestReceived { peer_id, request } => {
                if let Some(peer) = self.peers.get(&peer_id) {
                    let _ = peer
                        .cmd_tx
                        .send(PeerCommand::SendHashResponse(
                            crate::bep::bep_0052::hashes::HashResponse::Reject(request),
                        ))
                        .await;
                }
            }
            PeerEvent::HashesReceived { peer_id, .. } => {
                debug!(
                    "peer {} sent hashes (logged for future v2 download)",
                    hex::encode(peer_id)
                );
            }
            PeerEvent::HashRejectReceived { peer_id, .. } => {
                debug!(
                    "peer {} sent hash reject (logged for future v2 download)",
                    hex::encode(peer_id)
                );
            }
        }
    }

    /// Recover requests even when a connected peer silently stops replying.
    fn expire_requests(&mut self) {
        for peer in self.peers.values_mut() {
            peer.inflight.retain(|request| {
                if request.sent.elapsed() < REQUEST_TIMEOUT {
                    return true;
                }
                let (index, begin, length) = request.block;
                // Preserve wire order if the retry goes to this peer again.
                // A full channel retains the request until the next tick.
                if matches!(
                    peer.cmd_tx.try_send(PeerCommand::CancelBlock {
                        index,
                        begin,
                        length
                    }),
                    Err(mpsc::error::TrySendError::Full(_))
                ) {
                    return true;
                }
                peer.flow.penalize(true);
                self.pending_requests.push_back(request.block);
                false
            });
        }
    }

    /// Retry buffered requests that couldn't be dispatched earlier.
    ///
    /// Capacity-aware: computes available slots across eligible peers and
    /// only retries that many requests. The rest stay buffered, avoiding O(n)
    /// iteration over potentially hundreds of thousands of pending requests.
    async fn retry_pending_requests(&mut self) {
        if self.pending_requests.is_empty() {
            return;
        }

        // Choked FAST peers can serve only the pieces they explicitly grant.
        let available_capacity: usize = self
            .peers
            .values()
            .filter(|h| !h.choking_us || h.allowed_fast.is_some())
            .map(LeechingPeerHandle::capacity)
            .sum();

        if available_capacity == 0 {
            return;
        }

        // Skip stale requests without consuming a peer slot. Bound attempts
        // to the original queue length because dispatch can requeue a block.
        let mut attempts = 0;
        for _ in 0..self.pending_requests.len() {
            let Some((piece_index, offset, length)) = self.pending_requests.pop_front() else {
                break;
            };
            if self.verified.contains(piece_index) {
                continue;
            }
            self.dispatch_request(piece_index, offset, length).await;
            attempts += 1;
            if attempts == available_capacity {
                break;
            }
        }
    }

    /// A grant or suggestion is distinct from an availability report.
    async fn dispatch_request(&mut self, piece_index: u32, offset: u32, length: u32) {
        if self.verified.contains(piece_index) {
            return;
        }
        let block = (piece_index, offset, length);
        if self.races.contains(&block) {
            if self
                .peers
                .values()
                .any(|p| p.inflight.iter().any(|r| r.block == block))
            {
                return;
            }
            self.races.remove(&block);
            self.pending_requests.retain(|r| *r != block);
        }
        if let Some(id) = self.best_peer(piece_index, None)
            && self.peers.get_mut(&id).unwrap().request(block, false)
        {
            return;
        }
        self.pending_requests
            .push_back((piece_index, offset, length));
    }

    async fn dispatch_cancel(&mut self, piece_index: u32, offset: u32, length: u32) {
        let request = (piece_index, offset, length);
        if self.cancel_copies(request).await && !self.actionable(piece_index) {
            self.publish_piece(piece_index).await;
        }
    }

    async fn cancel_copies(&mut self, request: (u32, u32, u32)) -> bool {
        let (piece_index, offset, length) = request;
        self.races.remove(&request);
        self.pending_requests.retain(|r| *r != request);
        let mut removed = false;
        for handle in self.peers.values_mut() {
            let Some(i) = handle.inflight.iter().position(|r| r.block == request) else {
                continue;
            };
            handle.inflight.swap_remove(i);
            removed = true;
            let _ = handle
                .cmd_tx
                .send(PeerCommand::CancelBlock {
                    index: piece_index,
                    begin: offset,
                    length,
                })
                .await;
        }
        removed
    }

    fn peer_has_piece(&self, peer_id: &[u8; 20], piece_index: u32) -> bool {
        self.peer_bitfields
            .get(peer_id)
            .is_some_and(|bf| bf.contains(piece_index))
    }

    fn discovered(&mut self, addr: SocketAddr, hash: [u8; 20]) -> bool {
        self.known_peers
            .learn(addr, (hash != self.info_hash).then_some(hash))
    }

    // BEP 55 allows inbound and outbound opens to cross. A live stream and
    // an in-flight dial own independent claims on the same endpoint. Derive
    // the live claims from current handles so either can disappear first.
    fn busy_endpoints(&self) -> HashSet<SocketAddr> {
        let mut busy = self.pending_addrs.clone();
        busy.extend(
            self.known_peers
                .redial
                .iter()
                .filter_map(|(addr, history)| (!history.ready()).then_some(*addr)),
        );
        for peer in self.peers.values().filter(|peer| peer.named.is_none()) {
            busy.insert(peer.addr);
            if let Reachability::Accepted(Some(port)) = peer.reachability {
                busy.insert(SocketAddr::new(peer.addr.ip(), port.get()));
            }
        }
        busy
    }

    fn dial_batch(&mut self) -> Vec<(SocketAddr, OutboundHandshake)> {
        let occupied = self.peers.len() + self.connections.len() + self.rendezvous.pending();
        if occupied >= MAX_PEERS {
            return Vec::new();
        }
        let free = MAX_PEERS - occupied;
        let busy = self.busy_endpoints();
        let extra = if self.network.allows_exchange() {
            // Reserve the existing PEX share and keep its per-source rotation.
            let direct = self
                .known_peers
                .iter()
                .filter(|addr| !busy.contains(addr))
                .take(free)
                .count();
            let budget = (free - direct).max(free / 3);
            self.pex_state
                .candidates(self.known_peers.iter().chain(&busy), budget)
        } else {
            Vec::new()
        };
        let priority = self.priority();
        let direct = self
            .known_peers
            .select(&priority, &busy, free - extra.len());
        let count = direct.len() + extra.len();
        if count != 0 {
            info!(
                "connecting to {} new peers ({} known, {} connected)",
                count,
                self.known_peers.len(),
                self.peers.len()
            );
        }
        direct
            .into_iter()
            .map(|addr| (addr, self.known_peers.via(addr)))
            .chain(extra)
            .map(|(addr, secondary)| {
                let network = self.network.clone().via(secondary);
                (
                    addr,
                    OutboundHandshake::new(self.peer_id, network).for_tracker(&self.trackers),
                )
            })
            .collect()
    }

    async fn connect_to_new_peers(&mut self) {
        // A named referral gets one attempt per announce. DNS stays inside
        // CONNECT. Reserve room for literal addresses in a mixed response.
        if self.network.anonymous_mode() {
            let free = MAX_PEERS.saturating_sub(self.peers.len() + self.connections.len());
            let budget = if self.known_peers.is_empty() {
                free
            } else {
                free.div_ceil(2)
            };
            for _ in 0..budget {
                let Some(name) = self.known_peers.reserve_name() else {
                    break;
                };
                let network = self.network.clone().via(self.network.secondary_tracker());
                self.dial(
                    OutboundHandshake::new(self.peer_id, network).for_tracker(&self.trackers),
                    PeerTarget::Named(name),
                );
            }
        }
        for (addr, connector) in self.dial_batch() {
            let target = self.known_peers.target(addr);
            self.pending_addrs.insert(addr);
            if let Some(history) = self.known_peers.redial.get(&addr) {
                trace!("redial {addr}: {history:?}");
            }
            self.dial(connector, PeerTarget::Socket(target));
        }
    }

    fn dial(&mut self, connector: OutboundHandshake, target: PeerTarget) {
        let pending = target.clone();
        let start = self.known_peers.pace.reserve(&mut rand::rng());
        // Reserve capacity now, but let revocation interrupt the wait and
        // give the eventual connect and handshake their entire shared budget.
        let dial = self.trackers.peer_task(async move {
            tokio::time::sleep_until(start).await;
            connector.dial(pending, Duration::from_secs(10)).await
        });
        self.connections.spawn(async move {
            (
                target,
                dial.await
                    .unwrap_or_else(|| anyhow::bail!("private tracker changed")),
            )
        });
    }

    fn update_peer_count_in_db(&self) {
        let count = self.peers.len();
        self.peer_count
            .store(count, std::sync::atomic::Ordering::Relaxed);
        if let Some(write) = self
            .published_peers
            .sample(&self.db, self.info_hash, count as i32)
        {
            tokio::spawn(write);
        }
    }

    fn log_swarm_summary(&self) {
        let total = self.peers.len();
        let unchoked = self.peers.values().filter(|h| !h.choking_us).count();
        let with_pieces = self.peer_bitfields.len();
        info!(
            "swarm status: {} peers ({} unchoked, {} with bitfields), {} known addrs",
            total,
            unchoked,
            with_pieces,
            self.known_peers.len()
        );
    }

    async fn handle_announcement(&mut self, announcement: Announcement) {
        let Announcement::Response {
            tier,
            response: resp,
        } = announcement
        else {
            // The private scope has already closed every peer socket.
            // Drop completed handshakes, stale reports and dial targets
            // before the next tracker is allowed to provide peers.
            self.connections.shutdown().await;
            self.known_peers = DialQueue::default();
            self.pending_addrs.clear();
            self.peer_bitfields.clear();
            self.pex_state = PexState::default();
            self.collect_uploads();
            for _ in 0..self.incoming_rx.len() {
                let _ = self.incoming_rx.try_recv();
            }
            for (_, peer) in self.peers.drain() {
                self.pending_requests
                    .extend(peer.inflight.into_iter().map(|r| r.block));
                let _ = self
                    .swarm_event_tx
                    .send(SwarmEvent::PeerDisconnected {
                        info_hash: self.info_hash,
                    })
                    .await;
            }
            self.peer_count
                .store(0, std::sync::atomic::Ordering::Relaxed);
            let _ = self
                .swarm_event_tx
                .send(SwarmEvent::Offers(Bitfield::empty(self.piece_count)))
                .await;
            self.published_peers.clear(&self.db, &self.info_hash).await;
            return;
        };
        let mut names = 0;
        for peer in resp.identities.named() {
            if self
                .peers
                .values()
                .filter_map(|p| p.named.as_ref())
                .all(|active| !active.same_endpoint(&peer))
                && self.known_peers.referred(peer)
            {
                names += 1;
            }
        }
        let new_peers = resp
            .peers
            .iter()
            .filter(|addr| {
                self.known_peers.remember(
                    resp.identities.endpoint(**addr),
                    self.network.secondary_tracker(),
                )
            })
            .count();
        let interval = resp
            .interval
            .map_or(crate::tracker::DEFAULT_INTERVAL, std::num::NonZeroU32::get);
        info!(
            "tracker tier {tier} responded: interval={interval}s, {} peers ({} new), {} known total",
            resp.peers.len() + resp.identities.named().count(),
            new_peers + names,
            self.known_peers.len() + self.known_peers.names.len(),
        );
        let _ = self
            .db
            .update_torrent_announce(&self.info_hash, i32::try_from(interval).unwrap_or(i32::MAX))
            .await;
        if self.known_peers.is_empty() && self.known_peers.names.is_empty() {
            warn!("no external peers available — this torrent may have no seeders");
        }
        self.log_swarm_summary();
    }
}

#[cfg(test)]
mod refresh;

#[cfg(test)]
mod proxy;

#[cfg(test)]
mod tests {
    mod crossed;
    mod feedback;
    mod reservations;
    use super::*;
    use crate::bep::bep_0012::AnnounceList;
    use crate::bep::bep_0027::Discovery;

    /// Build a minimal LeechingSwarm for unit testing.
    pub(super) async fn test_swarm() -> (
        LeechingSwarm,
        mpsc::Receiver<SwarmEvent>,
        mpsc::Sender<SwarmCommand>,
    ) {
        let (swarm_event_tx, swarm_event_rx) = mpsc::channel(256);
        let (swarm_command_tx, swarm_command_rx) = mpsc::channel(256);
        let (_incoming_tx, incoming_rx) = mpsc::channel(1);
        let tracker_client = Arc::new(TrackerClient::new());
        let announce_list = AnnounceList::from_tiers_unshuffled(vec![]);
        let db = OwnDb::connect_in_memory().await.unwrap();
        let cancel = CancellationToken::new();

        let swarm = LeechingSwarm::new(
            [0xAA; 20],
            [0xBB; 20],
            tracker_client,
            announce_list,
            db,
            std::num::NonZeroU16::new(6881),
            cancel,
            incoming_rx,
            16, // piece_count
            1_000_000,
            swarm_event_tx,
            swarm_command_rx,
            crate::swarm::network::SwarmIdentity::new([0xAA; 20], Discovery::Public).on(None),
        );

        (swarm, swarm_event_rx, swarm_command_tx)
    }

    fn address_reports(swarm: &LeechingSwarm, witnesses: usize) {
        let votes = swarm.trackers.observations();
        for source in ["8.8.8.1", "1.1.1.1"].into_iter().take(witnesses) {
            votes.record(source.parse().unwrap(), "123.213.32.10".parse().unwrap());
        }
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0040_swarm() {
        use crate::bep::bep_0023::TrackerPeers;
        use serde_json::json;
        let high = "98.76.54.32:51413".parse::<SocketAddr>().unwrap();
        let low = "123.213.32.234:51413".parse().unwrap();
        let records = serde_bencode::from_bytes(
            b"ld2:ip11:98.76.54.327:peer id20:abcdefghijklmnopqrst4:porti51413eee",
        )
        .unwrap();
        let (_, identities) = TrackerPeers::try_from((Some(records), None))
            .unwrap()
            .resolve()
            .await;
        let observe = |swarm: &mut LeechingSwarm| {
            let batch = swarm.dial_batch();
            assert!(batch.len() <= 1);
            let chosen = batch.first().map(|(addr, _)| *addr);
            let target = chosen.map(|addr| swarm.known_peers.target(addr));
            if let Some(endpoint) = target {
                endpoint.verify(*b"abcdefghijklmnopqrst").unwrap();
            }
            json!({
                "picked": chosen.map_or(-1, |addr| i32::from(addr == low)),
                "secondary": chosen.and_then(|addr| swarm.known_peers.via(addr)) == Some([4; 20]),
                "identified": target.is_some_and(|endpoint| endpoint.verify([0; 20]).is_err())
            })
        };
        let mut run = Vec::new();
        for witnesses in 0..=2 {
            for high_first in [false, true] {
                let (mut swarm, _events, _commands) = test_swarm().await;
                if run.is_empty() {
                    run.push(json!({"state":observe(&mut swarm)}));
                }
                address_reports(&swarm, witnesses);
                if !high_first {
                    swarm.discovered(low, swarm.info_hash);
                }
                swarm
                    .known_peers
                    .remember(identities.endpoint(high), Some([4; 20]));
                swarm.discovered(high, swarm.info_hash);
                swarm.discovered(low, swarm.info_hash);
                for _ in 1..MAX_PEERS {
                    swarm.connections.spawn(std::future::pending());
                }
                for step in 0..3 {
                    let state = observe(&mut swarm);
                    run.push(if step == 0 {
                        json!({"action":"start","args":[witnesses,high_first],"state":state})
                    } else {
                        json!({"action":"refused","args":[],"state":state})
                    });
                }
            }
        }
        crate::bep::conformance::trace_model("bep_0040_swarm", 40, run);
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0040_admit() {
        use crate::bep::bep_0003::handshake::Handshake;
        use crate::bep::bep_0004::{Capabilities, PeerProtocol};
        use crate::bep::bep_0010::PeerExtensionMap;
        use serde_json::json;
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut run = Vec::new();
        let observe = |swarm: &LeechingSwarm, incumbent: &mut mpsc::Receiver<PeerCommand>| {
            json!({
                "accepted": swarm.peers.contains_key(&[99; 20]),
                "retired": matches!(incumbent.try_recv(), Ok(PeerCommand::Shutdown))
            })
        };
        for confirmed in [false, true] {
            for (hint, port) in [0, 6882, 51413].into_iter().enumerate() {
                for same_ip in [false, true] {
                    let (mut swarm, _events, _commands) = test_swarm().await;
                    address_reports(&swarm, if confirmed { 2 } else { 1 });
                    for index in 1..MAX_PEERS {
                        let id = [index as u8; 20];
                        drop(add_unchoked_peer(&mut swarm, id));
                        swarm.peers.get_mut(&id).unwrap().addr =
                            "98.76.54.32:51413".parse().unwrap();
                    }
                    let mut incumbent = add_unchoked_peer(&mut swarm, [0; 20]);
                    swarm.peers.get_mut(&[0; 20]).unwrap().addr =
                        "123.213.32.10:12345".parse().unwrap();
                    if port != 0 {
                        let extensions = PeerExtensionMap::default()
                            .negotiated(format!("d1:pi{port}ee").as_bytes())
                            .unwrap();
                        swarm
                            .handle_peer_event(PeerEvent::ExtensionHandshake {
                                peer_id: [0; 20],
                                negotiated: Arc::new(extensions),
                            })
                            .await;
                    }
                    if run.is_empty() {
                        run.push(json!({"state":observe(&swarm,&mut incumbent)}));
                    }
                    let _client = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (stream, _) = listener.accept().await.unwrap();
                    let addr = if same_ip {
                        "123.213.32.10:12346"
                    } else {
                        "123.213.32.234:12346"
                    };
                    let peer = IncomingPeer::new(
                        crate::swarm::transport::PeerStream::Left(stream),
                        addr.parse().unwrap(),
                        [99; 20],
                        PeerProtocol::negotiated(Capabilities::BASE, false),
                        Handshake::new(swarm.info_hash, [99; 20]),
                    );
                    swarm.handle_peer(peer, Direction::Inbound).await;
                    run.push(json!({
                        "action": "offer",
                        "args": [confirmed, hint, same_ip],
                        "state": observe(&swarm, &mut incumbent)
                    }));
                }
            }
        }
        crate::bep::conformance::trace_model("bep_0040_admit", 40, run);
    }

    #[test]
    fn ranked_retry_rounds_cover_each_free_endpoint_before_repeating() {
        let priority = PeerPriority::new(6881).observed("123.213.32.10".parse().unwrap());
        let blocked = "98.76.54.32:51413".parse::<SocketAddr>().unwrap();
        let busy = HashSet::from([blocked]);
        let peers = [
            "123.213.32.234:51413",
            "[2606:4700::1]:80",
            "123.213.32.10:6882",
            "98.76.156.34:6882",
            "98.76.54.32:6881",
            "123.213.32.10:51413",
            "1.1.1.1:80",
        ]
        .map(|address| address.parse().unwrap());
        for slots in 1..=peers.len() {
            let mut queue = DialQueue::default();
            queue.learn(blocked, None);
            for peer in peers {
                queue.learn(peer, None);
            }
            let mut round = HashSet::new();
            for _ in 0..peers.len() {
                let active = queue.select(&priority, &busy, slots);
                assert_eq!(active.len(), slots);
                assert_eq!(active.iter().collect::<HashSet<_>>().len(), slots);
                for peer in active {
                    assert!(peers.contains(&peer) && round.insert(peer));
                    if round.len() == peers.len() {
                        round.clear();
                    }
                }
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0005_cache() {
        use serde_json::json;
        let (mut swarm, _events, _commands) = test_swarm().await;
        let remote = |port| SocketAddr::from(([10, 0, 0, 1], port));
        let observe = |swarm: &LeechingSwarm| {
            json!({
                "extra":swarm.known_peers.len()-4095,
                "referred":swarm.pex_state.candidates(swarm.known_peers.iter(), 1) == [("11.22.0.12:4097".parse::<SocketAddr>().unwrap(), None)],
                "alternate":swarm.known_peers.via(remote(4096)).is_some()
            })
        };
        for port in 1..4096 {
            swarm.discovered(remote(port), swarm.info_hash);
        }
        let mut run = vec![json!({"state":observe(&swarm)})];
        swarm.discovered(remote(4096), [7; 20]);
        run.push(json!({"action":"discover","args":[true],"state":observe(&swarm)}));
        tokio::time::pause();
        let id = [1; 20];
        swarm
            .pex_state
            .connected(id, remote(6000), Direction::Outbound);
        let map = crate::bep::bep_0010::PeerExtensionMap::default()
            .negotiated(b"d1:md6:ut_pexi2eee")
            .unwrap();
        swarm.pex_state.negotiated(id, &map);
        for (action, args, payload) in [
            (
                "advertise",
                json!([]),
                b"d5:added6:\x0b\x16\x00\x0c\x10\x01e".as_slice(),
            ),
            (
                "withdraw",
                json!([false]),
                b"d7:dropped6:\x0a\x00\x00\x01\x10\x00e",
            ),
            (
                "withdraw",
                json!([true]),
                b"d7:dropped6:\x0b\x16\x00\x0c\x10\x01e",
            ),
        ] {
            let message = crate::bep::bep_0011::PexMessage::decode(payload).unwrap();
            swarm
                .handle_peer_event(PeerEvent::PexReceived {
                    peer_id: id,
                    message,
                })
                .await;
            run.push(json!({"action":action,"args":args,"state":observe(&swarm)}));
            tokio::time::advance(Duration::from_secs(61)).await;
        }
        assert!(
            swarm
                .pex_state
                .candidates(swarm.known_peers.iter(), 1)
                .is_empty()
        );
        swarm.discovered(remote(4096), swarm.info_hash);
        run.push(json!({"action":"discover","args":[false],"state":observe(&swarm)}));
        crate::bep::conformance::trace_model("bep_0005_cache", 5, run);
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0011_route() -> anyhow::Result<()> {
        use crate::bep::{
            bep_0003::handshake::Handshake, bep_0010::PeerExtensionMap, bep_0011::PexMessage,
            bep_0052::metainfo::TorrentVersion,
        };
        use crate::swarm::network::SwarmIdentity;
        use serde_json::json;
        use tokio::net::{TcpListener, TcpStream};

        for v2 in [true, false] {
            let (mut swarm, _events, _commands) = test_swarm().await;
            swarm.network =
                SwarmIdentity::from_info(swarm.info_hash, TorrentVersion::Hybrid, Some(b"de"))?
                    .on(None);
            let secondary = swarm.network.wire_hashes().nth(1).unwrap();
            let hash = if v2 { secondary } else { swarm.info_hash };
            let socket = TcpListener::bind("127.0.0.1:0").await?;
            let local = socket.local_addr()?;
            let (stream, (_peer, _)) =
                tokio::try_join!(TcpStream::connect(local), socket.accept())?;
            let request = Handshake::new(hash, [77; 20]);
            let (response, id, protocol) = swarm.network.answer(&request, swarm.peer_id)?;
            let mut run = vec![json!({"state":{"direct":!swarm.known_peers.is_empty()}})];
            let source = IncomingPeer::new(
                crate::swarm::transport::PeerStream::Left(stream),
                local,
                id,
                protocol,
                response,
            );
            swarm.handle_peer(source, Direction::Inbound).await;
            swarm
                .handle_peer_event(PeerEvent::ExtensionHandshake {
                    peer_id: id,
                    negotiated: Arc::new(
                        PeerExtensionMap::default().negotiated(b"d1:md6:ut_pexi2eee")?,
                    ),
                })
                .await;
            let addr = SocketAddr::from(([11, 22, 0, 12], 4097));
            let referred = |swarm: &LeechingSwarm| {
                !swarm.pex_state.candidates(std::iter::empty(), 1).is_empty()
            };
            swarm
                .handle_peer_event(PeerEvent::PexReceived {
                    peer_id: id,
                    message: PexMessage::decode(b"d5:added6:\x0b\x16\x00\x0c\x10\x01e")?,
                })
                .await;
            run.push(json!({"action":"refer","args":[v2],"state":{"referred":referred(&swarm)}}));
            for step in 0..3 {
                if step == 1 {
                    if !v2 {
                        continue;
                    }
                    swarm.discovered(addr, swarm.info_hash);
                    run.push(json!({"action":"discover","args":[],"state":{"direct":!swarm.known_peers.is_empty()}}));
                }
                if step == 2 {
                    swarm.pex_state.received(
                        id,
                        PexMessage::decode(b"d7:dropped6:\x0b\x16\x00\x0c\x10\x01e")?,
                        Instant::now() + Duration::from_millis(59_820),
                    );
                    run.push(json!({"action":"withdraw","args":[],"state":{"referred":referred(&swarm)}}));
                }
                let batch = swarm.dial_batch();
                assert!(batch.len() <= 1);
                let Some((selected, connector)) = batch.into_iter().next() else {
                    run.push(json!({"action":"dial","args":[],"state":{"dialed":false}}));
                    continue;
                };
                assert_eq!(selected, addr);
                // Run the production connector against a local listener. The
                // public address in the decoded PEX packet is never dialed.
                let (result, wire) =
                    tokio::join!(connector.connect(local, Duration::from_secs(3)), async {
                        let (mut stream, _) = socket.accept().await?;
                        let wire = Handshake::read(&mut stream).await?;
                        let only = Handshake::new(
                            if step == 0 { hash } else { swarm.info_hash },
                            [66; 20],
                        );
                        if only.accept(&wire, None).is_ok() {
                            only.write(&mut stream).await?;
                        }
                        Ok::<_, anyhow::Error>(wire)
                    });
                let wire = wire?;
                assert_eq!(
                    result.is_ok(),
                    wire.identifies(if step == 0 { &hash } else { &swarm.info_hash })
                );
                run.push(json!({"action":"dial","args":[],"state":{"dialed":true,"wire_v2":wire.identifies(&secondary)}}));
            }
            crate::bep::conformance::trace_model("bep_0011_route", 11, run);
        }
        Ok(())
    }

    #[tokio::test]
    async fn v2_contact_after_a_full_failed_batch_gets_a_direct_v2_handshake() -> anyhow::Result<()>
    {
        use crate::bep::bep_0003::handshake::Handshake;
        use crate::bep::bep_0052::metainfo::TorrentVersion;
        use crate::swarm::network::SwarmIdentity;
        use tokio::net::TcpListener;
        let (mut swarm, _events, _commands) = test_swarm().await;
        swarm.network =
            SwarmIdentity::from_info(swarm.info_hash, TorrentVersion::Hybrid, Some(b"de"))?
                .on(None);
        let secondary = swarm.network.wire_hashes().nth(1).unwrap();
        let mut failures = Vec::new();
        for _ in 0..MAX_PEERS {
            let socket = TcpListener::bind("127.0.0.1:0").await?;
            swarm.discovered(socket.local_addr()?, swarm.info_hash);
            failures.push(tokio::spawn(async move {
                let _ = socket.accept().await.unwrap();
            }));
        }
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let success = socket.local_addr()?;
        swarm.discovered(success, secondary);
        swarm.connect_to_new_peers().await;
        assert!(!swarm.pending_addrs.contains(&success));
        while let Some(dial) = swarm.connections.join_next().await {
            let (PeerTarget::Socket(peer), result) = dial? else {
                unreachable!()
            };
            assert!(result.is_err());
            swarm.pending_addrs.remove(peer.as_ref());
        }
        for task in failures {
            task.await?;
        }
        swarm.connect_to_new_peers().await;
        let (mut peer, _) = tokio::time::timeout(Duration::from_secs(3), socket.accept()).await??;
        let request = Handshake::read(&mut peer).await?;
        let only_v2 = Handshake::new(secondary, [0x5a; 20]);
        only_v2.accept(&request, None)?;
        only_v2.write(&mut peer).await?;
        let mut connected = false;
        while let Some(dial) = swarm.connections.join_next().await {
            let (PeerTarget::Socket(peer), result) = dial? else {
                unreachable!()
            };
            if *peer.as_ref() == success {
                result?;
                connected = true;
            }
        }
        assert!(connected);
        Ok(())
    }

    #[tokio::test]
    async fn private_failover_drops_stale_peers_and_preserves_unfinished_work() {
        let (mut swarm, mut events, _commands) = test_swarm().await;
        swarm.network =
            crate::swarm::network::SwarmIdentity::new(swarm.info_hash, Discovery::TrackerOnly)
                .on(None);
        let other = swarm.network.join_trackers();
        swarm.trackers = TrackerSession::new(
            Arc::new(TrackerClient::new()),
            AnnounceList::from_tiers_unshuffled(vec![]),
            swarm.network.join_trackers(),
            swarm.info_hash,
            swarm.peer_id,
            std::num::NonZeroU16::new(6881),
            1_000_000,
        );
        other
            .begin()
            .await
            .select("https://a.invalid/announce")
            .await;
        if let Some(notice) = TrackerSchedule::default()
            .next(
                &mut swarm.trackers,
                crate::tracker::AnnounceEvent::Started,
                0,
                0,
                None,
            )
            .await
        {
            swarm.handle_announcement(notice).await;
        }
        let id = [0x79; 20];
        let mut cmds = add_unchoked_peer(&mut swarm, id);
        let old = swarm.peers[&id].addr;
        swarm.known_peers.learn(old, None);
        swarm.pending_addrs.insert(old);
        swarm.dispatch_request(1, 16384, 4096).await;
        assert!(matches!(
            cmds.try_recv(),
            Ok(PeerCommand::RequestBlock { .. })
        ));
        // Even a queued PEX event from an enrolled peer cannot add dial targets.
        swarm.pex_state.connected(id, old, Direction::Outbound);
        let negotiated = crate::bep::bep_0010::PeerExtensionMap::default()
            .negotiated(b"d1:md6:ut_pexi2eee")
            .unwrap();
        swarm.pex_state.negotiated(id, &negotiated);
        swarm
            .handle_peer_event(PeerEvent::PexReceived {
                peer_id: id,
                message: crate::bep::bep_0011::PexMessage::decode(
                    b"d5:added6:\x0b\x16\x00\x0c\x1a\xe17:dropped6:\x7f\x00\x00\x01\x1a\xe1e",
                )
                .unwrap(),
            })
            .await;
        assert!(swarm.pex_state.candidates(std::iter::empty(), 1).is_empty());
        assert!(swarm.known_peers.iter().copied().eq([old]));
        swarm.connections.spawn(std::future::pending());
        swarm
            .event_tx
            .send(PeerEvent::PeerHaveAll { peer_id: id })
            .await
            .unwrap();

        other
            .begin()
            .await
            .select("https://b.invalid/announce")
            .await;
        if let Some(notice) = TrackerSchedule::default()
            .next(
                &mut swarm.trackers,
                crate::tracker::AnnounceEvent::None,
                0,
                0,
                None,
            )
            .await
        {
            swarm.handle_announcement(notice).await;
        }
        assert!(swarm.connections.is_empty() && swarm.peers.is_empty());
        assert!(swarm.peer_bitfields.is_empty() && swarm.pending_addrs.is_empty());
        assert!(swarm.known_peers.is_empty() && swarm.event_rx.is_empty());
        assert_eq!(swarm.pending_requests, [(1, 16384, 4096)]);
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::PeerDisconnected { .. })
        ));
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0054_window() {
        use crate::bep::bep_0054::DontHave;
        use serde_json::json;
        let (mut swarm, mut events, _commands) = test_swarm().await;
        let _first = add_unchoked_peer(&mut swarm, [0; 20]);
        let _second = add_unchoked_peer(&mut swarm, [1; 20]);
        swarm.publish_offers().await;
        let SwarmEvent::Offers(mut available) = events.try_recv().unwrap() else {
            panic!("missing initial inventory")
        };
        let mut observe = |swarm: &LeechingSwarm| {
            while let Ok(event) = events.try_recv() {
                match event {
                    SwarmEvent::PieceAvailabilityChanged {
                        piece_index,
                        available: true,
                        ..
                    } => {
                        available.mark(piece_index);
                    }
                    SwarmEvent::PieceAvailabilityChanged {
                        piece_index,
                        available: false,
                        ..
                    } => {
                        available.clear(piece_index);
                    }
                    SwarmEvent::Offers(bits) => available = bits,
                    _ => panic!("unexpected peer event"),
                }
            }
            let sources: Vec<_> = (0..2)
                .filter(|&id| swarm.peer_bitfields[&[id; 20]].contains(4))
                .collect();
            json!({"sources":sources,"available":available.contains(4)})
        };
        let mut trace = vec![json!({"state":observe(&swarm)})];
        for (id, advertise) in [
            (0, false),
            (0, false),
            (1, false),
            (0, true),
            (1, true),
            (1, false),
            (0, false),
        ] {
            let peer_id = [id; 20];
            let (action, event) = if advertise {
                (
                    "advertise",
                    PeerEvent::PeerHave {
                        peer_id,
                        piece_index: 4,
                    },
                )
            } else {
                let withdrawal = DontHave::try_from(&4u32.to_be_bytes()[..]).unwrap();
                (
                    "withdraw",
                    PeerEvent::PeerDontHave {
                        peer_id,
                        withdrawal,
                    },
                )
            };
            swarm.handle_peer_event(event).await;
            trace.push(json!({"action":action,"args":[id],"state":observe(&swarm)}));
        }
        crate::bep::conformance::trace_model("bep_0054_window", 54, trace);
    }

    #[tokio::test]
    async fn withdrawal_reassigns_only_legacy_work_before_explicit_rejection() {
        use crate::bep::bep_0054::DontHave;
        for fast in [false, true] {
            let (mut swarm, mut events, _commands) = test_swarm().await;
            let id = [75; 20];
            let mut original = add_unchoked_peer(&mut swarm, id);
            if fast {
                swarm.peers.get_mut(&id).unwrap().allowed_fast =
                    Some(Bitfield::empty(swarm.piece_count));
            }
            for index in [4, 5] {
                swarm.dispatch_request(index, 0, 16384).await;
                assert!(
                    matches!(original.try_recv(),Ok(PeerCommand::RequestBlock{index:n,..}) if n==index)
                );
            }
            let mut alternate = add_unchoked_peer(&mut swarm, [76; 20]);
            for index in [4u32, 4, u32::MAX] {
                let withdrawal = DontHave::try_from(&index.to_be_bytes()[..]).unwrap();
                swarm
                    .handle_peer_event(PeerEvent::PeerDontHave {
                        peer_id: id,
                        withdrawal,
                    })
                    .await;
            }
            assert_eq!(swarm.piece_availability(4), 1);
            assert_eq!(swarm.piece_availability(5), 2);
            assert!(matches!(
                events.try_recv(),
                Ok(SwarmEvent::PieceAvailabilityChanged {
                    piece_index: 4,
                    available: true,
                    ..
                })
            ));
            assert!(events.try_recv().is_err());
            assert!(original.try_recv().is_err());
            if fast {
                assert!(alternate.try_recv().is_err());
                assert_eq!(swarm.peers[&id].inflight.len(), 2);
                swarm
                    .handle_peer_event(PeerEvent::RequestRejected {
                        peer_id: id,
                        index: 4,
                        begin: 0,
                        length: 16384,
                    })
                    .await;
            }
            assert!(matches!(
                alternate.try_recv(),
                Ok(PeerCommand::RequestBlock { index: 4, .. })
            ));
            assert!(alternate.try_recv().is_err());
            assert!(original.try_recv().is_err());
            assert_eq!(swarm.peers[&id].inflight.len(), 1);
            assert_eq!(swarm.peers[&id].inflight[0].block, (5, 0, 16384));
        }
    }

    /// Register a fake peer that has all pieces and is unchoked.
    fn add_unchoked_peer(
        swarm: &mut LeechingSwarm,
        peer_id: [u8; 20],
    ) -> mpsc::Receiver<PeerCommand> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(256);
        swarm.peers.insert(
            peer_id,
            LeechingPeerHandle {
                stats: PeerStats::connected(peer_id, Instant::now().into_std()),
                serving: false,
                named: None,
                cmd_tx,
                reachability: Reachability::from(Direction::Inbound),
                addr: "127.0.0.1:6881".parse().unwrap(),
                choking_us: false,
                allowed_fast: None,
                suggested: None,
                request_window: MAX_INFLIGHT_PER_PEER,
                flow: Flow::new(false),
                inflight: Vec::new(),
            },
        );
        swarm
            .peer_bitfields
            .insert(peer_id, Bitfield::complete(swarm.piece_count));
        if swarm.demand.borrow().is_empty() {
            swarm.demand.send_modify(|jobs| {
                jobs.insert(1, Bitfield::complete(swarm.piece_count));
            });
        }
        swarm.refresh_peer(peer_id);
        assert!(matches!(cmd_rx.try_recv(), Ok(PeerCommand::SendInterested)));
        cmd_rx
    }

    #[tokio::test]
    async fn download_upload_slots_reward_contributors_and_revoke_on_lost_interest() {
        let (mut swarm, _events, _commands) = test_swarm().await;
        let mut receivers = Vec::new();
        for id in 0..7u8 {
            let peer_id = [id; 20];
            receivers.push(add_unchoked_peer(&mut swarm, peer_id));
            swarm
                .handle_peer_event(PeerEvent::Interested { peer_id })
                .await;
            let peer = swarm.peers.get_mut(&peer_id).unwrap();
            peer.stats = peer.stats.contributed(u32::from(id));
        }
        swarm.choking_round();
        let chosen: Vec<_> = receivers
            .iter_mut()
            .enumerate()
            .filter_map(|(id, rx)| matches!(rx.try_recv(), Ok(PeerCommand::Unchoke)).then_some(id))
            .collect();
        assert_eq!(chosen.len(), 4);
        assert!(chosen.ends_with(&[4, 5, 6]));
        swarm
            .handle_peer_event(PeerEvent::NotInterested { peer_id: [6; 20] })
            .await;
        swarm.choking_round();
        assert!(matches!(receivers[6].try_recv(), Ok(PeerCommand::Choke)));
    }

    #[tokio::test]
    async fn request_window_updates_limit_new_blocks_without_forgetting_old_ones() {
        use crate::bep::bep_0010::PeerExtensionMap;
        let (mut swarm, mut events, _commands) = test_swarm().await;
        let peer_id = [0x81; 20];
        let mut commands = add_unchoked_peer(&mut swarm, peer_id);
        let mut settings = PeerExtensionMap::default();
        for (advertised, pending) in [(1, 2), (0, 2), (2, 1), (500, 0)] {
            settings = settings
                .negotiated(format!("d4:reqqi{advertised}ee").as_bytes())
                .unwrap();
            swarm
                .handle_peer_event(PeerEvent::ExtensionHandshake {
                    peer_id,
                    negotiated: Arc::new(settings.clone()),
                })
                .await;
            if advertised == 1 {
                for index in 0..3 {
                    swarm.dispatch_request(index, 0, 16384).await;
                }
            }
            if advertised == 0 || advertised == 2 {
                assert!(matches!(events.try_recv(), Ok(SwarmEvent::Offers(bits))
                    if bits.contains(0) && bits.contains(1) == (advertised > 0)));
            }
            assert_eq!(swarm.pending_requests.len(), pending);
            assert_eq!(swarm.peers[&peer_id].inflight.len(), 3 - pending);
        }
        assert_eq!(swarm.peers[&peer_id].request_window, MAX_INFLIGHT_PER_PEER);
        for index in 0..3 {
            if index == 1 {
                assert!(matches!(
                    commands.try_recv(),
                    Ok(PeerCommand::SendNotInterested)
                ));
                assert!(matches!(
                    commands.try_recv(),
                    Ok(PeerCommand::SendInterested)
                ));
            }
            assert!(
                matches!(commands.try_recv(), Ok(PeerCommand::RequestBlock {index: received, ..}) if received == index)
            );
        }
    }

    #[tokio::test]
    async fn fast_choke_preserves_requests_and_grants_are_never_availability() {
        let (mut swarm, mut events, _commands) = test_swarm().await;
        let peer_id = [0x61; 20];
        let mut commands = add_unchoked_peer(&mut swarm, peer_id);
        swarm.peers.get_mut(&peer_id).unwrap().allowed_fast =
            Some(Bitfield::empty(swarm.piece_count));
        swarm.dispatch_request(0, 0, 16384).await;
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock { index: 0, .. })
        ));
        swarm
            .handle_peer_event(PeerEvent::PeerChoked { peer_id })
            .await;
        assert_eq!(swarm.peers[&peer_id].inflight.len(), 1);
        assert!(swarm.pending_requests.is_empty());
        swarm
            .handle_peer_event(PeerEvent::PeerBitfield {
                peer_id,
                bitfield: vec![0x80, 0],
            })
            .await;
        swarm.dispatch_request(4, 0, 8192).await;
        for piece_index in [4, 4, 16, u32::MAX] {
            swarm
                .handle_peer_event(PeerEvent::PeerAllowedFast {
                    peer_id,
                    piece_index,
                })
                .await;
        }
        for _ in 0..2 {
            assert!(matches!(events.try_recv(), Ok(SwarmEvent::Offers(bits))
                if bits.contains(0) && bits.count_ones()==1));
        }
        assert!(events.try_recv().is_err());
        assert_eq!(swarm.piece_availability(4), 0);
        assert!(commands.try_recv().is_err());
        swarm
            .handle_peer_event(PeerEvent::PeerHave {
                peer_id,
                piece_index: 4,
            })
            .await;
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock {
                index: 4,
                length: 8192,
                ..
            })
        ));
        swarm
            .handle_peer_event(PeerEvent::RequestRejected {
                peer_id,
                index: 4,
                begin: 0,
                length: 8192,
            })
            .await;
        assert!(commands.try_recv().is_err());
        assert_eq!(swarm.pending_requests, [(4, 0, 8192)]);
        for expected in [true, false] {
            assert!(
                matches!(events.try_recv(),Ok(SwarmEvent::PieceAvailabilityChanged {
                piece_index:4, available, ..
            }) if available==expected)
            );
        }
        // A reply owed before CHOKE still precedes its withdrawal.
        swarm
            .handle_peer_event(PeerEvent::BlockDownloaded {
                peer_id,
                piece_index: 0,
                offset: 0,
                data: vec![1; 16384],
            })
            .await;
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::BlockReceived { piece_index: 0, .. })
        ));
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::PieceAvailabilityChanged {
                piece_index: 0,
                available: false,
                ..
            })
        ));
        swarm
            .handle_peer_event(PeerEvent::PeerAllowedFast {
                peer_id,
                piece_index: 0,
            })
            .await;
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::PieceAvailabilityChanged {
                piece_index: 0,
                available: true,
                ..
            })
        ));
        swarm.publish_offers().await;
        assert!(
            matches!(events.try_recv(),Ok(SwarmEvent::Offers(bits)) if bits.contains(0) && !bits.contains(4))
        );
        swarm
            .handle_peer_event(PeerEvent::PeerUnchoked { peer_id })
            .await;
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock { index: 4, .. })
        ));
        assert!(commands.try_recv().is_err());
    }

    #[tokio::test]
    async fn legacy_choke_requeues_inflight_and_suggestions_only_break_ties() {
        let (mut swarm, _events, _commands) = test_swarm().await;
        let peer_id = [0x11; 20];
        let mut first = add_unchoked_peer(&mut swarm, peer_id);
        let mut second = add_unchoked_peer(&mut swarm, [0x22; 20]);
        swarm
            .handle_peer_event(PeerEvent::SuggestPiece {
                peer_id,
                piece_index: 6,
            })
            .await;
        swarm.dispatch_request(6, 0, 16384).await;
        assert!(matches!(
            first.try_recv(),
            Ok(PeerCommand::RequestBlock { index: 6, .. })
        ));
        swarm
            .handle_peer_event(PeerEvent::PeerChoked { peer_id })
            .await;
        assert!(matches!(
            second.try_recv(),
            Ok(PeerCommand::RequestBlock { index: 6, .. })
        ));
        assert!(swarm.peers[&peer_id].inflight.is_empty());
    }

    #[tokio::test]
    async fn short_bitfield_allows_later_have_to_release_a_pending_request() {
        let (mut swarm, mut events, _commands) = test_swarm().await;
        let peer_id = [3; 20];
        let mut commands = add_unchoked_peer(&mut swarm, peer_id);
        swarm
            .handle_peer_event(PeerEvent::PeerBitfield {
                peer_id,
                bitfield: vec![0x80],
            })
            .await;
        assert!(
            matches!(events.try_recv(), Ok(SwarmEvent::Offers(bits)) if bits.contains(0) && !bits.contains(9))
        );
        swarm.dispatch_request(9, 0, 1024).await;
        assert!(commands.try_recv().is_err());
        for _ in 0..2 {
            swarm
                .handle_peer_event(PeerEvent::PeerHave {
                    peer_id,
                    piece_index: 9,
                })
                .await;
        }
        assert_eq!(swarm.piece_availability(0), 1);
        assert_eq!(swarm.piece_availability(9), 1);
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::PieceAvailabilityChanged {
                piece_index: 9,
                available: true,
                ..
            })
        ));
        assert!(events.try_recv().is_err());
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock {
                index: 9,
                begin: 0,
                length: 1024
            })
        ));
        assert!(commands.try_recv().is_err());
    }

    #[tokio::test]
    async fn availability_tracks_only_latest_peer_reports() {
        let (mut swarm, mut events, _commands) = test_swarm().await;
        swarm.piece_count = 10;
        let peer_id = [1; 20];
        let _first = add_unchoked_peer(&mut swarm, peer_id);
        let _second = add_unchoked_peer(&mut swarm, [2; 20]);
        for _ in 0..2 {
            swarm
                .handle_peer_event(PeerEvent::PeerBitfield {
                    peer_id,
                    bitfield: vec![0x80, 0x01],
                })
                .await;
            assert!(
                matches!(events.try_recv(), Ok(SwarmEvent::Offers(bits)) if bits.contains(0) && bits.contains(9))
            );
            assert_eq!(swarm.piece_availability(0), 2);
            assert_eq!(swarm.piece_availability(9), 1);
            assert_eq!(swarm.piece_availability(15), 0);
        }
        for piece_index in [0, 9, 9, 10, u32::MAX] {
            swarm
                .handle_peer_event(PeerEvent::PeerHave {
                    peer_id,
                    piece_index,
                })
                .await;
        }
        assert_eq!(swarm.piece_availability(9), 2);
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::PieceAvailabilityChanged { piece_index: 9, .. })
        ));
        assert!(events.try_recv().is_err());
        for _ in 0..2 {
            swarm
                .handle_peer_event(PeerEvent::PeerHaveAll { peer_id })
                .await;
            assert_eq!(swarm.piece_availability(8), 2);
            assert!(!swarm.peer_has_piece(&peer_id, 10));
        }
        swarm
            .handle_peer_event(PeerEvent::PeerHaveNone { peer_id })
            .await;
        assert_eq!(swarm.piece_availability(8), 1);
        swarm
            .handle_peer_event(PeerEvent::PeerHave {
                peer_id,
                piece_index: 8,
            })
            .await;
        assert_eq!(swarm.piece_availability(8), 2);
        swarm
            .handle_peer_event(PeerEvent::Disconnected { peer_id })
            .await;
        assert_eq!(swarm.piece_availability(8), 1);
    }

    /// Regression test: BlockDownloaded must decrement inflight so the request
    /// pipeline doesn't stall after INITIAL_WINDOW blocks.
    #[tokio::test]
    async fn block_downloaded_decrements_inflight() {
        let (mut swarm, _evt_rx, _cmd_tx) = test_swarm().await;
        let peer_id = [0x01; 20];
        let _cmd_rx = add_unchoked_peer(&mut swarm, peer_id);

        // Dispatch INITIAL_WINDOW requests to saturate the peer.
        for i in 0..INITIAL_WINDOW as u32 {
            swarm.dispatch_request(0, i * 16384, 16384).await;
        }
        assert_eq!(swarm.peers[&peer_id].inflight.len(), INITIAL_WINDOW);

        // Next request should be buffered because the peer is full.
        swarm
            .dispatch_request(0, INITIAL_WINDOW as u32 * 16384, 16384)
            .await;
        assert_eq!(
            swarm.pending_requests.len(),
            1,
            "request should be buffered when peer is full"
        );

        // Simulate receiving one block — must free a slot.
        swarm
            .handle_peer_event(PeerEvent::BlockDownloaded {
                peer_id,
                piece_index: 0,
                offset: 0,
                data: vec![0u8; 16384],
            })
            .await;

        // The buffered request should have been retried and dispatched
        // (decrement freed a slot, retry filled it back up).
        assert_eq!(
            swarm.pending_requests.len(),
            0,
            "pending request should be dispatched after inflight slot freed"
        );
        assert_eq!(
            swarm.peers[&peer_id].inflight.len(),
            INITIAL_WINDOW,
            "retried request should re-saturate the peer"
        );

        // The first block already arrived. Include the extra queued block.
        for i in 1..=INITIAL_WINDOW as u32 {
            swarm
                .handle_peer_event(PeerEvent::BlockDownloaded {
                    peer_id,
                    piece_index: 0,
                    offset: i * 16384,
                    data: vec![0u8; 16384],
                })
                .await;
        }
        // With the extra dispatched request from retry, we received
        // INITIAL_WINDOW blocks against INITIAL_WINDOW inflight,
        // so inflight should now be 0.
        assert_eq!(
            swarm.peers[&peer_id].inflight.len(),
            0,
            "inflight must reach 0 after all blocks received"
        );

        // New requests should dispatch successfully (not get buffered).
        swarm.dispatch_request(1, 0, 16384).await;
        assert_eq!(
            swarm.peers[&peer_id].inflight.len(),
            1,
            "new request should dispatch after drain"
        );
        assert_eq!(
            swarm.pending_requests.len(),
            0,
            "request should not be buffered"
        );
    }

    #[tokio::test]
    async fn disconnect_reassigns_only_outstanding_blocks() {
        let (mut swarm, mut events, _commands) = test_swarm().await;
        let peer = [1; 20];
        let _first = add_unchoked_peer(&mut swarm, peer);
        swarm.dispatch_request(3, 0, 16384).await;
        swarm.dispatch_request(3, 16384, 1024).await;
        for _ in 0..2 {
            swarm
                .handle_peer_event(PeerEvent::BlockDownloaded {
                    peer_id: peer,
                    piece_index: 3,
                    offset: 0,
                    data: vec![1; 16384],
                })
                .await;
        }
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::BlockReceived { offset: 0, .. })
        ));
        assert!(events.try_recv().is_err());
        let mut second = add_unchoked_peer(&mut swarm, [2; 20]);
        swarm
            .handle_peer_event(PeerEvent::Disconnected { peer_id: peer })
            .await;
        assert!(matches!(
            second.try_recv(),
            Ok(PeerCommand::RequestBlock {
                index: 3,
                begin: 16384,
                length: 1024
            })
        ));
        assert!(second.try_recv().is_err());
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0003_retry() {
        use serde_json::json;
        for available in [true, false] {
            let (mut swarm, _events, _commands) = test_swarm().await;
            tokio::time::pause();
            let mut original = add_unchoked_peer(&mut swarm, [1; 20]);
            swarm.dispatch_request(3, 0, 16384).await;
            assert!(matches!(
                original.try_recv(),
                Ok(PeerCommand::RequestBlock { .. })
            ));
            let mut alternate = available.then(|| add_unchoked_peer(&mut swarm, [2; 20]));
            tokio::time::advance(Duration::from_secs(16)).await;
            swarm.expire_requests();
            swarm.retry_pending_requests().await;
            let cancelled = matches!(
                original.try_recv(),
                Ok(PeerCommand::CancelBlock {
                    index: 3,
                    begin: 0,
                    ..
                })
            );
            let retry = matches!(
                original.try_recv(),
                Ok(PeerCommand::RequestBlock {
                    index: 3,
                    begin: 0,
                    ..
                })
            );
            let moved = alternate.as_mut().is_some_and(|rx| {
                matches!(
                    rx.try_recv(),
                    Ok(PeerCommand::RequestBlock {
                        index: 3,
                        begin: 0,
                        ..
                    })
                )
            });
            assert_eq!((cancelled, retry, moved), (true, false, available));
            tokio::time::advance(Duration::from_secs(2)).await;
            swarm.retry_pending_requests().await;
            let resumed = matches!(
                original.try_recv(),
                Ok(PeerCommand::RequestBlock {
                    index: 3,
                    begin: 0,
                    ..
                })
            );
            assert_eq!(resumed, !available);
            tokio::time::resume();
            crate::bep::conformance::trace_model(
                "bep_0003_retry",
                3,
                vec![
                    json!({"state":{"original":true,"alternate":false,"cancelled":false}}),
                    json!({"action":"expire","args":[available],"state":{"original":retry,"alternate":moved,"cancelled":cancelled}}),
                    json!({"action":"resume","args":[],"state":{"original":resumed,"alternate":moved,"cancelled":false}}),
                ],
            );
        }
    }

    #[tokio::test]
    async fn silent_peer_releases_stale_requests_only() {
        let (mut swarm, _events, _commands) = test_swarm().await;
        let peer = [7; 20];
        let mut commands = add_unchoked_peer(&mut swarm, peer);
        tokio::time::pause();
        swarm.dispatch_request(3, 0, 16384).await;
        tokio::time::advance(Duration::from_secs(61)).await;
        swarm.dispatch_request(3, 16384, 1024).await;
        swarm.expire_requests();
        assert_eq!(swarm.pending_requests, [(3, 0, 16384)]);
        assert_eq!(swarm.peers[&peer].inflight[0].block, (3, 16384, 1024));
        swarm.retry_pending_requests().await;
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock { begin: 0, .. })
        ));
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock { begin: 16384, .. })
        ));
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::CancelBlock {
                index: 3,
                begin: 0,
                length: 16384
            })
        ));
        assert!(commands.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(2)).await;
        swarm.retry_pending_requests().await;
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock {
                index: 3,
                begin: 0,
                length: 16384
            })
        ));
    }

    #[tokio::test]
    async fn verified_ranges_skip_buffered_and_new_requests_without_starving_later_pieces() {
        let (mut swarm, _events, _commands) = test_swarm().await;
        for i in 0..20 {
            swarm.dispatch_request(3, i * 16384, 16384).await;
        }
        swarm.dispatch_request(4, 0, 8192).await;
        let verified = swarm.verified.clone();
        verified.mark(3);
        let mut commands = add_unchoked_peer(&mut swarm, [2; 20]);
        swarm.retry_pending_requests().await;
        swarm.dispatch_request(3, 0, 16384).await;
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock {
                index: 4,
                begin: 0,
                length: 8192
            })
        ));
        assert!(commands.try_recv().is_err());
        verified.release(3);
        swarm.dispatch_request(3, 0, 16384).await;
        assert!(matches!(
            commands.try_recv(),
            Ok(PeerCommand::RequestBlock { index: 3, .. })
        ));
    }

    /// The same tracker supports file downloads and magnet metadata. Observe
    /// whether the outbound handshake lets either path use the connection.
    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0023_identity() -> anyhow::Result<()> {
        use crate::{
            bep::{bep_0003::handshake::Handshake, bep_0009::Magnet},
            swarm::magnet::MagnetLookup,
            tracker::AnnounceEvent,
        };
        use anyhow::Context;
        use axum::{Router, routing::get};
        use futures::StreamExt;
        use serde_json::json;
        use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};

        let mut contacts = Vec::new();
        let mut run = vec![json!({"state":{"attempted":!contacts.is_empty()}})];
        for metadata in [false, true] {
            for format in ["Compact", "Anonymous", "Identified"] {
                for matches in [true, false] {
                    let (mut swarm, _events, _commands) = test_swarm().await;
                    let hash = swarm.info_hash;
                    let peer = TcpListener::bind("127.0.0.1:0").await?;
                    let address = peer.local_addr()?;
                    let port = address.port();
                    let response = match format {
                        "Compact" => [
                            b"d8:intervali300e5:peers6:\x7f\0\0\x01".as_slice(),
                            &port.to_be_bytes(),
                            b"e",
                        ]
                        .concat(),
                        _ => {
                            let id = if format == "Identified" {
                                "7:peer id20:abcdefghijklmnopqrst"
                            } else {
                                ""
                            };
                            format!("d8:intervali300e5:peersld2:ip9:127.0.0.1{id}4:porti{port}eeee")
                                .into_bytes()
                        }
                    };
                    let tracker = TcpListener::bind("127.0.0.1:0").await?;
                    let url = format!("http://{}/announce", tracker.local_addr()?);
                    let route = get(move || {
                        let payload = response.clone();
                        async move { payload }
                    });
                    let stop = CancellationToken::new();
                    let done = stop.clone();
                    let server = tokio::spawn(async move {
                        axum::serve(tracker, Router::new().route("/announce", route))
                            .with_graceful_shutdown(done.cancelled_owned())
                            .await
                    });
                    let wire = async {
                        let (mut stream, _) = peer.accept().await?;
                        let offer = Handshake::read(&mut stream).await?;
                        let id = if matches {
                            *b"abcdefghijklmnopqrst"
                        } else {
                            [0x78; 20]
                        };
                        let reply = Handshake::new(hash, id);
                        reply.accept(&offer, None)?;
                        contacts.push(address);
                        reply.write(&mut stream).await?;
                        Ok::<_, anyhow::Error>(stream.read(&mut [0; 1]).await? > 0)
                    };
                    let incoming = async {
                        let client = Arc::new(TrackerClient::new());
                        if metadata {
                            let uri = format!("magnet:?xt=urn:btih:{}&tr={url}", hex::encode(hash));
                            let magnet = Magnet::try_from(uri.as_str())?;
                            let resolver = MagnetLookup::new(
                                Default::default(),
                                client,
                                swarm.peer_id,
                                std::num::NonZeroU16::new(6881),
                            );
                            // The fixture closes as soon as a frame arrives.
                            let _ = resolver.routed(&magnet).await;
                            return Ok::<_, anyhow::Error>(false);
                        }
                        swarm.trackers = TrackerSession::new(
                            client,
                            AnnounceList::from_torrent(Some(&url), None),
                            swarm.network.join_trackers(),
                            hash,
                            swarm.peer_id,
                            std::num::NonZeroU16::new(6881),
                            1,
                        );
                        let notice = swarm
                            .trackers
                            .announce(AnnounceEvent::Started, 0, 0)
                            .boxed()
                            .next()
                            .await
                            .context("missing tracker response")?;
                        swarm.handle_announcement(notice).await;
                        swarm.connect_to_new_peers().await;
                        let (_, dial) = swarm
                            .connections
                            .join_next()
                            .await
                            .context("missing dial")??;
                        Ok(dial.is_ok())
                    };
                    let (received, dial) = timeout(Duration::from_secs(4), async {
                        tokio::join!(wire, incoming)
                    })
                    .await?;
                    stop.cancel();
                    server.await??;
                    let admitted = if metadata { received? } else { dial? };
                    run.push(
                        json!({"action":"dial","args":[metadata,format,matches],"state":{
                            "attempted":contacts.last()==Some(&address),"accepted":admitted
                        }}),
                    );
                }
            }
        }
        crate::bep::conformance::trace_model("bep_0023_identity", 23, run);
        Ok(())
    }
}
