// Per-torrent swarm for downloading (leeching).
//
// Follows SeedingSwarm pattern but connects outbound to peers and
// requests pieces rather than serving them.

use log::{debug, info, warn};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, interval};
use tokio_util::sync::CancellationToken;

use super::{inbound::IncomingPeer, network::SwarmNetwork};
use crate::bep::bep_0003::bitfield::Bitfield;
use crate::bep::bep_0011::{PexAction, PexEvent, PexState};
use crate::bep::bep_0012::AnnounceList;
use crate::db::own::OwnDb;
use crate::protocol::peer::{PeerCommand, PeerConnection, PeerEvent};
use crate::swarm::outbound::OutboundHandshake;
use crate::tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession};

const PEER_CHANNEL_SIZE: usize = 64;
const MAX_PEERS: usize = 30;
const CONNECT_INTERVAL: Duration = Duration::from_secs(30);
const MAX_INFLIGHT_PER_PEER: usize = 10;

/// Events sent upstream from a leeching swarm to the multi-source download.
#[derive(Debug)]
pub enum SwarmEvent {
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
    block: (u32, u32, u32),
    sent: Instant,
}

struct LeechingPeerHandle {
    cmd_tx: mpsc::Sender<PeerCommand>,
    addr: SocketAddr,
    choking_us: bool,
    // V2 and FAST both keep requests across CHOKE. Only FAST can receive grants.
    allowed_fast: Option<Bitfield>,
    suggested: Option<u32>,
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

/// Shared by the request producer and the peer dispatcher. A piece can
/// become unnecessary while its blocks are buffered awaiting a peer.
#[derive(Clone)]
pub struct VerifiedPieces(Arc<[AtomicBool]>);

impl VerifiedPieces {
    fn new(count: u32) -> Self {
        Self((0..count).map(|_| AtomicBool::new(false)).collect())
    }
    pub fn mark(&self, index: u32) {
        self.0[index as usize].store(true, Ordering::Relaxed);
    }
    pub fn contains(&self, index: u32) -> bool {
        self.0
            .get(index as usize)
            .is_some_and(|v| v.load(Ordering::Relaxed))
    }
}

/// Keep the v2 dial identity in the same queue entry as its endpoint.
#[derive(Default)]
struct DialQueue(Vec<(SocketAddr, Option<[u8; 20]>)>);

impl DialQueue {
    fn learn(&mut self, addr: SocketAddr, secondary: Option<[u8; 20]>) -> bool {
        if let Some((_, known)) = self.0.iter_mut().find(|(peer, _)| *peer == addr) {
            *known = secondary.or(*known);
            return false;
        }
        if self.0.len() >= 4096 {
            return false;
        }
        self.0.push((addr, secondary));
        true
    }
    fn withdraw(&mut self, addr: SocketAddr) {
        self.0.retain(|(peer, _)| *peer != addr);
    }
    fn via(&self, addr: SocketAddr) -> Option<[u8; 20]> {
        self.0
            .iter()
            .find(|(peer, _)| *peer == addr)
            .and_then(|(_, secondary)| *secondary)
    }
    fn iter(&self) -> impl Iterator<Item = &SocketAddr> {
        self.0.iter().map(|(peer, _)| peer)
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn attempted(&mut self, batch: &[SocketAddr]) {
        if let Some(last) = batch
            .iter()
            .rev()
            .find_map(|peer| self.iter().position(|known| known == peer))
        {
            self.0.rotate_left(last + 1);
        }
    }
}

pub struct LeechingSwarm {
    pub verified: VerifiedPieces,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    trackers: TrackerSession,
    db: OwnDb,
    listen_port: u16,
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
    connected_addrs: std::collections::HashSet<SocketAddr>,
    uploaded: u64,
    downloaded: u64,
    connections: tokio::task::JoinSet<(SocketAddr, anyhow::Result<IncomingPeer>)>,
    network: SwarmNetwork,
    /// Block requests that couldn't be dispatched (no eligible peer yet).
    pending_requests: VecDeque<(u32, u32, u32)>,
    /// BEP 11: PEX state machine for generating peer exchange messages.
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
        listen_port: u16,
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
            trackers: TrackerSession::new(
                tracker_client,
                announce_list,
                network.join_trackers(),
                info_hash,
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
            verified: VerifiedPieces::new(piece_count),
            peer_bitfields: HashMap::new(),
            swarm_event_tx,
            swarm_command_rx,
            known_peers: DialQueue::default(),
            connected_addrs: std::collections::HashSet::new(),
            uploaded: 0,
            downloaded: 0,
            connections: tokio::task::JoinSet::new(),
            network,
            pending_requests: VecDeque::new(),
            pex_state: PexState::new(),
        }
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Each peer contributes at most once, from its latest report.
    pub fn piece_availability(&self, piece_index: u32) -> usize {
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
        // Announce Started
        self.announce_all(AnnounceEvent::Started).await;

        // Immediately try connecting to any peers discovered from announce
        self.connect_to_new_peers().await;

        let mut connect_timer = interval(CONNECT_INTERVAL);
        connect_timer.tick().await;

        let announce_interval = Duration::from_secs(1800);
        let mut announce_timer = interval(announce_interval);
        announce_timer.tick().await;

        let mut pex_timer = interval(Duration::from_secs(60));
        pex_timer.tick().await;

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    info!("leeching swarm shutting down for {}", hash_hex);
                    break;
                }
                Some(result) = self.connections.join_next(), if !self.connections.is_empty() => {
                    if let Ok((addr, result)) = result {
                        self.connected_addrs.remove(&addr);
                        match result {
                            Ok(incoming) => self.handle_incoming_peer(incoming).await,
                            Err(e) => debug!("outbound connection to {addr} failed: {e}"),
                        }
                    }
                }
                Some((addr,hash)) = discovered.recv(), if self.network.allows_exchange() => {
                    if self.discovered(addr,hash) {
                        self.connect_to_new_peers().await;
                    }
                }
                Some(event) = self.event_rx.recv() => {
                    self.handle_peer_event(event).await;
                }
                Some(cmd) = self.swarm_command_rx.recv() => {
                    match cmd {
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
                Some(incoming) = self.incoming_rx.recv() => {
                    self.handle_incoming_peer(incoming).await;
                }
                _ = connect_timer.tick() => {
                    self.expire_requests();
                    self.connect_to_new_peers().await;
                    self.retry_pending_requests().await;
                }
                _ = announce_timer.tick() => {
                    self.announce_all(AnnounceEvent::None).await;
                }
                _ = self.trackers.tracker_changed() => {
                    self.announce_all(AnnounceEvent::None).await;
                }
                _ = pex_timer.tick(), if self.network.allows_exchange() => {
                    let actions = self.pex_state.apply(PexEvent::Tick);
                    self.execute_pex_actions(actions).await;
                }
            }
        }

        // Send Stopped announce
        self.announce_all(AnnounceEvent::Stopped).await;

        // Shut down all peers
        for (_pid, handle) in self.peers.drain() {
            let _ = handle.cmd_tx.send(PeerCommand::Shutdown).await;
        }
    }

    async fn handle_incoming_peer(&mut self, incoming: IncomingPeer) {
        let Some((stream, addr, remote_peer_id, negotiated)) = incoming.admit(&self.peers) else {
            return;
        };

        let (cmd_tx, cmd_rx) = mpsc::channel(PEER_CHANNEL_SIZE);
        let peer_conn = PeerConnection::new_leeching(
            remote_peer_id,
            addr,
            stream,
            self.event_tx.clone(),
            cmd_rx,
            negotiated,
            &self.network,
            Some(self.listen_port),
            self.piece_count,
        );

        self.peers.insert(
            remote_peer_id,
            LeechingPeerHandle {
                cmd_tx: cmd_tx.clone(),
                addr,
                choking_us: true,
                allowed_fast: negotiated
                    .tracks_replies()
                    .then(|| Bitfield::empty(self.piece_count)),
                suggested: None,
                inflight: Vec::new(),
            },
        );

        self.connected_addrs.insert(addr);

        info!(
            "incoming peer {} connected (peer_id={}), {} peers total",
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

        // Send Interested to new peer
        let _ = cmd_tx.send(PeerCommand::SendInterested).await;

        let _ = self
            .swarm_event_tx
            .send(SwarmEvent::PeerConnected {
                info_hash: self.info_hash,
            })
            .await;
    }

    async fn handle_peer_event(&mut self, event: PeerEvent) {
        match event {
            PeerEvent::Connected { addr, .. } => {
                self.pex_state.apply(PexEvent::PeerConnected {
                    addr,
                    flags: crate::bep::bep_0011::PeerFlags::default(),
                });
            }
            PeerEvent::Interested { .. } | PeerEvent::NotInterested { .. } => {}
            PeerEvent::Disconnected { peer_id } => {
                if let Some(handle) = self.peers.remove(&peer_id) {
                    info!(
                        "peer {} disconnected, {} peers remain",
                        handle.addr,
                        self.peers.len()
                    );
                    self.pending_requests
                        .extend(handle.inflight.into_iter().map(|r| r.block));
                    self.retry_pending_requests().await;
                    self.connected_addrs.remove(&handle.addr);
                    self.pex_state
                        .apply(PexEvent::PeerDisconnected { addr: handle.addr });
                    self.pex_state.unregister_pex_peer(&peer_id);
                    self.update_peer_count_in_db();
                    self.peer_bitfields.remove(&peer_id);
                    let _ = self
                        .swarm_event_tx
                        .send(SwarmEvent::PeerDisconnected {
                            info_hash: self.info_hash,
                        })
                        .await;
                }
            }
            PeerEvent::BlockUploaded { .. } => {}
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
                let request = handle.inflight.swap_remove(pos).block;
                if data.len() != request.2 as usize {
                    self.pending_requests.push_back(request);
                    return;
                }
                self.downloaded += data.len() as u64;
                let _ = self
                    .swarm_event_tx
                    .send(SwarmEvent::BlockReceived {
                        info_hash: self.info_hash,
                        piece_index,
                        offset,
                        data,
                    })
                    .await;
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerBitfield { peer_id, bitfield } => {
                let bitfield = Bitfield::from_wire(self.piece_count, bitfield);
                let have_count = bitfield.count_ones();
                if let Some(handle) = self.peers.get(&peer_id) {
                    info!(
                        "peer {} sent bitfield: has {}/{} pieces",
                        handle.addr, have_count, self.piece_count
                    );
                }
                self.peer_bitfields.insert(peer_id, bitfield);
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
                let _ = self
                    .swarm_event_tx
                    .send(SwarmEvent::PieceAvailabilityChanged {
                        info_hash: self.info_hash,
                        piece_index,
                        available: true,
                    })
                    .await;
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerChoked { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    info!("peer {} choked us", handle.addr);
                    handle.choke(&mut self.pending_requests);
                    self.retry_pending_requests().await;
                }
            }
            PeerEvent::PeerUnchoked { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    info!("peer {} unchoked us", handle.addr);
                    handle.choking_us = false;
                }
                self.retry_pending_requests().await;
            }
            PeerEvent::ExtensionHandshake {
                peer_id,
                client_version,
                extensions,
                upload_only,
                ..
            } => {
                if let Some(handle) = self.peers.get(&peer_id) {
                    debug!(
                        "peer {} extension handshake: v={:?}, ext={:?}",
                        handle.addr, client_version, extensions
                    );
                    if self.network.allows_exchange()
                        && extensions.contains_key(crate::bep::bep_0011::EXTENSION_NAME)
                    {
                        self.pex_state.register_pex_peer(peer_id);
                    }
                    if upload_only == Some(true) {
                        self.pex_state.apply(PexEvent::PeerFlagsUpdated {
                            addr: handle.addr,
                            flags: crate::bep::bep_0011::PeerFlags {
                                is_seed: true,
                                ..Default::default()
                            },
                        });
                    }
                }
            }
            // BEP 6 Fast Extension events
            PeerEvent::PeerHaveAll { peer_id } => {
                let bf = Bitfield::complete(self.piece_count);
                self.peer_bitfields.insert(peer_id, bf);
                if let Some(handle) = self.peers.get(&peer_id) {
                    debug!(
                        "peer {} sent HaveAll ({} pieces)",
                        handle.addr, self.piece_count
                    );
                }
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerHaveNone { peer_id } => {
                self.peer_bitfields.remove(&peer_id);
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
                if let Some(handle) = self.peers.get_mut(&peer_id)
                    && let Some(block) = handle.reject((index, begin, length))
                {
                    self.pending_requests.push_back(block);
                    // A choked peer lost this grant, so another peer may serve it.
                    // Never retry synchronously against the peer that just refused.
                    if handle.choking_us {
                        self.retry_pending_requests().await;
                    }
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
                    self.retry_pending_requests().await;
                }
            }
            // BEP 11 PEX — leeching swarm uses PEX for peer discovery
            PeerEvent::PexReceived {
                peer_id,
                added,
                dropped,
                ..
            } => {
                if !self.network.allows_exchange() {
                    return;
                }
                debug!(
                    "peer {} sent PEX: {} added, {} dropped",
                    hex::encode(peer_id),
                    added.len(),
                    dropped.len()
                );
                for (addr, _flags) in added {
                    if !self.connected_addrs.contains(&addr) {
                        self.known_peers.learn(addr, None);
                    }
                }
                for addr in dropped {
                    self.known_peers.withdraw(addr);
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
                if request.sent.elapsed() < Duration::from_secs(60) {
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
            .map(|h| MAX_INFLIGHT_PER_PEER.saturating_sub(h.inflight.len()))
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
        let target_peer = self
            .peers
            .iter()
            .filter(|(pid, handle)| {
                handle.permits(piece_index)
                    && handle.inflight.len() < MAX_INFLIGHT_PER_PEER
                    && self.peer_has_piece(pid, piece_index)
            })
            .min_by_key(|(_, handle)| {
                (handle.inflight.len(), handle.suggested != Some(piece_index))
            })
            .map(|(pid, _)| *pid);

        if let Some(handle) = target_peer.and_then(|pid| self.peers.get_mut(&pid)) {
            if handle
                .cmd_tx
                .send(PeerCommand::RequestBlock {
                    index: piece_index,
                    begin: offset,
                    length,
                })
                .await
                .is_ok()
            {
                handle.inflight.push(InFlight {
                    block: (piece_index, offset, length),
                    sent: Instant::now(),
                });
                return;
            }
            handle.choking_us = true;
        }
        self.pending_requests
            .push_back((piece_index, offset, length));
    }

    async fn dispatch_cancel(&mut self, piece_index: u32, offset: u32, length: u32) {
        let request = (piece_index, offset, length);
        self.pending_requests.retain(|r| *r != request);
        for handle in self.peers.values_mut() {
            let Some(i) = handle.inflight.iter().position(|r| r.block == request) else {
                continue;
            };
            handle.inflight.swap_remove(i);
            let _ = handle
                .cmd_tx
                .send(PeerCommand::CancelBlock {
                    index: piece_index,
                    begin: offset,
                    length,
                })
                .await;
        }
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

    async fn connect_to_new_peers(&mut self) {
        let occupied = self.peers.len() + self.connections.len();
        if occupied >= MAX_PEERS {
            return;
        }

        let to_connect: Vec<SocketAddr> = self
            .known_peers
            .iter()
            .filter(|addr| !self.connected_addrs.contains(addr))
            .take(MAX_PEERS - occupied)
            .copied()
            .collect();

        if !to_connect.is_empty() {
            info!(
                "connecting to {} new peers ({} known, {} connected)",
                to_connect.len(),
                self.known_peers.len(),
                self.peers.len()
            );
        }

        // Let unseen contacts take the next batch even if an entire prefix
        // repeatedly refuses connections. Keep live peers out of the dial set.
        self.known_peers.attempted(&to_connect);
        for addr in to_connect {
            let network = self.network.clone().via(self.known_peers.via(addr));
            let connector = OutboundHandshake::new(self.peer_id, network);
            self.connected_addrs.insert(addr);
            let dial = self
                .trackers
                .peer_task(async move { connector.connect(addr, Duration::from_secs(10)).await });
            self.connections.spawn(async move {
                (
                    addr,
                    dial.await
                        .unwrap_or_else(|| anyhow::bail!("private tracker changed")),
                )
            });
        }
    }

    fn update_peer_count_in_db(&self) {
        let db = self.db.clone();
        let info_hash = self.info_hash;
        let peer_count = self.peers.len() as i32;
        tokio::spawn(async move {
            let _ = db.update_peer_count(&info_hash, peer_count).await;
        });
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

    async fn announce_all(&mut self, event: AnnounceEvent) {
        {
            use futures::StreamExt;
            let responses = self
                .trackers
                .announce(event, self.uploaded, self.downloaded);
            tokio::pin!(responses);
            while let Some(announcement) = responses.next().await {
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
                    self.connected_addrs.clear();
                    self.peer_bitfields.clear();
                    self.pex_state = PexState::new();
                    while self.event_rx.try_recv().is_ok() {}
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
                    let _ = self.db.update_peer_count(&self.info_hash, 0).await;
                    continue;
                };
                let new_peers = resp
                    .peers
                    .iter()
                    .filter(|addr| self.known_peers.learn(**addr, None))
                    .count();
                info!(
                    "tracker tier {tier} responded: interval={}s, {} peers ({} new), {} known total",
                    resp.interval,
                    resp.peers.len(),
                    new_peers,
                    self.known_peers.len(),
                );
                let _ = self
                    .db
                    .update_torrent_announce(&self.info_hash, resp.interval as i32)
                    .await;
            }
        }
        if self.known_peers.is_empty() {
            warn!("no external peers available — this torrent may have no seeders");
        }
        self.log_swarm_summary();
    }

    async fn execute_pex_actions(&self, actions: Vec<PexAction>) {
        for action in actions {
            match action {
                PexAction::SendPex { peer_id, message } => {
                    if let Some(handle) = self.peers.get(&peer_id) {
                        let _ = handle.cmd_tx.send(PeerCommand::SendPex { message }).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0012::AnnounceList;
    use crate::bep::bep_0027::Discovery;

    /// Build a minimal LeechingSwarm for unit testing.
    async fn test_swarm() -> (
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
            6881,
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

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0005_cache() {
        use serde_json::json;
        let (mut swarm, _events, _commands) = test_swarm().await;
        let remote = |port| SocketAddr::from(([10, 0, 0, 1], port));
        let observe = |swarm: &LeechingSwarm| {
            json!({
                "extra":swarm.known_peers.len()-4095,
                "alternate":swarm.known_peers.via(remote(4096)).is_some()
            })
        };
        for port in 1..4096 {
            swarm.discovered(remote(port), swarm.info_hash);
        }
        let mut run = vec![json!({"state":observe(&swarm)})];
        swarm.discovered(remote(4096), [7; 20]);
        run.push(json!({"action":"discover","args":[true],"state":observe(&swarm)}));
        swarm
            .handle_peer_event(PeerEvent::PexReceived {
                peer_id: [1; 20],
                added: vec![(remote(4097), Default::default())],
                dropped: vec![],
            })
            .await;
        run.push(json!({"action":"advertise","args":[],"state":observe(&swarm)}));
        swarm
            .handle_peer_event(PeerEvent::PexReceived {
                peer_id: [1; 20],
                added: vec![],
                dropped: vec![remote(4096)],
            })
            .await;
        run.push(json!({"action":"withdraw","args":[],"state":observe(&swarm)}));
        swarm.discovered(remote(4096), swarm.info_hash);
        run.push(json!({"action":"discover","args":[false],"state":observe(&swarm)}));
        crate::bep::conformance::trace_model("bep_0005_cache", 5, run);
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
        assert!(!swarm.connected_addrs.contains(&success));
        while let Some(dial) = swarm.connections.join_next().await {
            let (addr, result) = dial?;
            assert!(result.is_err());
            swarm.connected_addrs.remove(&addr);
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
            let (addr, result) = dial?;
            if addr == success {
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
            6881,
            1_000_000,
        );
        other
            .begin()
            .await
            .select("https://a.invalid/announce")
            .await;
        swarm.announce_all(AnnounceEvent::Started).await;
        let id = [0x79; 20];
        let mut cmds = add_unchoked_peer(&mut swarm, id);
        let old = swarm.peers[&id].addr;
        swarm.known_peers.learn(old, None);
        swarm.connected_addrs.insert(old);
        swarm.dispatch_request(1, 16384, 4096).await;
        assert!(matches!(
            cmds.try_recv(),
            Ok(PeerCommand::RequestBlock { .. })
        ));
        swarm
            .handle_peer_event(PeerEvent::PexReceived {
                peer_id: id,
                added: vec![("127.0.0.1:6882".parse().unwrap(), Default::default())],
                dropped: vec![old],
            })
            .await;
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
        swarm.announce_all(AnnounceEvent::None).await;
        assert!(swarm.connections.is_empty() && swarm.peers.is_empty());
        assert!(swarm.peer_bitfields.is_empty() && swarm.connected_addrs.is_empty());
        assert!(swarm.known_peers.is_empty() && swarm.event_rx.is_empty());
        assert_eq!(swarm.pending_requests, [(1, 16384, 4096)]);
        assert!(matches!(
            events.try_recv(),
            Ok(SwarmEvent::PeerDisconnected { .. })
        ));
    }

    /// Register a fake peer that has all pieces and is unchoked.
    fn add_unchoked_peer(
        swarm: &mut LeechingSwarm,
        peer_id: [u8; 20],
    ) -> mpsc::Receiver<PeerCommand> {
        let (cmd_tx, cmd_rx) = mpsc::channel(256);
        swarm.peers.insert(
            peer_id,
            LeechingPeerHandle {
                cmd_tx,
                addr: "127.0.0.1:6881".parse().unwrap(),
                choking_us: false,
                allowed_fast: None,
                suggested: None,
                inflight: Vec::new(),
            },
        );
        swarm
            .peer_bitfields
            .insert(peer_id, Bitfield::complete(swarm.piece_count));
        cmd_rx
    }

    #[tokio::test]
    async fn fast_choke_preserves_requests_and_grants_are_never_availability() {
        let (mut swarm, _events, _commands) = test_swarm().await;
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
    /// pipeline doesn't stall after MAX_INFLIGHT_PER_PEER blocks.
    #[tokio::test]
    async fn block_downloaded_decrements_inflight() {
        let (mut swarm, _evt_rx, _cmd_tx) = test_swarm().await;
        let peer_id = [0x01; 20];
        let _cmd_rx = add_unchoked_peer(&mut swarm, peer_id);

        // Dispatch MAX_INFLIGHT_PER_PEER requests to saturate the peer.
        for i in 0..MAX_INFLIGHT_PER_PEER as u32 {
            swarm.dispatch_request(0, i * 16384, 16384).await;
        }
        assert_eq!(swarm.peers[&peer_id].inflight.len(), MAX_INFLIGHT_PER_PEER);

        // Next request should be buffered because the peer is full.
        swarm
            .dispatch_request(0, MAX_INFLIGHT_PER_PEER as u32 * 16384, 16384)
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
            MAX_INFLIGHT_PER_PEER,
            "retried request should re-saturate the peer"
        );

        // The first block already arrived. Include the extra queued block.
        for i in 1..=MAX_INFLIGHT_PER_PEER as u32 {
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
        // MAX_INFLIGHT_PER_PEER blocks against MAX_INFLIGHT_PER_PEER inflight,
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
    }
}
