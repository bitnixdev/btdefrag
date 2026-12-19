// Per-torrent swarm manager for downloading (leeching).
//
// Follows SwarmManager pattern but connects outbound to peers and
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

use crate::db::own::OwnDb;
use crate::protocol::peer::{ManagerCommand, PeerConnection, PeerEvent};
use crate::protocol::pex::{PexAction, PexEvent, PexState};
use crate::swarm::connector::OutboundConnector;
use crate::swarm::manager::IncomingPeer;
use crate::tracker::announce_list::{AnnounceList, AnnounceOutcome};
use crate::tracker::http::TrackerClient;
use crate::tracker::{AnnounceEvent, AnnounceRequest};

const PEER_CHANNEL_SIZE: usize = 64;
const MAX_PEERS: usize = 30;
const CONNECT_INTERVAL: Duration = Duration::from_secs(30);
const MAX_INFLIGHT_PER_PEER: usize = 10;

/// Count set bits in a bitfield.
fn count_bits(bitfield: &[u8]) -> u32 {
    bitfield.iter().map(|b| b.count_ones()).sum()
}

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
    cmd_tx: mpsc::Sender<ManagerCommand>,
    addr: SocketAddr,
    choking_us: bool,
    inflight: Vec<InFlight>,
}

/// Registration message sent from outbound connection tasks back to the main loop.
struct OutboundPeerReady {
    peer_id: [u8; 20],
    addr: SocketAddr,
    cmd_tx: mpsc::Sender<ManagerCommand>,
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

pub struct LeechingSwarmManager {
    pub verified: VerifiedPieces,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    tracker_client: Arc<TrackerClient>,
    announce_list: AnnounceList,
    db: OwnDb,
    listen_port: u16,
    cancel: CancellationToken,
    incoming_rx: mpsc::Receiver<IncomingPeer>,
    peers: HashMap<[u8; 20], LeechingPeerHandle>,
    event_tx: mpsc::Sender<PeerEvent>,
    event_rx: mpsc::Receiver<PeerEvent>,
    piece_count: u32,
    peer_bitfields: HashMap<[u8; 20], Vec<u8>>,
    peer_availability: HashMap<u32, u16>,
    swarm_event_tx: mpsc::Sender<SwarmEvent>,
    swarm_command_rx: mpsc::Receiver<SwarmCommand>,
    known_peers: Vec<SocketAddr>,
    connected_addrs: std::collections::HashSet<SocketAddr>,
    left: u64,
    uploaded: u64,
    downloaded: u64,
    outbound_ready_tx: mpsc::Sender<OutboundPeerReady>,
    outbound_ready_rx: mpsc::Receiver<OutboundPeerReady>,
    /// BEP 52: torrent version — determines v2 upgrade bit in outgoing handshakes.
    meta_version: crate::torrent::v2::TorrentVersion,
    /// BEP 7: session-stable key for tracker correlation across address families.
    key: u32,
    /// Block requests that couldn't be dispatched (no eligible peer yet).
    pending_requests: VecDeque<(u32, u32, u32)>,
    /// BEP 11: PEX state machine for generating peer exchange messages.
    pex_state: PexState,
}

impl LeechingSwarmManager {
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
        meta_version: crate::torrent::v2::TorrentVersion,
    ) -> Self {
        let (event_tx, event_rx) = mpsc::channel(256);
        let (outbound_ready_tx, outbound_ready_rx) = mpsc::channel(64);
        Self {
            info_hash,
            peer_id,
            tracker_client,
            announce_list,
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
            peer_availability: HashMap::new(),
            swarm_event_tx,
            swarm_command_rx,
            known_peers: Vec::new(),
            connected_addrs: std::collections::HashSet::new(),
            left,
            uploaded: 0,
            downloaded: 0,
            outbound_ready_tx,
            outbound_ready_rx,
            meta_version,
            key: rand::random(),
            pending_requests: VecDeque::new(),
            pex_state: PexState::new(),
        }
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Get peer availability count for a piece.
    pub fn piece_availability(&self, piece_index: u32) -> u16 {
        self.peer_availability
            .get(&piece_index)
            .copied()
            .unwrap_or(0)
    }

    /// Run the leeching swarm manager loop. Blocks until cancelled or shutdown.
    pub async fn run(mut self) {
        let hash_hex = hex::encode(self.info_hash);
        info!(
            "leeching swarm starting for {} ({} trackers, {} pieces)",
            hash_hex,
            self.announce_list.url_count(),
            self.piece_count
        );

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
                Some(ready) = self.outbound_ready_rx.recv() => {
                    self.register_outbound_peer(ready).await;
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
                _ = pex_timer.tick() => {
                    let actions = self.pex_state.apply(PexEvent::Tick);
                    self.execute_pex_actions(actions).await;
                }
            }
        }

        // Send Stopped announce
        self.announce_all(AnnounceEvent::Stopped).await;

        // Shut down all peers
        for (_pid, handle) in self.peers.drain() {
            let _ = handle.cmd_tx.send(ManagerCommand::Shutdown).await;
        }
    }

    /// Register an outbound peer that connected successfully from a spawned task.
    async fn register_outbound_peer(&mut self, ready: OutboundPeerReady) {
        if self.peers.contains_key(&ready.peer_id) {
            info!("outbound peer {} already registered, skipping", ready.addr);
            return;
        }

        self.peers.insert(
            ready.peer_id,
            LeechingPeerHandle {
                cmd_tx: ready.cmd_tx,
                addr: ready.addr,
                choking_us: true,
                inflight: Vec::new(),
            },
        );

        info!(
            "outbound peer {} registered (peer_id={}), {} peers total",
            ready.addr,
            hex::encode(ready.peer_id),
            self.peers.len()
        );

        self.update_peer_count_in_db();

        let _ = self
            .swarm_event_tx
            .send(SwarmEvent::PeerConnected {
                info_hash: self.info_hash,
            })
            .await;
    }

    async fn handle_incoming_peer(&mut self, incoming: IncomingPeer) {
        let IncomingPeer {
            stream,
            addr,
            peer_id: remote_peer_id,
            supports_extensions,
        } = incoming;

        if self.peers.contains_key(&remote_peer_id) {
            return;
        }

        let (cmd_tx, cmd_rx) = mpsc::channel(PEER_CHANNEL_SIZE);
        let peer_conn = PeerConnection::new_leeching(
            remote_peer_id,
            addr,
            stream,
            self.event_tx.clone(),
            cmd_rx,
            supports_extensions,
            Some(self.listen_port),
        );

        self.peers.insert(
            remote_peer_id,
            LeechingPeerHandle {
                cmd_tx: cmd_tx.clone(),
                addr,
                choking_us: true,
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

        tokio::spawn(async move {
            if let Err(e) = peer_conn.run().await {
                debug!("leeching peer error for {addr}: {e}");
            }
        });

        // Send Interested to new peer
        let _ = cmd_tx.send(ManagerCommand::SendInterested).await;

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
                    flags: crate::protocol::pex::PeerFlags::default(),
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
                    // Remove from bitfields and update availability
                    if let Some(bitfield) = self.peer_bitfields.remove(&peer_id) {
                        self.remove_availability(&bitfield);
                    }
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
                let have_count = count_bits(&bitfield);
                if let Some(handle) = self.peers.get(&peer_id) {
                    info!(
                        "peer {} sent bitfield: has {}/{} pieces",
                        handle.addr, have_count, self.piece_count
                    );
                }
                self.add_availability(&bitfield);
                self.peer_bitfields.insert(peer_id, bitfield);
                self.retry_pending_requests().await;
            }
            PeerEvent::PeerHave {
                peer_id,
                piece_index,
            } => {
                // Update stored bitfield
                if let Some(bf) = self.peer_bitfields.get_mut(&peer_id) {
                    let byte_idx = piece_index as usize / 8;
                    let bit_idx = 7 - (piece_index as usize % 8);
                    if byte_idx < bf.len() {
                        bf[byte_idx] |= 1 << bit_idx;
                    }
                } else {
                    // Create bitfield if we didn't get one
                    let num_bytes = (self.piece_count as usize).div_ceil(8);
                    let mut bf = vec![0u8; num_bytes];
                    let byte_idx = piece_index as usize / 8;
                    let bit_idx = 7 - (piece_index as usize % 8);
                    if byte_idx < bf.len() {
                        bf[byte_idx] |= 1 << bit_idx;
                    }
                    self.peer_bitfields.insert(peer_id, bf);
                }
                *self.peer_availability.entry(piece_index).or_insert(0) += 1;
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
                    handle.choking_us = true;
                    self.pending_requests
                        .extend(handle.inflight.drain(..).map(|r| r.block));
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
                    if extensions.contains_key("ut_pex") {
                        self.pex_state.register_pex_peer(peer_id);
                    }
                    if upload_only == Some(true) {
                        self.pex_state.apply(PexEvent::PeerFlagsUpdated {
                            addr: handle.addr,
                            flags: crate::protocol::pex::PeerFlags {
                                is_seed: true,
                                ..Default::default()
                            },
                        });
                    }
                }
            }
            // BEP 6 Fast Extension events — logged and ignored for now
            PeerEvent::PeerHaveAll { peer_id } => {
                // Treat as having all pieces: create a full bitfield
                let num_bytes = (self.piece_count as usize).div_ceil(8);
                let bf = vec![0xFFu8; num_bytes];
                self.add_availability(&bf);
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
                if let Some(handle) = self.peers.get(&peer_id) {
                    debug!("peer {} sent HaveNone", handle.addr);
                }
            }
            PeerEvent::SuggestPiece {
                peer_id,
                piece_index,
            } => {
                if let Some(handle) = self.peers.get(&peer_id) {
                    debug!(
                        "peer {} suggested piece {} (ignored)",
                        handle.addr, piece_index
                    );
                }
            }
            PeerEvent::RequestRejected {
                peer_id,
                index,
                begin,
                length,
            } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    debug!("peer {} rejected request for piece {}", handle.addr, index);
                    if let Some(i) = handle
                        .inflight
                        .iter()
                        .position(|r| r.block == (index, begin, length))
                    {
                        self.pending_requests
                            .push_back(handle.inflight.swap_remove(i).block);
                    }
                }
            }
            PeerEvent::PeerAllowedFast {
                peer_id,
                piece_index,
            } => {
                if let Some(handle) = self.peers.get(&peer_id) {
                    debug!(
                        "peer {} allowed fast piece {} (ignored)",
                        handle.addr, piece_index
                    );
                }
            }
            // BEP 11 PEX — leeching manager uses PEX for peer discovery
            PeerEvent::PexReceived {
                peer_id,
                added,
                dropped,
                ..
            } => {
                debug!(
                    "peer {} sent PEX: {} added, {} dropped",
                    hex::encode(peer_id),
                    added.len(),
                    dropped.len()
                );
                for (addr, _flags) in added {
                    if !self.connected_addrs.contains(&addr) && !self.known_peers.contains(&addr) {
                        self.known_peers.push(addr);
                    }
                }
                for addr in dropped {
                    self.known_peers.retain(|a| a != &addr);
                }
            }
            // BEP 5 DHT port — logged and ignored for now
            PeerEvent::DhtPort { peer_id, port } => {
                debug!(
                    "peer {} sent DHT port {} (ignored)",
                    hex::encode(peer_id),
                    port
                );
            }
            // BEP 9 ut_metadata events — logged and ignored for leeching manager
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
            // BEP 52 v2 hash events — logged and ignored for now
            PeerEvent::HashRequestReceived { peer_id, .. } => {
                debug!(
                    "peer {} sent hash request (ignored in leeching manager)",
                    hex::encode(peer_id)
                );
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
                    peer.cmd_tx.try_send(ManagerCommand::CancelBlock {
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
    /// Capacity-aware: computes available slots across all unchoked peers and
    /// only retries that many requests. The rest stay buffered, avoiding O(n)
    /// iteration over potentially hundreds of thousands of pending requests.
    async fn retry_pending_requests(&mut self) {
        if self.pending_requests.is_empty() {
            return;
        }

        // Compute total available slots across all unchoked peers.
        let available_capacity: usize = self
            .peers
            .values()
            .filter(|h| !h.choking_us)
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

    fn add_availability(&mut self, bitfield: &[u8]) {
        for piece_idx in 0..self.piece_count {
            let byte_idx = piece_idx as usize / 8;
            let bit_idx = 7 - (piece_idx as usize % 8);
            if byte_idx < bitfield.len() && (bitfield[byte_idx] & (1 << bit_idx)) != 0 {
                *self.peer_availability.entry(piece_idx).or_insert(0) += 1;
            }
        }
    }

    fn remove_availability(&mut self, bitfield: &[u8]) {
        for piece_idx in 0..self.piece_count {
            let byte_idx = piece_idx as usize / 8;
            let bit_idx = 7 - (piece_idx as usize % 8);
            if byte_idx < bitfield.len()
                && (bitfield[byte_idx] & (1 << bit_idx)) != 0
                && let Some(count) = self.peer_availability.get_mut(&piece_idx)
            {
                *count = count.saturating_sub(1);
            }
        }
    }

    /// Find an unchoked peer that has the given piece and dispatch a block request.
    async fn dispatch_request(&mut self, piece_index: u32, offset: u32, length: u32) {
        if self.verified.contains(piece_index) {
            return;
        }
        // Find an unchoked peer with capacity
        let target_peer = self
            .peers
            .iter()
            .filter(|(pid, handle)| {
                !handle.choking_us
                    && handle.inflight.len() < MAX_INFLIGHT_PER_PEER
                    && self.peer_has_piece(pid, piece_index)
            })
            .min_by_key(|(_, handle)| handle.inflight.len())
            .map(|(pid, _)| *pid);

        if let Some(handle) = target_peer.and_then(|pid| self.peers.get_mut(&pid)) {
            if handle
                .cmd_tx
                .send(ManagerCommand::RequestBlock {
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
                .send(ManagerCommand::CancelBlock {
                    index: piece_index,
                    begin: offset,
                    length,
                })
                .await;
        }
    }

    fn peer_has_piece(&self, peer_id: &[u8; 20], piece_index: u32) -> bool {
        if let Some(bf) = self.peer_bitfields.get(peer_id) {
            let byte_idx = piece_index as usize / 8;
            let bit_idx = 7 - (piece_index as usize % 8);
            byte_idx < bf.len() && (bf[byte_idx] & (1 << bit_idx)) != 0
        } else {
            false
        }
    }

    async fn connect_to_new_peers(&mut self) {
        if self.peers.len() >= MAX_PEERS {
            return;
        }

        let to_connect: Vec<SocketAddr> = self
            .known_peers
            .iter()
            .filter(|addr| !self.connected_addrs.contains(addr))
            .take(MAX_PEERS - self.peers.len())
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

        for addr in to_connect {
            let connector_peer_id = self.peer_id;
            let connector_info_hash = self.info_hash;
            let connector_meta_version = self.meta_version;
            let event_tx = self.event_tx.clone();
            let outbound_ready_tx = self.outbound_ready_tx.clone();

            // Track the address so we don't try again while connecting
            self.connected_addrs.insert(addr);

            let listen_port = self.listen_port;
            tokio::spawn(async move {
                let connector = OutboundConnector::new(connector_peer_id, connector_info_hash)
                    .with_v2_upgrade(
                        connector_meta_version == crate::torrent::v2::TorrentVersion::Hybrid,
                    );
                match connector.connect(addr, Duration::from_secs(10)).await {
                    Ok((stream, remote_peer_id, supports_extensions)) => {
                        let (cmd_tx, cmd_rx) = mpsc::channel(PEER_CHANNEL_SIZE);
                        let peer_conn = PeerConnection::new_leeching(
                            remote_peer_id,
                            addr,
                            stream,
                            event_tx,
                            cmd_rx,
                            supports_extensions,
                            Some(listen_port),
                        );

                        // Send Interested immediately
                        let _ = cmd_tx.send(ManagerCommand::SendInterested).await;

                        // Register the peer handle in the main loop so dispatch_request can use it
                        let _ = outbound_ready_tx
                            .send(OutboundPeerReady {
                                peer_id: remote_peer_id,
                                addr,
                                cmd_tx,
                            })
                            .await;

                        // Run the peer connection (blocks until disconnect)
                        if let Err(e) = peer_conn.run().await {
                            debug!("outbound peer error for {addr}: {e}");
                        }
                    }
                    Err(e) => {
                        info!("outbound connect to {addr} failed: {e}");
                    }
                }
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
        // BEP 12: process tiers sequentially, all URLs in each tier before next tier.
        let urls: Vec<(usize, String)> = self
            .announce_list
            .iter_urls()
            .map(|(tier, url)| (tier, url.to_string()))
            .collect();

        for (tier_idx, tracker_url) in urls {
            let req = AnnounceRequest {
                tracker_url: tracker_url.clone(),
                info_hash: self.info_hash,
                peer_id: self.peer_id,
                port: self.listen_port,
                uploaded: self.uploaded,
                downloaded: self.downloaded,
                left: self.left,
                event,
                compact: true,
                key: self.key,
                numwant: Some(200),
            };

            match self.tracker_client.announce(&req).await {
                Ok(resp) => {
                    let new_peers: Vec<_> = resp
                        .peers
                        .iter()
                        .filter(|addr| !self.known_peers.contains(addr))
                        .copied()
                        .collect();
                    info!(
                        "tracker {} (tier {}) responded: interval={}s, {} peers ({} new), {} known total",
                        tracker_url,
                        tier_idx,
                        resp.interval,
                        resp.peers.len(),
                        new_peers.len(),
                        self.known_peers.len() + new_peers.len(),
                    );
                    self.announce_list
                        .apply(AnnounceOutcome::Success { url: tracker_url });
                    for peer_addr in new_peers {
                        self.known_peers.push(peer_addr);
                    }
                    let _ = self
                        .db
                        .update_torrent_announce(&self.info_hash, resp.interval as i32)
                        .await;
                }
                Err(e) => {
                    warn!(
                        "tracker announce to {} (tier {}) failed: {e}",
                        tracker_url, tier_idx
                    );
                    self.announce_list
                        .apply(AnnounceOutcome::Failure { url: tracker_url });
                }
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
                        let _ = handle
                            .cmd_tx
                            .send(ManagerCommand::SendPex { message })
                            .await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::torrent::v2::TorrentVersion;
    use crate::tracker::announce_list::AnnounceList;

    /// Build a minimal LeechingSwarmManager for unit testing.
    async fn test_manager() -> (
        LeechingSwarmManager,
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

        let mgr = LeechingSwarmManager::new(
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
            TorrentVersion::V1Only,
        );

        (mgr, swarm_event_rx, swarm_command_tx)
    }

    /// Register a fake peer that has all pieces and is unchoked.
    fn add_unchoked_peer(
        mgr: &mut LeechingSwarmManager,
        peer_id: [u8; 20],
    ) -> mpsc::Receiver<ManagerCommand> {
        let (cmd_tx, cmd_rx) = mpsc::channel(256);
        mgr.peers.insert(
            peer_id,
            LeechingPeerHandle {
                cmd_tx,
                addr: "127.0.0.1:6881".parse().unwrap(),
                choking_us: false,
                inflight: Vec::new(),
            },
        );
        // Bitfield with all 16 pieces set: 2 bytes, all bits on.
        mgr.peer_bitfields.insert(peer_id, vec![0xFF, 0xFF]);
        cmd_rx
    }

    /// Regression test: BlockDownloaded must decrement inflight so the request
    /// pipeline doesn't stall after MAX_INFLIGHT_PER_PEER blocks.
    #[tokio::test]
    async fn block_downloaded_decrements_inflight() {
        let (mut mgr, _evt_rx, _cmd_tx) = test_manager().await;
        let peer_id = [0x01; 20];
        let _cmd_rx = add_unchoked_peer(&mut mgr, peer_id);

        // Dispatch MAX_INFLIGHT_PER_PEER requests to saturate the peer.
        for i in 0..MAX_INFLIGHT_PER_PEER as u32 {
            mgr.dispatch_request(0, i * 16384, 16384).await;
        }
        assert_eq!(mgr.peers[&peer_id].inflight.len(), MAX_INFLIGHT_PER_PEER);

        // Next request should be buffered because the peer is full.
        mgr.dispatch_request(0, MAX_INFLIGHT_PER_PEER as u32 * 16384, 16384)
            .await;
        assert_eq!(
            mgr.pending_requests.len(),
            1,
            "request should be buffered when peer is full"
        );

        // Simulate receiving one block — must free a slot.
        mgr.handle_peer_event(PeerEvent::BlockDownloaded {
            peer_id,
            piece_index: 0,
            offset: 0,
            data: vec![0u8; 16384],
        })
        .await;

        // The buffered request should have been retried and dispatched
        // (decrement freed a slot, retry filled it back up).
        assert_eq!(
            mgr.pending_requests.len(),
            0,
            "pending request should be dispatched after inflight slot freed"
        );
        assert_eq!(
            mgr.peers[&peer_id].inflight.len(),
            MAX_INFLIGHT_PER_PEER,
            "retried request should re-saturate the peer"
        );

        // The first block already arrived. Include the extra queued block.
        for i in 1..=MAX_INFLIGHT_PER_PEER as u32 {
            mgr.handle_peer_event(PeerEvent::BlockDownloaded {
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
            mgr.peers[&peer_id].inflight.len(),
            0,
            "inflight must reach 0 after all blocks received"
        );

        // New requests should dispatch successfully (not get buffered).
        mgr.dispatch_request(1, 0, 16384).await;
        assert_eq!(
            mgr.peers[&peer_id].inflight.len(),
            1,
            "new request should dispatch after drain"
        );
        assert_eq!(
            mgr.pending_requests.len(),
            0,
            "request should not be buffered"
        );
    }

    #[tokio::test]
    async fn disconnect_reassigns_only_outstanding_blocks() {
        let (mut mgr, mut events, _commands) = test_manager().await;
        let peer = [1; 20];
        let _first = add_unchoked_peer(&mut mgr, peer);
        mgr.dispatch_request(3, 0, 16384).await;
        mgr.dispatch_request(3, 16384, 1024).await;
        for _ in 0..2 {
            mgr.handle_peer_event(PeerEvent::BlockDownloaded {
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
        let mut second = add_unchoked_peer(&mut mgr, [2; 20]);
        mgr.handle_peer_event(PeerEvent::Disconnected { peer_id: peer })
            .await;
        assert!(matches!(
            second.try_recv(),
            Ok(ManagerCommand::RequestBlock {
                index: 3,
                begin: 16384,
                length: 1024
            })
        ));
        assert!(second.try_recv().is_err());
    }

    #[tokio::test]
    async fn silent_peer_releases_stale_requests_only() {
        let (mut mgr, _events, _commands) = test_manager().await;
        let peer = [7; 20];
        let mut commands = add_unchoked_peer(&mut mgr, peer);
        tokio::time::pause();
        mgr.dispatch_request(3, 0, 16384).await;
        tokio::time::advance(Duration::from_secs(61)).await;
        mgr.dispatch_request(3, 16384, 1024).await;
        mgr.expire_requests();
        assert_eq!(mgr.pending_requests, [(3, 0, 16384)]);
        assert_eq!(mgr.peers[&peer].inflight[0].block, (3, 16384, 1024));
        mgr.retry_pending_requests().await;
        assert!(matches!(
            commands.try_recv(),
            Ok(ManagerCommand::RequestBlock { begin: 0, .. })
        ));
        assert!(matches!(
            commands.try_recv(),
            Ok(ManagerCommand::RequestBlock { begin: 16384, .. })
        ));
        assert!(matches!(
            commands.try_recv(),
            Ok(ManagerCommand::CancelBlock {
                index: 3,
                begin: 0,
                length: 16384
            })
        ));
        assert!(matches!(
            commands.try_recv(),
            Ok(ManagerCommand::RequestBlock {
                index: 3,
                begin: 0,
                length: 16384
            })
        ));
    }

    #[tokio::test]
    async fn verified_ranges_skip_buffered_and_new_requests_without_starving_later_pieces() {
        let (mut mgr, _events, _commands) = test_manager().await;
        for i in 0..20 {
            mgr.dispatch_request(3, i * 16384, 16384).await;
        }
        mgr.dispatch_request(4, 0, 8192).await;
        let verified = mgr.verified.clone();
        verified.mark(3);
        let mut commands = add_unchoked_peer(&mut mgr, [2; 20]);
        mgr.retry_pending_requests().await;
        mgr.dispatch_request(3, 0, 16384).await;
        assert!(matches!(
            commands.try_recv(),
            Ok(ManagerCommand::RequestBlock {
                index: 4,
                begin: 0,
                length: 8192
            })
        ));
        assert!(commands.try_recv().is_err());
    }
}
