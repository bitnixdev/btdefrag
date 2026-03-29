// Per-torrent swarm management.
//
// One SwarmManager per actively-seeded torrent. Manages peer connections,
// tracker announces, and choking decisions.

use log::{debug, info, warn};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;

use crate::db::own::OwnDb;
use crate::protocol::peer::{ManagerCommand, PeerConnection, PeerEvent};
use crate::protocol::pex::{PexAction, PexEvent, PexState};
use crate::storage::piece_reader::{PieceReader, TorrentLayout};
use crate::swarm::choking::{ChokingAlgorithm, PeerStats};
use crate::torrent::merkle::Hash256;
use crate::torrent::v2::TorrentVersion;
use crate::tracker::announce_list::{AnnounceList, AnnounceOutcome};
use crate::tracker::http::TrackerClient;
use crate::tracker::{AnnounceEvent, AnnounceRequest};

const CHOKING_INTERVAL: Duration = Duration::from_secs(10);
const PEER_CHANNEL_SIZE: usize = 64;

/// Handle to send commands to a connected peer.
struct PeerHandle {
    cmd_tx: mpsc::Sender<ManagerCommand>,
    stats: PeerStats,
    addr: SocketAddr,
}

/// Incoming peer connection to be handled by a swarm manager.
pub struct IncomingPeer {
    pub stream: TcpStream,
    pub addr: SocketAddr,
    pub peer_id: [u8; 20],
    pub supports_extensions: bool,
}

pub struct SwarmManager {
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    layout: Arc<TorrentLayout>,
    piece_reader: PieceReader,
    tracker_client: Arc<TrackerClient>,
    announce_list: AnnounceList,
    db: OwnDb,
    listen_port: u16,
    cancel: CancellationToken,
    incoming_rx: mpsc::Receiver<IncomingPeer>,
    peers: HashMap<[u8; 20], PeerHandle>,
    choking: ChokingAlgorithm,
    event_tx: mpsc::Sender<PeerEvent>,
    event_rx: mpsc::Receiver<PeerEvent>,
    uploaded_total: u64,
    have_bitfield: Vec<u8>,
    left: u64,
    /// BEP 9: raw info dict bytes for serving metadata to peers.
    info_metadata: Option<Arc<Vec<u8>>>,
    /// BEP 52: torrent version.
    meta_version: TorrentVersion,
    /// BEP 52: piece layer hashes keyed by pieces_root, for serving hash requests.
    piece_layers: HashMap<Hash256, Vec<Hash256>>,
    /// BEP 7: session-stable key for tracker correlation across address families.
    key: u32,
    /// BEP 11: PEX state machine for generating peer exchange messages.
    pex_state: PexState,
}

impl SwarmManager {
    pub fn new(
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        layout: TorrentLayout,
        piece_reader: PieceReader,
        tracker_client: Arc<TrackerClient>,
        announce_list: AnnounceList,
        db: OwnDb,
        listen_port: u16,
        cancel: CancellationToken,
        incoming_rx: mpsc::Receiver<IncomingPeer>,
        have_bitfield: Vec<u8>,
        left: u64,
        info_metadata: Option<Arc<Vec<u8>>>,
        meta_version: TorrentVersion,
        piece_layers: HashMap<Hash256, Vec<Hash256>>,
    ) -> Self {
        let (event_tx, event_rx) = mpsc::channel(256);
        Self {
            info_hash,
            peer_id,
            layout: Arc::new(layout),
            piece_reader,
            tracker_client,
            announce_list,
            db,
            listen_port,
            cancel,
            incoming_rx,
            peers: HashMap::new(),
            choking: ChokingAlgorithm::new(4),
            event_tx,
            event_rx,
            uploaded_total: 0,
            have_bitfield,
            left,
            info_metadata,
            meta_version,
            piece_layers,
            key: rand::random(),
            pex_state: PexState::new(),
        }
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Run the swarm manager loop. Blocks until cancelled.
    pub async fn run(mut self) {
        // Send Started announce to all trackers
        self.announce_all(AnnounceEvent::Started).await;

        let mut choking_timer = interval(CHOKING_INTERVAL);
        choking_timer.tick().await; // consume immediate tick

        let tracker_interval = Duration::from_secs(1800);
        let mut announce_timer = tokio::time::interval(tracker_interval);
        announce_timer.tick().await;

        let mut pex_timer = interval(Duration::from_secs(60));
        pex_timer.tick().await;

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    info!("swarm manager shutting down for {}", hex::encode(self.info_hash));
                    break;
                }
                Some(incoming) = self.incoming_rx.recv() => {
                    self.handle_incoming_peer(incoming).await;
                }
                Some(event) = self.event_rx.recv() => {
                    self.handle_peer_event(event).await;
                }
                _ = choking_timer.tick() => {
                    self.run_choking_round();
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

        // State is managed by the coordinator — don't update here,
        // as the coordinator may have already restarted a new swarm.
    }

    async fn handle_incoming_peer(&mut self, incoming: IncomingPeer) {
        let IncomingPeer {
            stream,
            addr,
            peer_id: remote_peer_id,
            supports_extensions,
        } = incoming;

        if self.peers.contains_key(&remote_peer_id) {
            debug!("duplicate peer connection from {addr}, dropping");
            return;
        }

        let (cmd_tx, cmd_rx) = mpsc::channel(PEER_CHANNEL_SIZE);
        let stats = PeerStats {
            peer_id: remote_peer_id,
            interested: false,
            uploaded_since_last_round: 0,
            connected_at: Instant::now(),
        };

        let peer_conn = PeerConnection::new(
            remote_peer_id,
            addr,
            stream,
            self.layout.clone(),
            self.piece_reader.clone(),
            self.have_bitfield.clone(),
            self.event_tx.clone(),
            cmd_rx,
            supports_extensions,
            Some(self.listen_port),
            self.info_metadata.clone(),
            self.is_partial_seed(),
        );

        self.peers.insert(
            remote_peer_id,
            PeerHandle {
                cmd_tx,
                stats,
                addr,
            },
        );

        // Spawn the peer connection task
        tokio::spawn(async move {
            if let Err(e) = peer_conn.run().await {
                debug!("peer connection error for {addr}: {e}");
            }
        });

        debug!(
            "accepted peer {} for torrent {}",
            addr,
            hex::encode(self.info_hash)
        );
    }

    async fn handle_peer_event(&mut self, event: PeerEvent) {
        match event {
            PeerEvent::Connected { peer_id, addr } => {
                self.pex_state.apply(PexEvent::PeerConnected {
                    addr,
                    flags: crate::protocol::pex::PeerFlags::default(),
                });
                let _ = peer_id; // suppress unused warning
            }
            PeerEvent::Interested { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    handle.stats.interested = true;
                }
            }
            PeerEvent::NotInterested { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    handle.stats.interested = false;
                }
            }
            PeerEvent::Disconnected { peer_id } => {
                if let Some(handle) = self.peers.remove(&peer_id) {
                    debug!("peer {} disconnected", handle.addr);
                    self.pex_state.apply(PexEvent::PeerDisconnected { addr: handle.addr });
                    self.pex_state.unregister_pex_peer(&peer_id);
                }
            }
            PeerEvent::BlockUploaded { peer_id, bytes } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    handle.stats.uploaded_since_last_round += bytes as u64;
                }
                self.uploaded_total += bytes as u64;
                // Persist upload stats periodically (on each block for now)
                let _ = self
                    .db
                    .update_torrent_uploaded(&self.info_hash, self.uploaded_total)
                    .await;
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
                    // BEP 11: register PEX peer if they support ut_pex
                    if extensions.contains_key("ut_pex") {
                        self.pex_state.register_pex_peer(peer_id);
                    }
                    // Feed upload_only flag update to PEX state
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
            // Leeching events — not applicable for seeding swarm manager
            PeerEvent::BlockDownloaded { .. }
            | PeerEvent::PeerBitfield { .. }
            | PeerEvent::PeerHave { .. }
            | PeerEvent::PeerChoked { .. }
            | PeerEvent::PeerUnchoked { .. } => {}
            // BEP 6 Fast Extension events — logged and ignored for now
            PeerEvent::PeerHaveAll { peer_id } => {
                debug!("peer {} sent HaveAll (ignored in seeding manager)", hex::encode(peer_id));
            }
            PeerEvent::PeerHaveNone { peer_id } => {
                debug!("peer {} sent HaveNone (ignored in seeding manager)", hex::encode(peer_id));
            }
            PeerEvent::SuggestPiece { peer_id, piece_index } => {
                debug!("peer {} suggested piece {} (ignored)", hex::encode(peer_id), piece_index);
            }
            PeerEvent::RequestRejected { peer_id, index, .. } => {
                debug!("peer {} rejected request for piece {} (ignored in seeding manager)", hex::encode(peer_id), index);
            }
            PeerEvent::PeerAllowedFast { peer_id, piece_index } => {
                debug!("peer {} allowed fast piece {} (ignored in seeding manager)", hex::encode(peer_id), piece_index);
            }
            // BEP 11 PEX — seeding manager doesn't need peer discovery
            PeerEvent::PexReceived { peer_id, .. } => {
                debug!("peer {} sent PEX (ignored in seeding manager)", hex::encode(peer_id));
            }
            // BEP 5 DHT port — logged and ignored for now
            PeerEvent::DhtPort { peer_id, port } => {
                debug!("peer {} sent DHT port {} (ignored)", hex::encode(peer_id), port);
            }
            // BEP 9 ut_metadata events — logged and ignored for seeding manager
            PeerEvent::MetadataRequest { peer_id, piece } => {
                debug!("peer {} requested metadata piece {} (handled by peer connection)", hex::encode(peer_id), piece);
            }
            PeerEvent::MetadataData { peer_id, piece, .. } => {
                debug!("peer {} sent metadata piece {} (ignored in seeding manager)", hex::encode(peer_id), piece);
            }
            PeerEvent::MetadataRejected { peer_id, piece } => {
                debug!("peer {} rejected metadata piece {} (ignored in seeding manager)", hex::encode(peer_id), piece);
            }
            // BEP 52 v2 hash events
            PeerEvent::HashRequestReceived { peer_id, pieces_root, base_layer, index, length, proof_layers } => {
                if let Some(layer_hashes) = self.piece_layers.get(&pieces_root) {
                    // Serve the requested hashes from our stored piece layer.
                    // For base_layer == 0 (piece layer) requests, we return the
                    // requested range of piece-layer hashes directly.
                    let start = index as usize;
                    let end = (start + length as usize).min(layer_hashes.len());
                    if start < layer_hashes.len() {
                        let hashes_bytes: Vec<u8> = layer_hashes[start..end]
                            .iter()
                            .flat_map(|h| h.to_vec())
                            .collect();
                        if let Some(handle) = self.peers.get(&peer_id) {
                            let _ = handle.cmd_tx.send(ManagerCommand::SendHashes {
                                pieces_root, base_layer, index, length, proof_layers, hashes: hashes_bytes,
                            }).await;
                        }
                    } else {
                        if let Some(handle) = self.peers.get(&peer_id) {
                            let _ = handle.cmd_tx.send(ManagerCommand::SendHashReject {
                                pieces_root, base_layer, index, length, proof_layers,
                            }).await;
                        }
                    }
                } else {
                    if let Some(handle) = self.peers.get(&peer_id) {
                        let _ = handle.cmd_tx.send(ManagerCommand::SendHashReject {
                            pieces_root, base_layer, index, length, proof_layers,
                        }).await;
                    }
                }
            }
            PeerEvent::HashesReceived { peer_id, .. } => {
                debug!("peer {} sent hashes (ignored in seeding manager)", hex::encode(peer_id));
            }
            PeerEvent::HashRejectReceived { peer_id, .. } => {
                debug!("peer {} sent hash reject (ignored in seeding manager)", hex::encode(peer_id));
            }
        }
    }

    fn run_choking_round(&mut self) {
        let mut all_stats: Vec<PeerStats> =
            self.peers.values().map(|h| h.stats.clone()).collect();

        let unchoked_ids = self.choking.select_unchoked(&mut all_stats);

        for (pid, handle) in &self.peers {
            let should_unchoke = unchoked_ids.contains(pid);
            let cmd = if should_unchoke {
                ManagerCommand::Unchoke
            } else {
                ManagerCommand::Choke
            };
            let tx = handle.cmd_tx.clone();
            tokio::spawn(async move {
                let _ = tx.send(cmd).await;
            });
        }

        // Sync back reset counters
        for stats in &all_stats {
            if let Some(handle) = self.peers.get_mut(&stats.peer_id) {
                handle.stats.uploaded_since_last_round = stats.uploaded_since_last_round;
            }
        }

        // Update peer_count in DB so list_torrents can read it directly
        let peer_count = self.peers.len() as i32;
        let db = self.db.clone();
        let info_hash = self.info_hash;
        tokio::spawn(async move {
            let _ = db.update_peer_count(&info_hash, peer_count).await;
        });
    }

    /// BEP 21: returns true when we have some pieces but not all (partial seed).
    fn is_partial_seed(&self) -> bool {
        if self.have_bitfield.is_empty() {
            return false;
        }
        let have_count: u32 = self.have_bitfield.iter().map(|b| b.count_ones()).sum();
        let total_bits = self.have_bitfield.len() as u32 * 8;
        have_count > 0 && have_count < total_bits
    }

    async fn announce_all(&mut self, event: AnnounceEvent) {
        // BEP 21: partial seeds send event=paused on every announce (except stopped).
        let event = if self.is_partial_seed() && event != AnnounceEvent::Stopped {
            AnnounceEvent::Paused
        } else {
            event
        };

        // BEP 12: process tiers sequentially, all URLs in each tier before next tier.
        // Collect URLs first since we mutate announce_list via apply().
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
                uploaded: self.uploaded_total,
                downloaded: 0,
                left: self.left,
                event,
                compact: true,
                key: self.key,
                numwant: Some(200),
            };

            match self.tracker_client.announce(&req).await {
                Ok(resp) => {
                    info!(
                        "tracker {} (tier {}) announced: interval={}, peers={}",
                        tracker_url,
                        tier_idx,
                        resp.interval,
                        resp.peers.len()
                    );
                    self.announce_list.apply(AnnounceOutcome::Success {
                        url: tracker_url,
                    });
                    // Update announce timing in DB
                    let _ = self
                        .db
                        .update_torrent_announce(
                            &self.info_hash,
                            resp.interval as i32,
                        )
                        .await;
                }
                Err(e) => {
                    warn!("tracker announce to {} (tier {}) failed: {e}", tracker_url, tier_idx);
                    self.announce_list.apply(AnnounceOutcome::Failure {
                        url: tracker_url,
                    });
                }
            }
        }
    }

    async fn execute_pex_actions(&self, actions: Vec<PexAction>) {
        for action in actions {
            match action {
                PexAction::SendPex { peer_id, message } => {
                    if let Some(handle) = self.peers.get(&peer_id) {
                        let _ = handle.cmd_tx.send(ManagerCommand::SendPex { message }).await;
                    }
                }
            }
        }
    }
}
