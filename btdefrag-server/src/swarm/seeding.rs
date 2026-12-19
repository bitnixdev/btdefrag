// Per-torrent swarm management.
//
// One SeedingSwarm per actively-seeded torrent. Manages peer connections,
// tracker announces, and choking decisions.

use super::{inbound::IncomingPeer, network::SwarmNetwork};
use log::{debug, info};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;

use crate::bep::bep_0003::choking::{PeerStats, UploadSlots};
use crate::bep::bep_0011::{PexAction, PexEvent, PexState};
use crate::bep::bep_0012::AnnounceList;
use crate::bep::{
    bep_0003::bitfield::Bitfield, bep_0021::SeedStatus, bep_0052::hashes::HashSource,
};
use crate::db::own::OwnDb;
use crate::protocol::peer::{PeerCommand, PeerConnection, PeerEvent};
use crate::storage::layout::TorrentLayout;
use crate::tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession};

const CHOKING_INTERVAL: Duration = Duration::from_secs(10);
const PEER_CHANNEL_SIZE: usize = 64;

/// Handle to send commands to a connected peer.
struct PeerHandle {
    cmd_tx: mpsc::Sender<PeerCommand>,
    stats: PeerStats,
    addr: SocketAddr,
}

pub struct SeedingSwarm {
    network: SwarmNetwork,
    info_hash: [u8; 20],
    layout: Arc<TorrentLayout>,
    trackers: TrackerSession,
    db: OwnDb,
    listen_port: u16,
    cancel: CancellationToken,
    incoming_rx: mpsc::Receiver<IncomingPeer>,
    peers: HashMap<[u8; 20], PeerHandle>,
    choking: UploadSlots,
    event_tx: mpsc::Sender<PeerEvent>,
    event_rx: mpsc::Receiver<PeerEvent>,
    uploaded_total: u64,
    have_bitfield: Bitfield,
    status: SeedStatus,
    /// BEP 9: raw info dict bytes for serving metadata to peers.
    info_metadata: Option<Arc<Vec<u8>>>,
    hashes: HashSource,
    /// BEP 11: PEX state machine for generating peer exchange messages.
    pex_state: PexState,
}

impl SeedingSwarm {
    pub fn new(
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        layout: TorrentLayout,
        tracker_client: Arc<TrackerClient>,
        announce_list: AnnounceList,
        db: OwnDb,
        listen_port: u16,
        cancel: CancellationToken,
        incoming_rx: mpsc::Receiver<IncomingPeer>,
        have_bitfield: Bitfield,
        left: u64,
        info_metadata: Option<Arc<Vec<u8>>>,
        hashes: HashSource,
        network: SwarmNetwork,
    ) -> Self {
        let (event_tx, event_rx) = mpsc::channel(256);
        Self {
            info_hash,
            status: SeedStatus::from_bitfield(&have_bitfield),
            layout: Arc::new(layout),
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
            choking: UploadSlots::new(4),
            event_tx,
            event_rx,
            uploaded_total: 0,
            have_bitfield,
            info_metadata,
            hashes,
            network,
            pex_state: PexState::new(),
        }
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Run the swarm loop. Blocks until cancelled.
    pub async fn run(mut self) {
        let mut discovered = self.network.discover(self.listen_port, self.cancel.clone());
        // A private swarm keeps one tracker until it fails.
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
                    info!("swarm shutting down for {}", hex::encode(self.info_hash));
                    break;
                }
                // A passive seed only needs to publish its address.
                Some(_) = discovered.recv() => {}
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

        // State is managed by the coordinator — don't update here,
        // as the coordinator may have already restarted a new swarm.
    }

    async fn handle_incoming_peer(&mut self, incoming: IncomingPeer) {
        let grants = incoming.fast_grants(self.layout.total_pieces);
        let Some((stream, addr, remote_peer_id, negotiated)) = incoming.admit(&self.peers) else {
            return;
        };

        let (cmd_tx, cmd_rx) = mpsc::channel(PEER_CHANNEL_SIZE);
        let stats = PeerStats::connected(remote_peer_id, Instant::now());

        let peer_conn = PeerConnection::new(
            remote_peer_id,
            addr,
            stream,
            self.layout.clone(),
            self.have_bitfield.clone(),
            self.event_tx.clone(),
            cmd_rx,
            negotiated,
            &self.network,
            Some(self.listen_port),
            self.info_metadata.clone(),
            self.status.upload_only(),
        )
        .offering(grants);

        self.peers.insert(
            remote_peer_id,
            PeerHandle {
                cmd_tx,
                stats,
                addr,
            },
        );

        // Spawn the peer connection task
        tokio::spawn(self.trackers.peer_task(async move {
            if let Err(e) = peer_conn.run().await {
                debug!("peer connection error for {addr}: {e}");
            }
        }));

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
                    flags: crate::bep::bep_0011::PeerFlags::default(),
                });
                let _ = peer_id; // suppress unused warning
            }
            PeerEvent::Interested { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    handle.stats = handle.stats.became_interested();
                }
            }
            PeerEvent::NotInterested { peer_id } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    handle.stats = handle.stats.lost_interest();
                }
            }
            PeerEvent::Disconnected { peer_id } => {
                if let Some(handle) = self.peers.remove(&peer_id) {
                    debug!("peer {} disconnected", handle.addr);
                    self.pex_state
                        .apply(PexEvent::PeerDisconnected { addr: handle.addr });
                    self.pex_state.unregister_pex_peer(&peer_id);
                }
            }
            PeerEvent::BlockUploaded { peer_id, bytes } => {
                if let Some(handle) = self.peers.get_mut(&peer_id) {
                    handle.stats = handle.stats.uploaded(bytes);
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
                    if self.network.allows_exchange()
                        && extensions.contains_key(crate::bep::bep_0011::EXTENSION_NAME)
                    {
                        self.pex_state.register_pex_peer(peer_id);
                    }
                    // Feed upload_only flag update to PEX state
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
            // Leeching events — not applicable for seeding swarm
            PeerEvent::BlockDownloaded { .. }
            | PeerEvent::PeerBitfield { .. }
            | PeerEvent::PeerHave { .. }
            | PeerEvent::PeerChoked { .. }
            | PeerEvent::PeerUnchoked { .. } => {}
            // BEP 6 Fast Extension events — logged and ignored for now
            PeerEvent::PeerHaveAll { peer_id } => {
                debug!(
                    "peer {} sent HaveAll (ignored in seeding swarm)",
                    hex::encode(peer_id)
                );
            }
            PeerEvent::PeerHaveNone { peer_id } => {
                debug!(
                    "peer {} sent HaveNone (ignored in seeding swarm)",
                    hex::encode(peer_id)
                );
            }
            PeerEvent::SuggestPiece {
                peer_id,
                piece_index,
            } => {
                debug!(
                    "peer {} suggested piece {} (ignored)",
                    hex::encode(peer_id),
                    piece_index
                );
            }
            PeerEvent::RequestRejected { peer_id, index, .. } => {
                debug!(
                    "peer {} rejected request for piece {} (ignored in seeding swarm)",
                    hex::encode(peer_id),
                    index
                );
            }
            PeerEvent::PeerAllowedFast {
                peer_id,
                piece_index,
            } => {
                debug!(
                    "peer {} allowed fast piece {} (ignored in seeding swarm)",
                    hex::encode(peer_id),
                    piece_index
                );
            }
            // BEP 11 PEX — seeding swarm doesn't need peer discovery
            PeerEvent::PexReceived { peer_id, .. } => {
                debug!(
                    "peer {} sent PEX (ignored in seeding swarm)",
                    hex::encode(peer_id)
                );
            }
            PeerEvent::DhtPort { peer_id, port } => {
                if let Some(peer) = self.peers.get(&peer_id) {
                    self.network.contact(peer.addr, port).await;
                }
            }
            // BEP 9 ut_metadata events — logged and ignored for seeding swarm
            PeerEvent::MetadataRequest { peer_id, piece } => {
                debug!(
                    "peer {} requested metadata piece {} (handled by peer connection)",
                    hex::encode(peer_id),
                    piece
                );
            }
            PeerEvent::MetadataData { peer_id, piece, .. } => {
                debug!(
                    "peer {} sent metadata piece {} (ignored in seeding swarm)",
                    hex::encode(peer_id),
                    piece
                );
            }
            PeerEvent::MetadataRejected { peer_id, piece } => {
                debug!(
                    "peer {} rejected metadata piece {} (ignored in seeding swarm)",
                    hex::encode(peer_id),
                    piece
                );
            }
            // BEP 52 v2 hash events
            PeerEvent::HashRequestReceived { peer_id, request } => {
                if let Some(peer) = self.peers.get(&peer_id) {
                    let response = self
                        .hashes
                        .answer(request, &self.layout, &self.have_bitfield)
                        .await;
                    let _ = peer
                        .cmd_tx
                        .send(PeerCommand::SendHashResponse(response))
                        .await;
                }
            }
            PeerEvent::HashesReceived { peer_id, .. } => {
                debug!(
                    "peer {} sent hashes (ignored in seeding swarm)",
                    hex::encode(peer_id)
                );
            }
            PeerEvent::HashRejectReceived { peer_id, .. } => {
                debug!(
                    "peer {} sent hash reject (ignored in seeding swarm)",
                    hex::encode(peer_id)
                );
            }
        }
    }

    fn run_choking_round(&mut self) {
        self.choking = self.choking.next_round(
            self.peers.values().map(|h| h.stats),
            Instant::now(),
            &mut rand::rng(),
        );
        for (pid, handle) in &mut self.peers {
            handle.stats = handle.stats.next_round();
            let cmd = if self.choking.serves(pid) {
                PeerCommand::Unchoke
            } else {
                PeerCommand::Choke
            };
            let tx = handle.cmd_tx.clone();
            tokio::spawn(async move {
                let _ = tx.send(cmd).await;
            });
        }

        // Update peer_count in DB so list_torrents can read it directly
        let peer_count = self.peers.len() as i32;
        let db = self.db.clone();
        let info_hash = self.info_hash;
        tokio::spawn(async move {
            let _ = db.update_peer_count(&info_hash, peer_count).await;
        });
    }

    async fn announce_all(&mut self, event: AnnounceEvent) {
        use futures::StreamExt;
        let responses = self
            .trackers
            .announce(self.status.announce(event), self.uploaded_total, 0);
        tokio::pin!(responses);
        while let Some(announcement) = responses.next().await {
            let Announcement::Response {
                tier,
                response: resp,
            } = announcement
            else {
                self.peers.clear();
                self.choking = UploadSlots::new(4);
                self.pex_state = PexState::new();
                while self.event_rx.try_recv().is_ok() {}
                for _ in 0..self.incoming_rx.len() {
                    let _ = self.incoming_rx.try_recv();
                }
                let _ = self.db.update_peer_count(&self.info_hash, 0).await;
                continue;
            };
            info!(
                "tracker tier {tier} announced: interval={}, peers={}",
                resp.interval,
                resp.peers.len()
            );

            // Update announce timing in DB
            let _ = self
                .db
                .update_torrent_announce(&self.info_hash, resp.interval as i32)
                .await;
        }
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
