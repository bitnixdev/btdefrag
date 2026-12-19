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
use crate::bep::bep_0011::{Direction, PexState};
use crate::bep::bep_0012::AnnounceList;
use crate::bep::bep_0016::SuperSeed;
use crate::bep::{
    bep_0003::bitfield::Bitfield, bep_0021::SeedStatus, bep_0052::hashes::HashSource,
};
use crate::db::own::OwnDb;
use crate::protocol::peer::{PeerCommand, PeerConnection, PeerEvent};
use crate::storage::layout::TorrentLayout;
use crate::tracker::{Announcement, TrackerClient, TrackerSchedule, TrackerSession};

const CHOKING_INTERVAL: Duration = Duration::from_secs(10);
const PEER_CHANNEL_SIZE: usize = 64;

/// Handle to send commands to a connected peer.
struct PeerHandle {
    cmd_tx: mpsc::Sender<PeerCommand>,
    stats: PeerStats,
    addr: SocketAddr,
}

/// One consistent view for disk reads, hash requests and tracker announces.
pub(crate) struct SeedView {
    layout: Arc<TorrentLayout>,
    available: Bitfield,
    left: u64,
    status: SeedStatus,
}

impl SeedView {
    pub(crate) fn new(layout: TorrentLayout, available: Bitfield) -> anyhow::Result<Self> {
        Ok(Self {
            left: layout.bytes_left(&available)?,
            status: SeedStatus::from_bitfield(&available),
            layout: Arc::new(layout),
            available,
        })
    }

    #[cfg(test)]
    pub(super) async fn reads(&self, index: u32, expected: &[u8]) -> bool {
        self.serves(index)
            && self
                .layout
                .read_piece(index)
                .await
                .is_ok_and(|bytes| bytes == expected)
    }

    pub(crate) fn source_for(&self, index: u32) -> Option<Arc<TorrentLayout>> {
        self.serves(index).then(|| self.layout.clone())
    }

    pub(crate) fn serves(&self, index: u32) -> bool {
        self.available.contains(index)
    }

    pub(crate) fn authorizes(
        &self,
        layout: &Arc<TorrentLayout>,
        index: u32,
        begin: u32,
        length: u32,
    ) -> bool {
        self.serves(index)
            && (Arc::ptr_eq(&self.layout, layout)
                || self.layout.same_block(layout, index, begin, length))
    }

    pub(crate) async fn apply<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        &self,
        connection: &mut PeerConnection<S>,
    ) -> anyhow::Result<()> {
        connection
            .refresh_seed(self.layout.clone(), &self.available, self.status)
            .await
    }
}

pub struct SeedingSwarm {
    distribution: Option<SuperSeed>,
    network: SwarmNetwork,
    info_hash: [u8; 20],
    updates: tokio::sync::watch::Receiver<Arc<SeedView>>,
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
    /// BEP 9: raw info dict bytes for serving metadata to peers.
    info_metadata: crate::bep::bep_0009::MetadataSource,
    hashes: HashSource,
    /// BEP 11: PEX state machine for generating peer exchange messages.
    rendezvous: super::rendezvous::Rendezvous,
    pex_state: PexState,
}

impl SeedingSwarm {
    pub(super) fn new(
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        updates: tokio::sync::watch::Receiver<Arc<SeedView>>,
        tracker_client: Arc<TrackerClient>,
        announce_list: AnnounceList,
        db: OwnDb,
        listen_port: u16,
        cancel: CancellationToken,
        incoming_rx: mpsc::Receiver<IncomingPeer>,
        info_metadata: Option<Arc<Vec<u8>>>,
        hashes: HashSource,
        network: SwarmNetwork,
    ) -> Self {
        let (event_tx, event_rx) = mpsc::channel(256);
        let left = updates.borrow().left;
        Self {
            info_hash,
            updates,
            rendezvous: super::rendezvous::Rendezvous::new(
                peer_id,
                &network,
                tracker_client.observations(),
            ),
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
            distribution: None,
            info_metadata: crate::bep::bep_0009::MetadataSource::verified(info_hash, info_metadata),
            hashes,
            network,
            pex_state: PexState::default(),
        }
    }

    pub(super) fn superseeding(self, requested: bool) -> Self {
        let view = self.updates.borrow().clone();
        Self {
            distribution: SuperSeed::activate(requested, view.layout.total_pieces, &view.available),
            ..self
        }
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Run the swarm loop. Blocks until cancelled.
    pub async fn run(mut self) {
        let updates = self.updates.clone();
        let mut discovered =
            self.network
                .discover_as(self.listen_port, self.cancel.clone(), move || {
                    updates.has_changed().is_ok() && updates.borrow().status == SeedStatus::Complete
                });
        let mut schedule = TrackerSchedule::default();

        let mut choking_timer = interval(CHOKING_INTERVAL);
        choking_timer.tick().await; // consume immediate tick

        let mut pex_timer = interval(Duration::from_secs(60));
        pex_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        pex_timer.tick().await;

        loop {
            let (event, left) = {
                let view = self.updates.borrow();
                (view.status.announce(self.trackers.event()), Some(view.left))
            };
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    info!("swarm shutting down for {}", hex::encode(self.info_hash));
                    break;
                }
                // A passive seed only needs to publish its address.
                Some(_) = discovered.recv() => {}
                Some((_addr, attempt)) = self.rendezvous.next() => {
                    if let Some(peer) = attempt {
                        self.handle_peer(peer, Direction::Outbound).await;
                    }
                }
                Some(incoming) = self.incoming_rx.recv() => {
                    self.handle_peer(incoming, Direction::Inbound).await;
                }
                Some(event) = self.event_rx.recv() => {
                    self.handle_peer_event(event).await;
                }
                _ = choking_timer.tick() => {
                    self.run_choking_round();
                }
                notice = schedule.next(&mut self.trackers, event, self.uploaded_total, 0, left) => {
                    if let Some(announcement) = notice {
                        self.handle_announcement(announcement).await;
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

        drop(schedule);
        let left = Some(self.updates.borrow().left);
        self.trackers.stop(self.uploaded_total, 0, left).await;

        // Shut down all peers
        for (_pid, handle) in self.peers.drain() {
            let _ = handle.cmd_tx.send(PeerCommand::Shutdown).await;
        }

        // State is managed by the coordinator — don't update here,
        // as the coordinator may have already restarted a new swarm.
    }

    async fn handle_peer(&mut self, incoming: IncomingPeer, direction: Direction) {
        let mut updates = self.updates.clone();
        let view = updates.borrow_and_update().clone();
        let grants = incoming.fast_grants(view.layout.total_pieces);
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

        let (cmd_tx, cmd_rx) = mpsc::channel(PEER_CHANNEL_SIZE);
        let stats = PeerStats::connected(remote_peer_id, Instant::now());

        if self.distribution.is_some() && view.status != SeedStatus::Complete {
            // Existing selective connections close on the same watch update.
            self.distribution = None;
        }
        let offers = self
            .distribution
            .as_mut()
            .map(|seed| seed.join(remote_peer_id))
            .unwrap_or_default();

        let peer_conn = PeerConnection::new(
            remote_peer_id,
            addr,
            stream,
            view.layout.clone(),
            view.available.clone(),
            self.event_tx.clone(),
            cmd_rx,
            negotiated,
            &self.network,
            Some(self.listen_port),
            self.info_metadata.clone(),
            view.status,
        )
        .distributing(offers, grants)
        .watching(updates);

        self.peers.insert(
            remote_peer_id,
            PeerHandle {
                cmd_tx,
                stats,
                addr,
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
            PeerEvent::Connected { .. } => {}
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
                    self.pex_state.disconnected(peer_id);
                    if let Some(seed) = &mut self.distribution {
                        seed.leave(peer_id);
                    }
                }
                if let Some((replacement, direction)) = self.rendezvous.released(peer_id) {
                    self.handle_peer(replacement, direction).await;
                }
            }
            PeerEvent::BlockUploaded {
                peer_id,
                index,
                bytes,
            } => {
                if let Some(seed) = &mut self.distribution {
                    seed.uploaded(peer_id, index);
                }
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
            PeerEvent::Holepunch { peer_id, message } => {
                let _ = self.rendezvous.receive(
                    &self.pex_state,
                    peer_id,
                    message,
                    |id| self.peers.get(&id).map(|p| &p.cmd_tx),
                    |addr| Some(addr.into()),
                );
            }
            PeerEvent::ExtensionHandshake {
                peer_id,
                negotiated,
            } => {
                if let Some(peer) = self.peers.get(&peer_id) {
                    negotiated.observe_address(peer.addr.ip(), &self.trackers.observations());
                }
                if self.network.allows_exchange() && self.peers.contains_key(&peer_id) {
                    self.pex_state.negotiated(peer_id, &negotiated);
                }
            }
            PeerEvent::PeerHave {
                peer_id,
                piece_index,
            } => {
                if let Some(seed) = &mut self.distribution {
                    seed.have(peer_id, piece_index);
                }
            }
            PeerEvent::BlockDownloaded { .. }
            | PeerEvent::PeerChoked { .. }
            | PeerEvent::PeerUnchoked { .. } => {}
            PeerEvent::PeerBitfield { peer_id, bitfield } => {
                let count = self.updates.borrow().layout.total_pieces;
                if count > 0 && bitfield.len() == count.div_ceil(8) as usize {
                    let pieces = Bitfield::from_wire(count, bitfield);
                    self.pex_state
                        .availability(peer_id, pieces.count_ones() == count);
                    if let Some(seed) = &mut self.distribution {
                        seed.inventory(peer_id, pieces);
                    }
                } else {
                    self.pex_state.availability(peer_id, false);
                }
            }
            PeerEvent::PeerDontHave {
                peer_id,
                withdrawal,
            } => {
                if u32::from(withdrawal) < self.updates.borrow().layout.total_pieces {
                    if let Some(seed) = &mut self.distribution {
                        seed.withdrawn(peer_id, withdrawal.into());
                    }
                    self.pex_state.availability(peer_id, false);
                }
            }
            PeerEvent::PeerHaveAll { peer_id } => {
                self.pex_state.availability(peer_id, true);
                if let Some(seed) = &mut self.distribution {
                    seed.inventory(
                        peer_id,
                        Bitfield::complete(self.updates.borrow().layout.total_pieces),
                    );
                }
            }
            PeerEvent::PeerHaveNone { peer_id } => {
                self.pex_state.availability(peer_id, false);
                if let Some(seed) = &mut self.distribution {
                    seed.inventory(
                        peer_id,
                        Bitfield::empty(self.updates.borrow().layout.total_pieces),
                    );
                }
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
                    let view = self.updates.borrow().clone();
                    let response = self
                        .hashes
                        .answer(request, &view.layout, &view.available)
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

    async fn handle_announcement(&mut self, announcement: Announcement) {
        let view = self.updates.borrow().clone();
        let Announcement::Response {
            tier,
            response: resp,
        } = announcement
        else {
            self.peers.clear();
            self.distribution = SuperSeed::activate(
                self.distribution.is_some(),
                view.layout.total_pieces,
                &view.available,
            );
            self.choking = UploadSlots::new(4);
            self.pex_state = PexState::default();
            while self.event_rx.try_recv().is_ok() {}
            for _ in 0..self.incoming_rx.len() {
                let _ = self.incoming_rx.try_recv();
            }
            let _ = self.db.update_peer_count(&self.info_hash, 0).await;
            return;
        };
        info!(
            "tracker tier {tier} announced: interval={}, peers={}",
            resp.interval,
            resp.peers.len()
        );

        // Update announce timing in DB
        let _ = self
            .db
            .update_torrent_announce(
                &self.info_hash,
                i32::try_from(resp.interval).unwrap_or(i32::MAX),
            )
            .await;
    }
}
