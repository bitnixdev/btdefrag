//! Multi-peer pooled BEP 9 metadata + BEP 52 piece-layer acquisition.
//!
//! Coordinates one shared `MetadataDownload` state machine across concurrent
//! peer connections fed by non-blocking discovery producers (`x.pe`, magnet
//! `tr=` trackers, streaming DHT, and configured extra tracker lists).

use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use futures::SinkExt;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, interval, timeout};
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

use crate::{
    bep::{
        bep_0003::messages::{PeerCodec, PeerMessage},
        bep_0009::{
            METADATA_PIECE_SIZE, MetadataAction, MetadataDownload, MetadataEvent, MetadataIdentity,
            UtMetadataMessage,
        },
        bep_0010::{LocalExtensionMap, PeerExtensionMap},
        bep_0023::PeerTarget,
        bep_0027::{Discovery, PeerScope},
        bep_0052::metainfo::{LayerPlan, TorrentVersion},
    },
    swarm::{inbound::SwarmRoutes, network::SwarmIdentity, outbound::OutboundHandshake},
    torrent::Metainfo,
};

use super::{INACTIVITY, MetadataChannel, Reception, ResolvedMagnet};

const MAX_CONCURRENT_PEERS: usize = 10;
const MAX_QUEUED_CANDIDATES: usize = 512;
const DIAL_TIMEOUT: Duration = Duration::from_secs(5);
const PIECE_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_COOLDOWN: Duration = Duration::from_secs(45);

/// Controls whether magnets with `tr=` trackers may fall back to public
/// discovery (DHT + extra tracker lists) while still rejecting private
/// (`private=1`) metadata supplied by untrusted peers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscoveryPolicy {
    #[allow(dead_code)]
    Strict,
    FallbackPublic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataPhase {
    SearchingPeers,
    DownloadingMetadata,
    FetchingPieceLayers,
    AwaitingRegistration,
}

/// Live, lock-free progress snapshot published by a resolving magnet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetadataProgress {
    pub phase: MetadataPhase,
    pub peers_tried: u32,
    pub peers_connected: u32,
    pub pieces_received: u32,
    pub pieces_total: Option<u32>,
    pub last_error: Option<String>,
}

impl Default for MetadataProgress {
    fn default() -> Self {
        Self {
            phase: MetadataPhase::SearchingPeers,
            peers_tried: 0,
            peers_connected: 0,
            pieces_received: 0,
            pieces_total: None,
            last_error: None,
        }
    }
}

impl MetadataProgress {
    pub fn awaiting_registration(&self) -> bool {
        self.phase == MetadataPhase::AwaitingRegistration
    }

    pub fn status_detail(&self) -> String {
        match self.phase {
            MetadataPhase::DownloadingMetadata => match self.pieces_total {
                Some(total) => format!(
                    "Fetching metadata ({}/{} pieces, {} {})",
                    self.pieces_received,
                    total,
                    self.peers_connected,
                    if self.peers_connected == 1 {
                        "peer"
                    } else {
                        "peers"
                    }
                ),
                None => format!(
                    "Fetching metadata ({} {})",
                    self.peers_connected,
                    if self.peers_connected == 1 {
                        "peer"
                    } else {
                        "peers"
                    }
                ),
            },
            MetadataPhase::AwaitingRegistration => "Awaiting registration".to_owned(),
            MetadataPhase::FetchingPieceLayers => "Fetching v2 piece layers\u{2026}".to_owned(),
            MetadataPhase::SearchingPeers => {
                if let Some(ref msg) = self.last_error {
                    msg.clone()
                } else if self.peers_connected > 0 {
                    format!(
                        "Handshaking with {} {}\u{2026}",
                        self.peers_connected,
                        if self.peers_connected == 1 {
                            "peer"
                        } else {
                            "peers"
                        }
                    )
                } else if self.peers_tried > 0 {
                    format!("Searching peers ({} tried)\u{2026}", self.peers_tried)
                } else {
                    "Searching DHT & trackers\u{2026}".to_owned()
                }
            }
        }
    }
}

#[derive(Clone)]
pub(super) enum CandidateOrigin {
    Untrusted,
    AuthorizedTracker {
        scope: Option<PeerScope>,
        tier_index: usize,
    },
}

impl CandidateOrigin {
    fn is_authorized(&self) -> bool {
        matches!(self, Self::AuthorizedTracker { .. })
    }

    fn is_expired(&self) -> bool {
        match self {
            Self::Untrusted => false,
            Self::AuthorizedTracker { scope, .. } => scope.as_ref().is_some_and(PeerScope::expired),
        }
    }

    fn scope(&self) -> Option<PeerScope> {
        match self {
            Self::Untrusted => None,
            Self::AuthorizedTracker { scope, .. } => scope.clone(),
        }
    }

    fn tier_index(&self) -> Option<usize> {
        match self {
            Self::Untrusted => None,
            Self::AuthorizedTracker { tier_index, .. } => Some(*tier_index),
        }
    }
}

#[derive(Clone)]
pub(super) struct CandidatePeer {
    pub target: PeerTarget,
    pub topic: [u8; 20],
    pub origin: CandidateOrigin,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum EndpointKey {
    Socket(SocketAddr, [u8; 20]),
    Named(String, [u8; 20]),
}

impl CandidatePeer {
    fn key(&self) -> EndpointKey {
        match &self.target {
            PeerTarget::Socket(ep) => EndpointKey::Socket(*ep.as_ref(), self.topic),
            PeerTarget::Named(named) => EndpointKey::Named(named.endpoint_key(), self.topic),
        }
    }
}

enum PeerCommand {
    RequestPiece(u32),
    TakeChannel(oneshot::Sender<MetadataChannel>),
}

enum PoolMessage {
    DialFinished,
    Connected {
        conn_id: u64,
        peer_id: [u8; 20],
        v2: bool,
        candidate: CandidatePeer,
        cmd_tx: mpsc::Sender<PeerCommand>,
    },
    Event {
        conn_id: u64,
        peer_id: [u8; 20],
        event: MetadataEvent,
        advertised_size: Option<u64>,
    },
    Disconnected {
        conn_id: u64,
        peer_id: [u8; 20],
    },
}

struct PeerSlot {
    conn_id: u64,
    v2: bool,
    rejected_metadata: bool,
    advertised_size: Option<u64>,
    candidate: CandidatePeer,
    cmd_tx: mpsc::Sender<PeerCommand>,
}

/// Shared multi-peer metadata downloader driven by a candidate stream.
pub(super) struct MetadataPool {
    routes: SwarmRoutes,
    local: [u8; 20],
    expected: MetadataIdentity,
    port: Option<std::num::NonZeroU16>,
    tiers: Vec<Vec<String>>,
    piece_timeout: Duration,
}

impl MetadataPool {
    pub(super) fn new(
        routes: SwarmRoutes,
        local: [u8; 20],
        expected: MetadataIdentity,
        port: Option<std::num::NonZeroU16>,
        tiers: Vec<Vec<String>>,
    ) -> Self {
        Self {
            routes,
            local,
            expected,
            port,
            tiers,
            piece_timeout: PIECE_TIMEOUT,
        }
    }

    #[cfg(test)]
    pub(super) fn with_piece_timeout(self, piece_timeout: Duration) -> Self {
        Self {
            piece_timeout,
            ..self
        }
    }

    /// Consume candidate peers until metadata (and v2 piece layers if required)
    /// is verified, all producers close and all peers finish, or `cancel` fires.
    /// Cancelling `public_cancel` stops untrusted peer connections and public
    /// discovery immediately upon authenticating private metadata.
    pub(super) async fn run(
        &self,
        mut candidates_rx: mpsc::Receiver<CandidatePeer>,
        progress: &watch::Sender<MetadataProgress>,
        public_cancel: CancellationToken,
        cancel: CancellationToken,
    ) -> Result<ResolvedMagnet> {
        let pool_cancel = cancel.child_token();
        let _drop_guard = pool_cancel.clone().drop_guard();

        let (pool_tx, mut pool_rx) = mpsc::channel::<PoolMessage>(256);
        let mut transfer = MetadataDownload::new(self.expected);
        let mut active_peers: HashMap<[u8; 20], PeerSlot> = HashMap::new();
        let mut pending_deadlines: HashMap<([u8; 20], u32), Instant> = HashMap::new();
        let mut contributors: HashMap<u32, (CandidateOrigin, [u8; 20])> = HashMap::new();
        let mut responsive_peers: Vec<CandidatePeer> = Vec::new();
        let mut queued: VecDeque<CandidatePeer> = VecDeque::new();
        let mut in_queue: HashSet<EndpointKey> = HashSet::new();
        let mut recent_dials: HashMap<EndpointKey, Instant> = HashMap::new();
        let mut in_flight_dials: usize = 0;
        let mut next_conn_id: u64 = 1;
        let mut require_authorized_only = false;
        let mut producers_closed = false;
        let mut tick = interval(Duration::from_millis(500));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let publish = |phase: Option<MetadataPhase>,
                       peers_tried_inc: bool,
                       peers_connected: usize,
                       pieces_received: usize,
                       pieces_total: Option<u32>,
                       last_error: Option<Option<String>>| {
            progress.send_modify(|p| {
                if let Some(ph) = phase {
                    p.phase = ph;
                }
                if peers_tried_inc {
                    p.peers_tried = p.peers_tried.saturating_add(1);
                }
                p.peers_connected = peers_connected as u32;
                p.pieces_received = pieces_received as u32;
                if pieces_total.is_some() {
                    p.pieces_total = pieces_total;
                }
                if let Some(err) = last_error {
                    p.last_error = err;
                }
            });
        };

        let mut known_total_pieces: Option<u32> = None;

        loop {
            // Fill available dial/connection slots from the local queue,
            // reclaiming rejected v2 slots first when queued candidates need room.
            while let Some(candidate) = queued.front() {
                if (require_authorized_only && !candidate.origin.is_authorized())
                    || candidate.origin.is_expired()
                {
                    let skipped = queued.pop_front().expect("checked front");
                    in_queue.remove(&skipped.key());
                    continue;
                }
                if in_flight_dials + active_peers.len() >= MAX_CONCURRENT_PEERS {
                    let Some(evict_id) = active_peers
                        .iter()
                        .find_map(|(&pid, slot)| slot.rejected_metadata.then_some(pid))
                    else {
                        break;
                    };
                    if let Some(evicted) = active_peers.remove(&evict_id)
                        && !responsive_peers
                            .iter()
                            .any(|p| p.key() == evicted.candidate.key())
                    {
                        responsive_peers.push(evicted.candidate);
                    }
                }
                let candidate = queued.pop_front().expect("checked front");
                let key = candidate.key();
                in_queue.remove(&key);
                recent_dials.insert(key, Instant::now());
                in_flight_dials += 1;
                let conn_id = next_conn_id;
                next_conn_id += 1;
                publish(
                    None,
                    true,
                    active_peers.len(),
                    contributors.len(),
                    known_total_pieces,
                    None,
                );
                let peer_cancel = if candidate.origin.is_authorized() {
                    pool_cancel.clone()
                } else {
                    public_cancel.clone()
                };
                self.spawn_peer(conn_id, candidate, pool_tx.clone(), peer_cancel);
            }

            if producers_closed
                && in_flight_dials == 0
                && active_peers.values().all(|slot| slot.rejected_metadata)
                && queued.is_empty()
            {
                if require_authorized_only && self.tiers.is_empty() {
                    bail!("private torrent requires its tracker");
                }
                bail!("no peer supplied authenticated magnet metadata");
            }

            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    bail!("magnet resolution cancelled");
                }
                maybe_cand = candidates_rx.recv(), if !producers_closed => {
                    match maybe_cand {
                        Some(candidate) => {
                            if require_authorized_only && !candidate.origin.is_authorized() {
                                continue;
                            }
                            let key = candidate.key();
                            let recently_tried = recent_dials
                                .get(&key)
                                .is_some_and(|at| at.elapsed() < RETRY_COOLDOWN);
                            let already_connected = active_peers
                                .values()
                                .any(|slot| slot.candidate.key() == key);
                            if !recently_tried
                                && !already_connected
                                && queued.len() < MAX_QUEUED_CANDIDATES
                                && in_queue.insert(key)
                            {
                                queued.push_back(candidate);
                            }
                        }
                        None => {
                            producers_closed = true;
                        }
                    }
                }
                Some(msg) = pool_rx.recv() => {
                    match msg {
                        PoolMessage::DialFinished => {
                            in_flight_dials = in_flight_dials.saturating_sub(1);
                        }
                        PoolMessage::Connected {
                            conn_id,
                            peer_id,
                            v2,
                            candidate,
                            cmd_tx,
                        } => {
                            in_flight_dials = in_flight_dials.saturating_sub(1);
                            if (require_authorized_only && !candidate.origin.is_authorized())
                                || active_peers.contains_key(&peer_id)
                            {
                                drop(cmd_tx);
                                continue;
                            }
                            active_peers.insert(
                                peer_id,
                                PeerSlot {
                                    conn_id,
                                    v2,
                                    rejected_metadata: false,
                                    advertised_size: None,
                                    candidate,
                                    cmd_tx,
                                },
                            );
                            let phase = if known_total_pieces.is_some() {
                                MetadataPhase::DownloadingMetadata
                            } else {
                                MetadataPhase::SearchingPeers
                            };
                            publish(
                                Some(phase),
                                false,
                                active_peers.len(),
                                contributors.len(),
                                known_total_pieces,
                                Some(None),
                            );
                        }
                        PoolMessage::Disconnected { conn_id, peer_id } => {
                            // Only evict the slot if this disconnect belongs to the currently
                            // admitted connection generation (duplicate peer_ids cannot evict
                            // the live peer slot).
                            if active_peers
                                .get(&peer_id)
                                .is_some_and(|slot| slot.conn_id == conn_id)
                            {
                                active_peers.remove(&peer_id);
                                pending_deadlines.retain(|&(pid, _), _| pid != peer_id);
                                let (next, actions) =
                                    transfer.transition(MetadataEvent::PeerDisconnected { peer_id });
                                transfer = next;
                                dispatch_actions(
                                    actions,
                                    &mut transfer,
                                    &mut active_peers,
                                    &mut pending_deadlines,
                                    self.piece_timeout,
                                );
                                publish(
                                    None,
                                    false,
                                    active_peers.len(),
                                    contributors.len(),
                                    known_total_pieces,
                                    None,
                                );
                            }
                        }
                        PoolMessage::Event {
                            conn_id,
                            peer_id,
                            event,
                            advertised_size,
                        } => {
                            // Ignore events from rejected or superseded connections.
                            if !active_peers
                                .get(&peer_id)
                                .is_some_and(|slot| slot.conn_id == conn_id)
                            {
                                continue;
                            }
                            if let Some(size) = advertised_size
                                && size > 0
                            {
                                if let Some(slot) = active_peers.get_mut(&peer_id) {
                                    slot.advertised_size = Some(size);
                                    if matches!(event, MetadataEvent::PeerHasMetadata { .. }) {
                                        slot.rejected_metadata = false;
                                    }
                                }
                                let pieces = (size as usize).div_ceil(METADATA_PIECE_SIZE) as u32;
                                if known_total_pieces.is_none() {
                                    known_total_pieces = Some(pieces);
                                }
                            }
                            match &event {
                                MetadataEvent::PieceReceived { piece, .. }
                                    if transfer.awaiting(peer_id, *piece) =>
                                {
                                    pending_deadlines.remove(&(peer_id, *piece));
                                    if let Some(slot) = active_peers.get(&peer_id) {
                                        contributors.insert(
                                            *piece,
                                            (slot.candidate.origin.clone(), slot.candidate.topic),
                                        );
                                        if !responsive_peers
                                            .iter()
                                            .any(|p| p.key() == slot.candidate.key())
                                        {
                                            responsive_peers.push(slot.candidate.clone());
                                        }
                                    }
                                }
                                MetadataEvent::PieceRejected { piece, .. }
                                    if transfer.awaiting(peer_id, *piece) =>
                                {
                                    // `MetadataDownload` retires this peer from `offers` and drops
                                    // all of its pending pieces; clear all deadlines immediately.
                                    // Keep rejected v2 sockets parked while capacity permits so
                                    // `fetch_layers` can still reuse single-connection v2 peers.
                                    pending_deadlines.retain(|&(pid, _), _| pid != peer_id);
                                    if let Some(slot) = active_peers.get_mut(&peer_id)
                                        && slot.v2
                                    {
                                        slot.rejected_metadata = true;
                                    } else {
                                        active_peers.remove(&peer_id);
                                    }
                                }
                                MetadataEvent::PeerDisabled { .. } => {
                                    pending_deadlines.retain(|&(pid, _), _| pid != peer_id);
                                }
                                _ => {}
                            }

                            let (next, actions) = transfer.transition(event);
                            transfer = next;

                            let mut completed: Option<Vec<u8>> = None;
                            let mut verification_failed = false;
                            let mut pending_requests = Vec::new();
                            for action in actions {
                                match action {
                                    MetadataAction::SendRequest { peer_id, piece } => {
                                        pending_requests
                                            .push(MetadataAction::SendRequest { peer_id, piece });
                                    }
                                    MetadataAction::MetadataComplete { metadata } => {
                                        completed = Some(metadata);
                                    }
                                    MetadataAction::VerificationFailed => {
                                        verification_failed = true;
                                    }
                                }
                            }

                            if verification_failed {
                                contributors.clear();
                                pending_deadlines.clear();
                            }

                            if let Some(info) = completed {
                                let discovery = Discovery::try_from(info.as_slice());
                                let all_authorized = !contributors.is_empty()
                                    && contributors.values().all(|(o, _)| o.is_authorized());
                                if !matches!(discovery, Ok(Discovery::Public)) {
                                    // Immediately stop all public discovery & untrusted peers
                                    // once private metadata is authenticated.
                                    public_cancel.cancel();
                                    if !all_authorized {
                                        if self.tiers.is_empty() {
                                            bail!("private torrent requires its tracker");
                                        }
                                        require_authorized_only = true;
                                        active_peers
                                            .retain(|_, slot| slot.candidate.origin.is_authorized());
                                        responsive_peers.retain(|c| c.origin.is_authorized());
                                        queued.retain(|c| c.origin.is_authorized());
                                        in_queue = queued.iter().map(CandidatePeer::key).collect();
                                        pending_deadlines.clear();
                                        contributors.clear();
                                        known_total_pieces = None;
                                        transfer = MetadataDownload::new(self.expected);
                                        // Replay cached offers from already-connected authorized peers
                                        // so the reset transfer can request pieces immediately without
                                        // waiting for a repeated BEP 10 handshake.
                                        let retained_offers: Vec<([u8; 20], u64)> = active_peers
                                            .iter()
                                            .filter_map(|(&pid, slot)| {
                                                (!slot.rejected_metadata)
                                                    .then_some(slot.advertised_size)
                                                    .flatten()
                                                    .map(|sz| (pid, sz))
                                            })
                                            .collect();
                                        for (pid, metadata_size) in retained_offers {
                                            let (next, actions) = transfer.transition(
                                                MetadataEvent::PeerHasMetadata {
                                                    peer_id: pid,
                                                    metadata_size,
                                                },
                                            );
                                            transfer = next;
                                            dispatch_actions(
                                                actions,
                                                &mut transfer,
                                                &mut active_peers,
                                                &mut pending_deadlines,
                                                self.piece_timeout,
                                            );
                                        }
                                        publish(
                                            Some(MetadataPhase::SearchingPeers),
                                            false,
                                            active_peers.len(),
                                            0,
                                            None,
                                            Some(Some(
                                                "Private torrent requires its tracker".to_owned(),
                                            )),
                                        );
                                        continue;
                                    }
                                }
                                let discovery = discovery?;
                                let resolved = self
                                    .finalize_authenticated(
                                        info,
                                        discovery,
                                        &contributors,
                                        &mut active_peers,
                                        &responsive_peers,
                                        &mut queued,
                                        &mut candidates_rx,
                                        producers_closed,
                                        progress,
                                        cancel.clone(),
                                    )
                                    .await?;
                                return Ok(resolved);
                            }

                            dispatch_actions(
                                pending_requests,
                                &mut transfer,
                                &mut active_peers,
                                &mut pending_deadlines,
                                self.piece_timeout,
                            );

                            let phase = if known_total_pieces.is_some() || !contributors.is_empty()
                            {
                                MetadataPhase::DownloadingMetadata
                            } else {
                                MetadataPhase::SearchingPeers
                            };
                            publish(
                                Some(phase),
                                false,
                                active_peers.len(),
                                contributors.len(),
                                known_total_pieces,
                                None,
                            );
                        }
                    }
                }
                _ = tick.tick() => {
                    let now = Instant::now();
                    let expired: Vec<([u8; 20], u32)> = pending_deadlines
                        .iter()
                        .filter_map(|(&k, &deadline)| (now >= deadline).then_some(k))
                        .collect();
                    for (peer_id, piece) in expired {
                        pending_deadlines.remove(&(peer_id, piece));
                        let (next, actions) = transfer.transition(MetadataEvent::RequestTimedOut {
                            peer_id,
                            piece,
                        });
                        transfer = next;
                        // Evict the stalled peer so another candidate can take its slot.
                        if active_peers.remove(&peer_id).is_some() {
                            pending_deadlines.retain(|&(pid, _), _| pid != peer_id);
                        }
                        dispatch_actions(
                            actions,
                            &mut transfer,
                            &mut active_peers,
                            &mut pending_deadlines,
                            self.piece_timeout,
                        );
                    }
                    // Expire stale dial cooldown records to bound memory on long-running magnets.
                    recent_dials.retain(|_, at| at.elapsed() < RETRY_COOLDOWN);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_authenticated(
        &self,
        info: Vec<u8>,
        discovery: Discovery,
        contributors: &HashMap<u32, (CandidateOrigin, [u8; 20])>,
        active_peers: &mut HashMap<[u8; 20], PeerSlot>,
        responsive_peers: &[CandidatePeer],
        queued: &mut VecDeque<CandidatePeer>,
        candidates_rx: &mut mpsc::Receiver<CandidatePeer>,
        producers_closed: bool,
        progress: &watch::Sender<MetadataProgress>,
        cancel: CancellationToken,
    ) -> Result<ResolvedMagnet> {
        let total = info.len().div_ceil(METADATA_PIECE_SIZE) as u32;
        progress.send_modify(|p| {
            p.pieces_received = total;
            p.pieces_total = Some(total);
            p.last_error = None;
        });
        let plans = LayerPlan::for_metadata(&info)?;
        let layers = if plans.is_empty() {
            Vec::new()
        } else {
            progress.send_modify(|p| {
                p.phase = MetadataPhase::FetchingPieceLayers;
            });
            self.fetch_layers(
                &info,
                plans,
                discovery,
                active_peers,
                responsive_peers,
                queued,
                candidates_rx,
                producers_closed,
                cancel,
            )
            .await?
        };

        let mut tiers = self.tiers.clone();
        if let Some(best_tier) = contributors
            .values()
            .filter_map(|(origin, _)| origin.tier_index())
            .min()
            && best_tier < tiers.len()
        {
            tiers[..=best_tier].rotate_right(1);
        }

        let topic = contributors
            .values()
            .next()
            .map(|(_, topic)| *topic)
            .unwrap_or_else(|| self.expected.wire_hash());
        let meta = Metainfo::restore(&info, layers, tiers)?;
        progress.send_modify(|p| {
            p.phase = MetadataPhase::AwaitingRegistration;
            p.peers_connected = 0;
        });
        Ok(ResolvedMagnet::new(meta, topic, Vec::new()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_layers(
        &self,
        info: &[u8],
        plans: Vec<LayerPlan>,
        discovery: Discovery,
        active_peers: &mut HashMap<[u8; 20], PeerSlot>,
        responsive_peers: &[CandidatePeer],
        queued: &mut VecDeque<CandidatePeer>,
        candidates_rx: &mut mpsc::Receiver<CandidatePeer>,
        producers_closed: bool,
        cancel: CancellationToken,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        use sha2::{Digest, Sha256};
        let v2_topic = MetadataIdentity::V2(Sha256::digest(info).into()).wire_hash();

        let mut remaining: Vec<Option<LayerPlan>> = plans.into_iter().map(Some).collect();
        let mut collected: Vec<Option<(Vec<u8>, Vec<u8>)>> = vec![None; remaining.len()];

        // 1. Reuse already-open v2 connections first (critical for single-connection v2 peers).
        let live_v2: Vec<(Option<PeerScope>, mpsc::Sender<PeerCommand>)> = active_peers
            .drain()
            .filter(|(_, slot)| {
                slot.v2 && (discovery.allows_exchange() || slot.candidate.origin.is_authorized())
            })
            .map(|(_, slot)| (slot.candidate.origin.scope(), slot.cmd_tx))
            .collect();

        for (scope, cmd_tx) in live_v2 {
            if remaining.iter().all(Option::is_none) {
                break;
            }
            let (tx, rx) = oneshot::channel();
            if cmd_tx.send(PeerCommand::TakeChannel(tx)).await.is_ok()
                && let Ok(Ok(mut channel)) = timeout(Duration::from_secs(2), rx).await
            {
                let fetch =
                    fetch_layers_on_channel(&mut channel, &mut remaining, &mut collected, &cancel);
                let _ = run_in_optional_scope(scope, fetch).await;
            }
        }

        // 2. Dial responsive peers (for v1->v2 hybrid upgrade) + queued peers + newly arriving
        // candidates until every layer verifies or all discovery sources close.
        let mut tried: HashMap<EndpointKey, Instant> = HashMap::new();
        let mut to_dial: VecDeque<CandidatePeer> = VecDeque::new();
        for c in responsive_peers {
            if discovery.allows_exchange() || c.origin.is_authorized() {
                to_dial.push_back(c.clone());
            }
        }
        while let Some(c) = queued.pop_front() {
            if discovery.allows_exchange() || c.origin.is_authorized() {
                to_dial.push_back(c);
            }
        }

        while remaining.iter().any(Option::is_some) {
            if cancel.is_cancelled() {
                bail!("magnet resolution cancelled");
            }
            let candidate = if let Some(c) = to_dial.pop_front() {
                c
            } else if producers_closed {
                break;
            } else {
                let next = tokio::select! {
                    _ = cancel.cancelled() => bail!("magnet resolution cancelled"),
                    c = candidates_rx.recv() => c,
                };
                match next {
                    Some(c) => {
                        if !discovery.allows_exchange() && !c.origin.is_authorized() {
                            continue;
                        }
                        c
                    }
                    None => {
                        break;
                    }
                }
            };

            if candidate.origin.is_expired() {
                continue;
            }
            let v2_key = match &candidate.target {
                PeerTarget::Socket(ep) => EndpointKey::Socket(*ep.as_ref(), v2_topic),
                PeerTarget::Named(named) => EndpointKey::Named(named.endpoint_key(), v2_topic),
            };
            tried.retain(|_, at| at.elapsed() < RETRY_COOLDOWN);
            if tried.contains_key(&v2_key) {
                continue;
            }
            tried.insert(v2_key, Instant::now());

            let scope = candidate.origin.scope();
            let dial_scope = scope.clone();
            let dial_and_fetch = async {
                let Ok(mut channel) = self
                    .connect_peer(
                        candidate.target.clone(),
                        candidate.topic,
                        Some(v2_topic),
                        dial_scope,
                        cancel.clone(),
                    )
                    .await
                else {
                    return;
                };
                let _ =
                    fetch_layers_on_channel(&mut channel, &mut remaining, &mut collected, &cancel)
                        .await;
            };
            let _ = run_in_optional_scope(scope, dial_and_fetch).await;
        }

        if remaining.iter().any(Option::is_some) {
            bail!("no peer supplied authenticated v2 piece layers");
        }
        Ok(collected.into_iter().flatten().collect())
    }

    fn spawn_peer(
        &self,
        conn_id: u64,
        candidate: CandidatePeer,
        pool_tx: mpsc::Sender<PoolMessage>,
        cancel: CancellationToken,
    ) {
        let routes = self.routes.clone();
        let local = self.local;
        let expected = self.expected;
        let port = self.port;
        let scope = candidate.origin.scope();
        let outer_scope = scope.clone();
        tokio::spawn(async move {
            // Track whether this connection was admitted so terminal cleanup ALWAYS
            // releases either the dial slot or the active peer slot even if
            // `PeerScope::run` drops `work` mid-flight on tracker rotation.
            let admitted_peer = std::sync::Arc::new(std::sync::Mutex::new(None::<[u8; 20]>));
            let admitted_for_work = std::sync::Arc::clone(&admitted_peer);
            let tx_for_work = pool_tx.clone();
            let work = async move {
                let conn = connect_socket(
                    &routes,
                    local,
                    expected,
                    port,
                    candidate.target.clone(),
                    candidate.topic,
                    None,
                    scope,
                    cancel.clone(),
                )
                .await;
                let Ok(mut channel) = conn else {
                    return;
                };
                let peer_id = channel.peer_id;
                let v2 = channel.v2;
                let (cmd_tx, mut cmd_rx) = mpsc::channel::<PeerCommand>(32);
                if tx_for_work
                    .send(PoolMessage::Connected {
                        conn_id,
                        peer_id,
                        v2,
                        candidate,
                        cmd_tx,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
                *admitted_for_work.lock().expect("admitted_peer lock") = Some(peer_id);
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        maybe_cmd = cmd_rx.recv() => {
                            match maybe_cmd {
                                None => break,
                                Some(PeerCommand::TakeChannel(reply)) => {
                                    let _ = reply.send(channel);
                                    return;
                                }
                                Some(PeerCommand::RequestPiece(piece)) => {
                                    let Some(frame) = channel
                                        .extensions
                                        .as_ref()
                                        .and_then(|map| map.frame(&UtMetadataMessage::Request { piece }))
                                    else {
                                        break;
                                    };
                                    if timeout(INACTIVITY, channel.wire.send(frame)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        received = timeout(INACTIVITY, channel.receive()) => {
                            let Ok(Ok(Reception::Metadata(event))) = received else {
                                break;
                            };
                            let advertised_size = channel
                                .extensions
                                .as_ref()
                                .and_then(PeerExtensionMap::metadata_size);
                            if let MetadataEvent::PieceReceived { total_size, .. } = &event
                                && advertised_size != Some(*total_size)
                            {
                                break;
                            }
                            if tx_for_work
                                .send(PoolMessage::Event {
                                    conn_id,
                                    peer_id,
                                    event,
                                    advertised_size,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                }
            };
            let _ = run_in_optional_scope(outer_scope, work).await;
            let admitted = *admitted_peer.lock().expect("admitted_peer lock");
            match admitted {
                Some(peer_id) => {
                    let _ = pool_tx
                        .send(PoolMessage::Disconnected { conn_id, peer_id })
                        .await;
                }
                None => {
                    let _ = pool_tx.send(PoolMessage::DialFinished).await;
                }
            }
        });
    }

    async fn connect_peer(
        &self,
        endpoint: PeerTarget,
        topic: [u8; 20],
        proof_topic: Option<[u8; 20]>,
        scope: Option<PeerScope>,
        cancel: CancellationToken,
    ) -> Result<MetadataChannel> {
        connect_socket(
            &self.routes,
            self.local,
            self.expected,
            self.port,
            endpoint,
            topic,
            proof_topic,
            scope,
            cancel,
        )
        .await
    }
}

async fn run_in_optional_scope<F: std::future::Future>(
    scope: Option<PeerScope>,
    future: F,
) -> Option<F::Output> {
    match scope {
        Some(active) => active.run(future).await,
        None => Some(future.await),
    }
}

async fn fetch_layers_on_channel(
    channel: &mut MetadataChannel,
    remaining: &mut [Option<LayerPlan>],
    collected: &mut [Option<(Vec<u8>, Vec<u8>)>],
    cancel: &CancellationToken,
) -> Result<()> {
    for idx in 0..remaining.len() {
        let Some(plan) = remaining[idx].as_ref() else {
            continue;
        };
        let mut hashes = Vec::new();
        let mut ok = true;
        for block in plan.requests() {
            let reply = tokio::select! {
                _ = cancel.cancelled() => bail!("magnet resolution cancelled"),
                res = timeout(INACTIVITY, channel.proof(block.message())) => res,
            };
            let Ok(Ok(response)) = reply else {
                ok = false;
                break;
            };
            let Ok(chunk) = block.authenticated(&response) else {
                ok = false;
                break;
            };
            hashes.extend_from_slice(chunk);
        }
        if !ok {
            break;
        }
        if let Ok(layer) = plan.clone().finish(hashes) {
            collected[idx] = Some(layer);
            remaining[idx] = None;
        }
    }
    Ok(())
}

fn dispatch_actions(
    actions: Vec<MetadataAction>,
    transfer: &mut MetadataDownload,
    active_peers: &mut HashMap<[u8; 20], PeerSlot>,
    pending_deadlines: &mut HashMap<([u8; 20], u32), Instant>,
    piece_timeout: Duration,
) {
    let mut queue = actions;
    while !queue.is_empty() {
        let deadline = Instant::now() + piece_timeout;
        let mut dead_peers = Vec::new();
        for action in std::mem::take(&mut queue) {
            if let MetadataAction::SendRequest { peer_id, piece } = action
                && let Some(slot) = active_peers.get(&peer_id)
            {
                match slot.cmd_tx.try_send(PeerCommand::RequestPiece(piece)) {
                    Ok(()) => {
                        pending_deadlines.insert((peer_id, piece), deadline);
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        if !dead_peers.contains(&peer_id) {
                            dead_peers.push(peer_id);
                        }
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        pending_deadlines.insert((peer_id, piece), deadline);
                    }
                }
            }
        }
        for peer_id in dead_peers {
            active_peers.remove(&peer_id);
            pending_deadlines.retain(|&(pid, _), _| pid != peer_id);
            let dummy = MetadataDownload::new(MetadataIdentity::V1([0; 20]));
            let current = std::mem::replace(transfer, dummy);
            let (next, reassigned) =
                current.transition(MetadataEvent::PeerDisconnected { peer_id });
            *transfer = next;
            queue.extend(reassigned);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn connect_socket(
    routes: &SwarmRoutes,
    local: [u8; 20],
    expected: MetadataIdentity,
    port: Option<std::num::NonZeroU16>,
    endpoint: PeerTarget,
    topic: [u8; 20],
    proof_topic: Option<[u8; 20]>,
    scope: Option<PeerScope>,
    cancel: CancellationToken,
) -> Result<MetadataChannel> {
    let v2 = proof_topic.is_some()
        || matches!(expected, MetadataIdentity::V2(_))
        || expected.alternate() == Some(topic);
    let swarm = if v2 {
        SwarmIdentity::from_info(proof_topic.unwrap_or(topic), TorrentVersion::V2Only, None)?
    } else {
        SwarmIdentity::new(topic, Discovery::TrackerOnly)
    };
    let network = routes.network(swarm);
    let handshake = OutboundHandshake::new(local, network.clone()).with_scope(scope);
    let incoming = tokio::select! {
        _ = cancel.cancelled() => bail!("cancelled"),
        res = handshake.dial(endpoint, DIAL_TIMEOUT) => res?,
    };
    let (stream, addr, peer_id, capabilities) = incoming
        .admit::<()>(&HashMap::new())
        .context("duplicate metadata peer")?;
    let mut wire = Framed::new(
        stream,
        PeerCodec::for_pieces(crate::bep::bep_0052::metainfo::V2TorrentInfo::MAX_PIECES as u32),
    );
    if capabilities.fast() {
        wire.send(PeerMessage::HaveNone).await?;
    }
    let extensions = if capabilities.extensions() {
        let map = network.extensions(LocalExtensionMap::default().tracker_only());
        wire.send(map.offer(addr.ip(), port.map(std::num::NonZeroU16::get), None, false))
            .await?;
        Some(map)
    } else {
        ensure!(proof_topic.is_some(), "metadata peer lacks BEP 10");
        None
    };
    Ok(MetadataChannel {
        wire,
        extensions,
        peer_id,
        v2,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::{
        bep_0003::handshake::Handshake,
        bep_0005::{
            node::DhtNode,
            node_id::NodeId,
            rpc::{CompactPeerInfo, KrpcMessage, QueryKind, ResponseKind},
        },
        bep_0009::Magnet,
        bep_0010::{ExtensionMessage, UT_METADATA_ID},
        bep_0052::layers::PieceLayers,
    };
    use crate::swarm::magnet::MagnetLookup;
    use crate::tracker::{ExtraTrackers, TrackerClient};
    use axum::{Router, routing::get};
    use futures::StreamExt;
    use serde_bencode::value::Value::{Bytes, Dict, Int};
    use sha1::{Digest, Sha1};
    use sha2::Sha256;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::net::{TcpListener, UdpSocket};

    /// Build a valid v1 info dictionary > 16 KiB (spans 2 metadata pieces).
    fn multi_piece_info(private: bool) -> Vec<u8> {
        let pieces = vec![0xab; 1024 * 20];
        let mut dict = HashMap::new();
        dict.insert(b"length".to_vec(), Int(1024 * 16384));
        dict.insert(b"name".to_vec(), Bytes(b"multi-piece.bin".to_vec()));
        dict.insert(b"piece length".to_vec(), Int(16384));
        dict.insert(b"pieces".to_vec(), Bytes(pieces));
        if private {
            dict.insert(b"private".to_vec(), Int(1));
        }
        serde_bencode::to_bytes(&Dict(dict)).unwrap()
    }

    #[allow(clippy::too_many_arguments)]
    async fn serve_subset_coordinated(
        listener: TcpListener,
        topic: [u8; 20],
        info: Vec<u8>,
        peer_id: [u8; 20],
        serve_pieces: Vec<u32>,
        stall_others: bool,
        on_ready: Option<oneshot::Sender<()>>,
        offer_gate: Option<oneshot::Receiver<()>>,
        mut on_first_data: Option<oneshot::Sender<()>>,
    ) {
        let size = info.len();
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(hs) = Handshake::read(&mut stream).await else {
            return;
        };
        if !hs.identifies(&topic) {
            return;
        }
        if Handshake::new(topic, peer_id)
            .write(&mut stream)
            .await
            .is_err()
        {
            return;
        }
        let mut wire = Framed::new(stream, PeerCodec::default());
        let _ = wire.next().await; // HaveNone
        let _ = wire.next().await; // BEP 10 offer
        if let Some(tx) = on_ready {
            let _ = tx.send(());
        }
        if let Some(gate) = offer_gate {
            let _ = gate.await;
        }
        let _ = wire
            .send(PeerMessage::Extended {
                ext_id: 0,
                payload: format!("d1:md11:ut_metadatai7ee13:metadata_sizei{size}ee").into_bytes(),
            })
            .await;

        while let Some(Ok(msg)) = wire.next().await {
            if let PeerMessage::Extended { ext_id: 7, payload } = msg
                && let Ok(UtMetadataMessage::Request { piece }) =
                    UtMetadataMessage::decode(&payload)
            {
                if serve_pieces.contains(&piece) {
                    let start = (piece as usize) * METADATA_PIECE_SIZE;
                    let end = (start + METADATA_PIECE_SIZE).min(size);
                    let reply = PeerMessage::Extended {
                        ext_id: UT_METADATA_ID,
                        payload: UtMetadataMessage::Data {
                            piece,
                            total_size: size as u64,
                            data: info[start..end].to_vec(),
                        }
                        .encode(),
                    };
                    let _ = wire.send(reply).await;
                    if let Some(tx) = on_first_data.take() {
                        let _ = tx.send(());
                    }
                } else if !stall_others {
                    let reply = PeerMessage::Extended {
                        ext_id: UT_METADATA_ID,
                        payload: UtMetadataMessage::Reject { piece }.encode(),
                    };
                    let _ = wire.send(reply).await;
                }
            }
        }
    }

    async fn serve_subset(
        listener: TcpListener,
        info: Vec<u8>,
        peer_id: [u8; 20],
        serve_pieces: Vec<u32>,
        stall_others: bool,
    ) {
        let topic: [u8; 20] = Sha1::digest(&info).into();
        serve_subset_coordinated(
            listener,
            topic,
            info,
            peer_id,
            serve_pieces,
            stall_others,
            None,
            None,
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn pool_combines_pieces_from_two_peers_and_reassigns_stalled_piece() -> Result<()> {
        let info = multi_piece_info(false);
        assert!(info.len() > METADATA_PIECE_SIZE);
        let hash: [u8; 20] = Sha1::digest(&info).into();

        let listener_a = TcpListener::bind("127.0.0.1:0").await?;
        let addr_a = listener_a.local_addr()?;
        let listener_b = TcpListener::bind("127.0.0.1:0").await?;
        let addr_b = listener_b.local_addr()?;

        // Wait until peer B finishes its handshake before peer A advertises
        // metadata, and gate peer B's metadata offer until peer A serves piece 0
        // so peer B cannot reject piece 0 first or miss A's piece timeout.
        let (b_ready_tx, b_ready_rx) = oneshot::channel();
        let (a_served_tx, a_served_rx) = oneshot::channel();
        let task_a = tokio::spawn(serve_subset_coordinated(
            listener_a,
            hash,
            info.clone(),
            [0x11; 20],
            vec![0],
            true,
            None,
            Some(b_ready_rx),
            Some(a_served_tx),
        ));
        let task_b = tokio::spawn(serve_subset_coordinated(
            listener_b,
            hash,
            info.clone(),
            [0x22; 20],
            vec![1],
            false,
            Some(b_ready_tx),
            Some(a_served_rx),
            None,
        ));

        let (tx, rx) = mpsc::channel(16);
        tx.send(CandidatePeer {
            target: addr_a.into(),
            topic: hash,
            origin: CandidateOrigin::Untrusted,
        })
        .await?;
        tx.send(CandidatePeer {
            target: addr_b.into(),
            topic: hash,
            origin: CandidateOrigin::Untrusted,
        })
        .await?;
        drop(tx);

        let pool = MetadataPool::new(
            SwarmRoutes::default(),
            [0x01; 20],
            MetadataIdentity::V1(hash),
            None,
            Vec::new(),
        )
        .with_piece_timeout(Duration::from_millis(600));
        let (progress_tx, progress_rx) = watch::channel(MetadataProgress::default());
        let cancel = CancellationToken::new();

        let resolved = timeout(
            Duration::from_secs(5),
            pool.run(rx, &progress_tx, cancel.child_token(), cancel),
        )
        .await??;
        let (meta, _) = resolved.into_parts();
        assert_eq!(meta.info_hash, hash);
        assert_eq!(meta.info_dict_bytes, info);
        assert_eq!(progress_rx.borrow().pieces_total, Some(2));
        assert_eq!(progress_rx.borrow().pieces_received, 2);
        assert!(progress_rx.borrow().awaiting_registration());

        task_a.abort();
        task_b.abort();
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_peer_id_connection_does_not_evict_live_peer() -> Result<()> {
        let info = multi_piece_info(false);
        let hash: [u8; 20] = Sha1::digest(&info).into();
        let shared_peer_id = [0x66; 20];

        // Two distinct listeners returning the exact same peer_id (mirrors dual-stack or
        // hybrid dual-topic connections to the same remote client).
        let l1 = TcpListener::bind("127.0.0.1:0").await?;
        let a1 = l1.local_addr()?;
        let l2 = TcpListener::bind("127.0.0.1:0").await?;
        let a2 = l2.local_addr()?;

        let t1 = tokio::spawn(serve_subset(
            l1,
            info.clone(),
            shared_peer_id,
            vec![0, 1],
            false,
        ));
        let t2 = tokio::spawn(serve_subset(
            l2,
            info.clone(),
            shared_peer_id,
            vec![0, 1],
            false,
        ));

        let (tx, rx) = mpsc::channel(16);
        tx.send(CandidatePeer {
            target: a1.into(),
            topic: hash,
            origin: CandidateOrigin::Untrusted,
        })
        .await?;
        tx.send(CandidatePeer {
            target: a2.into(),
            topic: hash,
            origin: CandidateOrigin::Untrusted,
        })
        .await?;
        drop(tx);

        let pool = MetadataPool::new(
            SwarmRoutes::default(),
            [0x01; 20],
            MetadataIdentity::V1(hash),
            None,
            Vec::new(),
        );
        let (progress_tx, _) = watch::channel(MetadataProgress::default());
        let cancel = CancellationToken::new();

        let resolved = timeout(
            Duration::from_secs(5),
            pool.run(rx, &progress_tx, cancel.child_token(), cancel),
        )
        .await??;
        assert_eq!(resolved.into_parts().0.info_hash, hash);

        t1.abort();
        t2.abort();
        Ok(())
    }

    #[tokio::test]
    async fn single_connection_v2_peer_serves_metadata_and_layers_without_redial() -> Result<()> {
        let data = [b'v'; 16384];
        let layer = Sha256::digest(data).repeat(2);
        let root = Sha256::digest(&layer).to_vec();
        let leaf = Dict(
            [
                (b"length".to_vec(), Int(32768)),
                (b"pieces root".to_vec(), Bytes(root.clone())),
            ]
            .into(),
        );
        let mut tree = HashMap::new();
        tree.insert(b"file.bin".to_vec(), Dict([(Vec::new(), leaf)].into()));
        let info = serde_bencode::to_bytes(&Dict(
            [
                (b"file tree".to_vec(), Dict(tree)),
                (b"meta version".to_vec(), Int(2)),
                (b"name".to_vec(), Bytes(b"v2only".to_vec())),
                (b"piece length".to_vec(), Int(16384)),
            ]
            .into(),
        ))?;
        let v2_full: [u8; 32] = Sha256::digest(&info).into();
        let v2_wire: [u8; 20] = *v2_full.first_chunk().unwrap();
        let layers = PieceLayers::from_rows(16384, vec![(root, layer)]);

        // Accept ONLY ONE TCP connection: serves both metadata AND BEP 52 HashRequest on it.
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let info_clone = info.clone();
        let peer_task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let hs = Handshake::read(&mut stream).await.unwrap();
            assert!(hs.identifies(&v2_wire));
            Handshake::new(v2_wire, [0x88; 20])
                .write(&mut stream)
                .await
                .unwrap();
            let mut wire = Framed::new(stream, PeerCodec::default());
            let _ = wire.next().await;
            let _ = wire.next().await;
            let size = info_clone.len();
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: format!("d1:md11:ut_metadatai9ee13:metadata_sizei{size}ee").into_bytes(),
            })
            .await
            .unwrap();
            while let Some(Ok(msg)) = wire.next().await {
                match msg {
                    PeerMessage::Extended { ext_id: 9, payload } => {
                        if let Ok(UtMetadataMessage::Request { piece: 0 }) =
                            UtMetadataMessage::decode(&payload)
                        {
                            wire.send(PeerMessage::Extended {
                                ext_id: UT_METADATA_ID,
                                payload: UtMetadataMessage::Data {
                                    piece: 0,
                                    total_size: size as u64,
                                    data: info_clone.clone(),
                                }
                                .encode(),
                            })
                            .await
                            .unwrap();
                        }
                    }
                    PeerMessage::HashRequest(req) => {
                        wire.send(layers.answer(req).into()).await.unwrap();
                    }
                    _ => {}
                }
            }
        });

        let (tx, rx) = mpsc::channel(4);
        tx.send(CandidatePeer {
            target: addr.into(),
            topic: v2_wire,
            origin: CandidateOrigin::Untrusted,
        })
        .await?;
        drop(tx);

        let pool = MetadataPool::new(
            SwarmRoutes::default(),
            [0x01; 20],
            MetadataIdentity::V2(v2_full),
            None,
            Vec::new(),
        );
        let (progress_tx, _) = watch::channel(MetadataProgress::default());
        let cancel = CancellationToken::new();

        let resolved = timeout(
            Duration::from_secs(5),
            pool.run(rx, &progress_tx, cancel.child_token(), cancel),
        )
        .await??;
        let (meta, _) = resolved.into_parts();
        assert_eq!(meta.info_dict_bytes, info);
        assert_eq!(meta.v2().unwrap().identity_bytes(), &v2_full);

        peer_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn resolve_continuous_falls_back_from_dead_tr_to_dht_and_cancels_public_on_private()
    -> Result<()> {
        for private in [false, true] {
            let info = multi_piece_info(private);
            let hash: [u8; 20] = Sha1::digest(&info).into();

            let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
            let peer_addr = peer_listener.local_addr()?;
            let peer_task = tokio::spawn(serve_subset(
                peer_listener,
                info.clone(),
                [0x33; 20],
                vec![0, 1],
                false,
            ));

            // Dead tracker (closed port on loopback) + working DHT responder.
            let dead_listener = TcpListener::bind("127.0.0.1:0").await?;
            let dead_addr = dead_listener.local_addr()?;
            drop(dead_listener);

            let cancel = CancellationToken::new();
            let _guard = cancel.clone().drop_guard();
            let dht = DhtNode::start("127.0.0.1:0".parse()?, cancel.clone()).await?;
            let router = UdpSocket::bind("127.0.0.1:0").await?;
            let router_addr = router.local_addr()?;
            let router_cancel = cancel.clone();
            let dht_queries = Arc::new(AtomicUsize::new(0));
            let dht_queries_clone = dht_queries.clone();
            tokio::spawn(async move {
                let id = NodeId::from([0x55; 20]);
                let mut buf = [0u8; 1500];
                loop {
                    let (n, src) = tokio::select! {
                        _ = router_cancel.cancelled() => break,
                        res = router.recv_from(&mut buf) => match res {
                            Ok(v) => v,
                            Err(_) => break,
                        }
                    };
                    let Ok(KrpcMessage::Query {
                        transaction_id,
                        query,
                    }) = KrpcMessage::decode(&buf[..n])
                    else {
                        continue;
                    };
                    let response = match query {
                        QueryKind::Ping { .. } => ResponseKind::Ping { id },
                        QueryKind::GetPeers { .. } => {
                            dht_queries_clone.fetch_add(1, Ordering::SeqCst);
                            ResponseKind::GetPeers {
                                id,
                                token: vec![1],
                                nodes: Default::default(),
                                values: vec![CompactPeerInfo { addr: peer_addr }],
                                filters: None,
                            }
                        }
                        _ => continue,
                    };
                    let _ = router
                        .send_to(
                            &KrpcMessage::Response {
                                transaction_id,
                                response,
                            }
                            .encode()
                            .unwrap(),
                            src,
                        )
                        .await;
                }
            });
            dht.ping(router_addr).await?;
            assert!(timeout(Duration::from_secs(2), dht.wait_for_bootstrap()).await?);

            let lookup = MagnetLookup::new(
                SwarmRoutes::new(Some(dht)),
                Arc::new(TrackerClient::new()),
                [0x09; 20],
                None,
            );
            let uri = format!(
                "magnet:?xt=urn:btih:{}&tr=http://{dead_addr}/announce",
                hex::encode(hash)
            );
            let magnet = Magnet::try_from(uri.as_str())?;
            let (progress_tx, progress_rx) = watch::channel(MetadataProgress::default());

            if !private {
                let resolved = timeout(
                    Duration::from_secs(10),
                    lookup.resolve_continuous(
                        &magnet,
                        DiscoveryPolicy::FallbackPublic,
                        progress_tx,
                        cancel.clone(),
                    ),
                )
                .await??;
                let (meta, _) = resolved.into_parts();
                assert_eq!(meta.info_hash, hash);
                assert_eq!(
                    meta.tracker_url_tiers,
                    vec![vec![format!("http://{dead_addr}/announce")]]
                );
            } else {
                // Private torrent discovered via untrusted DHT must NOT resolve, and public
                // discovery must stop immediately upon authenticating private metadata.
                let outcome = timeout(
                    Duration::from_secs(5),
                    lookup.resolve_continuous(
                        &magnet,
                        DiscoveryPolicy::FallbackPublic,
                        progress_tx,
                        cancel.clone(),
                    ),
                )
                .await;
                assert!(
                    outcome.is_err(),
                    "private torrent must never resolve from untrusted DHT peer"
                );
                let detail = progress_rx.borrow().last_error.clone();
                assert!(
                    detail.as_deref().is_some_and(|s| s.contains("Private")),
                    "expected private tracker diagnostic, got {detail:?}"
                );
            }
            peer_task.abort();
        }
        Ok(())
    }

    #[tokio::test]
    async fn working_magnet_tracker_skips_public_dht_and_extra_fallback() -> Result<()> {
        let info = multi_piece_info(false);
        let hash: [u8; 20] = Sha1::digest(&info).into();

        let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer_addr = peer_listener.local_addr()?;
        let peer_task = tokio::spawn(serve_subset(
            peer_listener,
            info.clone(),
            [0x45; 20],
            vec![0, 1],
            false,
        ));

        let std::net::IpAddr::V4(ip) = peer_addr.ip() else {
            unreachable!();
        };
        let mut reply = b"d8:intervali60e5:peers6:".to_vec();
        reply.extend_from_slice(&ip.octets());
        reply.extend_from_slice(&peer_addr.port().to_be_bytes());
        reply.push(b'e');

        let tr_listener = TcpListener::bind("127.0.0.1:0").await?;
        let tr_addr = tr_listener.local_addr()?;
        let tr_app =
            Router::new().route("/announce", get(move || std::future::ready(reply.clone())));
        let tr_task = tokio::spawn(async move {
            let _ = axum::serve(tr_listener, tr_app).await;
        });

        let extra_hits = Arc::new(AtomicUsize::new(0));
        let extra_hits_clone = extra_hits.clone();
        let extra_listener = TcpListener::bind("127.0.0.1:0").await?;
        let extra_addr = extra_listener.local_addr()?;
        let extra_app = Router::new().route(
            "/announce",
            get(move || {
                extra_hits_clone.fetch_add(1, Ordering::SeqCst);
                std::future::ready(b"d8:intervali60e5:peers0:e".to_vec())
            }),
        );
        let extra_task = tokio::spawn(async move {
            let _ = axum::serve(extra_listener, extra_app).await;
        });

        let extra = ExtraTrackers::static_trackers(vec![format!("http://{extra_addr}/announce")]);
        let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
        let lookup = MagnetLookup::new(SwarmRoutes::default(), client, [0x08; 20], None);

        let uri = format!(
            "magnet:?xt=urn:btih:{}&tr=http://{tr_addr}/announce",
            hex::encode(hash)
        );
        let magnet = Magnet::try_from(uri.as_str())?;
        let (progress_tx, _) = watch::channel(MetadataProgress::default());
        let cancel = CancellationToken::new();

        let resolved = timeout(
            Duration::from_secs(5),
            lookup.resolve_continuous(
                &magnet,
                DiscoveryPolicy::FallbackPublic,
                progress_tx,
                cancel,
            ),
        )
        .await??;
        assert_eq!(resolved.into_parts().0.info_hash, hash);
        assert_eq!(
            extra_hits.load(Ordering::SeqCst),
            0,
            "extra public trackers must not be queried when magnet's tr= tracker works"
        );

        tr_task.abort();
        extra_task.abort();
        peer_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn silent_dht_never_blocks_fast_extra_tracker() -> Result<()> {
        let info = multi_piece_info(false);
        let hash: [u8; 20] = Sha1::digest(&info).into();

        let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer_addr = peer_listener.local_addr()?;
        let peer_task = tokio::spawn(serve_subset(
            peer_listener,
            info.clone(),
            [0x44; 20],
            vec![0, 1],
            false,
        ));

        let cancel = CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        let dht = DhtNode::start("127.0.0.1:0".parse()?, cancel.clone()).await?;

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await?;
        let tracker_addr = tracker_listener.local_addr()?;
        let std::net::IpAddr::V4(ip) = peer_addr.ip() else {
            unreachable!();
        };
        let mut reply = b"d8:intervali60e5:peers6:".to_vec();
        reply.extend_from_slice(&ip.octets());
        reply.extend_from_slice(&peer_addr.port().to_be_bytes());
        reply.push(b'e');
        let app = Router::new().route("/announce", get(move || std::future::ready(reply.clone())));
        let tracker_task = tokio::spawn(async move {
            let _ = axum::serve(tracker_listener, app).await;
        });

        let extra = ExtraTrackers::static_trackers(vec![format!("http://{tracker_addr}/announce")]);
        let client = Arc::new(TrackerClient::new().with_extra_trackers(extra));
        let lookup = MagnetLookup::new(SwarmRoutes::new(Some(dht)), client, [0x07; 20], None);

        let uri = format!("magnet:?xt=urn:btih:{}", hex::encode(hash));
        let magnet = Magnet::try_from(uri.as_str())?;
        let (progress_tx, _) = watch::channel(MetadataProgress::default());

        let resolved = timeout(
            Duration::from_secs(3),
            lookup.resolve_continuous(
                &magnet,
                DiscoveryPolicy::FallbackPublic,
                progress_tx,
                cancel.clone(),
            ),
        )
        .await??;
        let (meta, _) = resolved.into_parts();
        assert_eq!(meta.info_hash, hash);
        assert!(meta.tracker_url_tiers.is_empty());

        tracker_task.abort();
        peer_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn revoked_tracker_scope_releases_slots_and_allows_subsequent_peers_to_resolve()
    -> Result<()> {
        let info = multi_piece_info(false);
        let hash: [u8; 20] = Sha1::digest(&info).into();

        // Fill the pool with 16 unresponsive authorized peers under a PrivateTracker scope,
        // then drop the TrackerSession to revoke the scope and verify slots are released.
        let registry = crate::bep::bep_0027::TrackerRegistry::default();
        let session = crate::tracker::TrackerSession::new(
            Arc::new(TrackerClient::new()),
            crate::bep::bep_0012::AnnounceList::from_tiers(vec![vec![
                "http://127.0.0.1:1/announce".to_owned(),
            ]]),
            registry.participate(hash, Discovery::TrackerOnly),
            hash,
            [0x01; 20],
            None,
            1,
        );
        let scope = session.bind_outbound().expect("private tracker scope");

        let mut silent_listeners = Vec::new();
        let (tx, rx) = mpsc::channel(32);
        for _ in 0..16 {
            let l = TcpListener::bind("127.0.0.1:0").await?;
            let a = l.local_addr()?;
            silent_listeners.push(l);
            tx.send(CandidatePeer {
                target: a.into(),
                topic: hash,
                origin: CandidateOrigin::AuthorizedTracker {
                    scope: Some(scope.clone()),
                    tier_index: 0,
                },
            })
            .await?;
        }

        let good_listener = TcpListener::bind("127.0.0.1:0").await?;
        let good_addr = good_listener.local_addr()?;
        let good_task = tokio::spawn(serve_subset(
            good_listener,
            info.clone(),
            [0x59; 20],
            vec![0, 1],
            false,
        ));

        let pool = MetadataPool::new(
            SwarmRoutes::default(),
            [0x01; 20],
            MetadataIdentity::V1(hash),
            None,
            Vec::new(),
        );
        let (progress_tx, _) = watch::channel(MetadataProgress::default());
        let cancel = CancellationToken::new();

        let tx_clone = tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(session);
            let _ = tx_clone
                .send(CandidatePeer {
                    target: good_addr.into(),
                    topic: hash,
                    origin: CandidateOrigin::Untrusted,
                })
                .await;
            drop(tx_clone);
        });
        drop(tx);

        let resolved = timeout(
            Duration::from_secs(5),
            pool.run(rx, &progress_tx, cancel.child_token(), cancel),
        )
        .await??;
        assert_eq!(resolved.into_parts().0.info_hash, hash);

        drop(silent_listeners);
        good_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn rejected_peers_evict_immediately_and_free_slots_for_queued_peer() -> Result<()> {
        // Exercise both v1 immediate eviction and v2 full-pool slot reclamation.
        for v2 in [false, true] {
            let (info, topic, expected, serve_pieces) = if v2 {
                let root = Sha256::digest([b'v'; 16384]).to_vec();
                let leaf = Dict(
                    [
                        (b"length".to_vec(), Int(16384)),
                        (b"pieces root".to_vec(), Bytes(root)),
                    ]
                    .into(),
                );
                let mut tree = HashMap::new();
                tree.insert(b"file.bin".to_vec(), Dict([(Vec::new(), leaf)].into()));
                let info = serde_bencode::to_bytes(&Dict(
                    [
                        (b"file tree".to_vec(), Dict(tree)),
                        (b"meta version".to_vec(), Int(2)),
                        (b"name".to_vec(), Bytes(b"v2single".to_vec())),
                        (b"piece length".to_vec(), Int(16384)),
                    ]
                    .into(),
                ))?;
                let v2_full: [u8; 32] = Sha256::digest(&info).into();
                let v2_wire: [u8; 20] = *v2_full.first_chunk().unwrap();
                (info, v2_wire, MetadataIdentity::V2(v2_full), vec![0])
            } else {
                let info = multi_piece_info(false);
                let hash: [u8; 20] = Sha1::digest(&info).into();
                (info, hash, MetadataIdentity::V1(hash), vec![0, 1])
            };

            // Fill all concurrent peer slots with peers that advertise metadata but
            // reject piece requests, followed by one good peer queued behind them.
            let (tx, rx) = mpsc::channel(32);
            let mut reject_tasks = Vec::new();
            for idx in 0..MAX_CONCURRENT_PEERS {
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let addr = listener.local_addr()?;
                reject_tasks.push(tokio::spawn(serve_subset_coordinated(
                    listener,
                    topic,
                    info.clone(),
                    [0xa0 + idx as u8; 20],
                    Vec::new(),
                    false,
                    None,
                    None,
                    None,
                )));
                tx.send(CandidatePeer {
                    target: addr.into(),
                    topic,
                    origin: CandidateOrigin::Untrusted,
                })
                .await?;
            }

            let good_listener = TcpListener::bind("127.0.0.1:0").await?;
            let good_addr = good_listener.local_addr()?;
            let good_task = tokio::spawn(serve_subset_coordinated(
                good_listener,
                topic,
                info.clone(),
                [0x5a; 20],
                serve_pieces,
                false,
                None,
                None,
                None,
            ));
            tx.send(CandidatePeer {
                target: good_addr.into(),
                topic,
                origin: CandidateOrigin::Untrusted,
            })
            .await?;
            drop(tx);

            // Default PIECE_TIMEOUT is 10s and INACTIVITY is 15s; resolving within
            // 5s proves rejecting peers are evicted/reclaimed immediately.
            let pool = MetadataPool::new(
                SwarmRoutes::default(),
                [0x01; 20],
                expected,
                None,
                Vec::new(),
            );
            let (progress_tx, _) = watch::channel(MetadataProgress::default());
            let cancel = CancellationToken::new();

            let resolved = timeout(
                Duration::from_secs(5),
                pool.run(rx, &progress_tx, cancel.child_token(), cancel),
            )
            .await??;
            assert_eq!(resolved.into_parts().0.info_dict_bytes, info);

            for task in reject_tasks {
                task.abort();
            }
            good_task.abort();
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_v2_peer_stays_open_for_single_connection_layer_fetch() -> Result<()> {
        let data = [b'v'; 16384];
        let layer = Sha256::digest(data).repeat(2);
        let root = Sha256::digest(&layer).to_vec();
        let leaf = Dict(
            [
                (b"length".to_vec(), Int(32768)),
                (b"pieces root".to_vec(), Bytes(root.clone())),
            ]
            .into(),
        );
        let mut tree = HashMap::new();
        tree.insert(b"file.bin".to_vec(), Dict([(Vec::new(), leaf)].into()));
        let info = serde_bencode::to_bytes(&Dict(
            [
                (b"file tree".to_vec(), Dict(tree)),
                (b"meta version".to_vec(), Int(2)),
                (b"name".to_vec(), Bytes(b"v2only".to_vec())),
                (b"piece length".to_vec(), Int(16384)),
            ]
            .into(),
        ))?;
        let v2_full: [u8; 32] = Sha256::digest(&info).into();
        let v2_wire: [u8; 20] = *v2_full.first_chunk().unwrap();
        let layers = PieceLayers::from_rows(16384, vec![(root, layer)]);

        let (a_rejected_tx, a_rejected_rx) = oneshot::channel();

        // Peer A accepts ONLY ONE TCP connection: rejects ut_metadata, serves BEP 52 HashRequest.
        let listener_a = TcpListener::bind("127.0.0.1:0").await?;
        let addr_a = listener_a.local_addr()?;
        let size = info.len();
        let peer_a = tokio::spawn(async move {
            let (mut stream, _) = listener_a.accept().await.unwrap();
            let hs = Handshake::read(&mut stream).await.unwrap();
            assert!(hs.identifies(&v2_wire));
            Handshake::new(v2_wire, [0x91; 20])
                .write(&mut stream)
                .await
                .unwrap();
            let mut wire = Framed::new(stream, PeerCodec::default());
            let _ = wire.next().await;
            let _ = wire.next().await;
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: format!("d1:md11:ut_metadatai9ee13:metadata_sizei{size}ee").into_bytes(),
            })
            .await
            .unwrap();
            let mut signaled = Some(a_rejected_tx);
            while let Some(Ok(msg)) = wire.next().await {
                match msg {
                    PeerMessage::Extended { ext_id: 9, payload } => {
                        if let Ok(UtMetadataMessage::Request { piece }) =
                            UtMetadataMessage::decode(&payload)
                        {
                            wire.send(PeerMessage::Extended {
                                ext_id: UT_METADATA_ID,
                                payload: UtMetadataMessage::Reject { piece }.encode(),
                            })
                            .await
                            .unwrap();
                            if let Some(tx) = signaled.take() {
                                let _ = tx.send(());
                            }
                        }
                    }
                    PeerMessage::HashRequest(req) => {
                        wire.send(layers.answer(req).into()).await.unwrap();
                    }
                    _ => {}
                }
            }
        });

        // Peer B supplies authenticated v2 metadata after Peer A rejects, but rejects HashRequest.
        let listener_b = TcpListener::bind("127.0.0.1:0").await?;
        let addr_b = listener_b.local_addr()?;
        let info_clone = info.clone();
        let peer_b = tokio::spawn(async move {
            let (mut stream, _) = listener_b.accept().await.unwrap();
            let hs = Handshake::read(&mut stream).await.unwrap();
            assert!(hs.identifies(&v2_wire));
            Handshake::new(v2_wire, [0x92; 20])
                .write(&mut stream)
                .await
                .unwrap();
            let mut wire = Framed::new(stream, PeerCodec::default());
            let _ = wire.next().await;
            let _ = wire.next().await;
            let _ = a_rejected_rx.await;
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: format!("d1:md11:ut_metadatai9ee13:metadata_sizei{size}ee").into_bytes(),
            })
            .await
            .unwrap();
            while let Some(Ok(msg)) = wire.next().await {
                match msg {
                    PeerMessage::Extended { ext_id: 9, payload } => {
                        if let Ok(UtMetadataMessage::Request { piece: 0 }) =
                            UtMetadataMessage::decode(&payload)
                        {
                            wire.send(PeerMessage::Extended {
                                ext_id: UT_METADATA_ID,
                                payload: UtMetadataMessage::Data {
                                    piece: 0,
                                    total_size: size as u64,
                                    data: info_clone.clone(),
                                }
                                .encode(),
                            })
                            .await
                            .unwrap();
                        }
                    }
                    PeerMessage::HashRequest(req) => {
                        wire.send(PeerMessage::HashReject(req)).await.unwrap();
                    }
                    _ => {}
                }
            }
        });

        let (tx, rx) = mpsc::channel(4);
        tx.send(CandidatePeer {
            target: addr_a.into(),
            topic: v2_wire,
            origin: CandidateOrigin::Untrusted,
        })
        .await?;
        tx.send(CandidatePeer {
            target: addr_b.into(),
            topic: v2_wire,
            origin: CandidateOrigin::Untrusted,
        })
        .await?;
        drop(tx);

        let pool = MetadataPool::new(
            SwarmRoutes::default(),
            [0x01; 20],
            MetadataIdentity::V2(v2_full),
            None,
            Vec::new(),
        );
        let (progress_tx, _) = watch::channel(MetadataProgress::default());
        let cancel = CancellationToken::new();

        let resolved = timeout(
            Duration::from_secs(5),
            pool.run(rx, &progress_tx, cancel.child_token(), cancel),
        )
        .await??;
        let (meta, _) = resolved.into_parts();
        assert_eq!(meta.info_dict_bytes, info);
        assert_eq!(meta.v2().unwrap().identity_bytes(), &v2_full);

        peer_a.abort();
        peer_b.abort();
        Ok(())
    }
}
