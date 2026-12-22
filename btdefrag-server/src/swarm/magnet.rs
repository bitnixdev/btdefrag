//! Resolve a user-supplied magnet. Withhold PEX and PORT until the private
//! flag has been authenticated, then keep only eligible discovery routes.
use super::{inbound::SwarmRoutes, network::SwarmIdentity, outbound::OutboundHandshake};
use crate::bep::bep_0023::PeerTarget;
use crate::{
    bep::{
        bep_0003::messages::{PeerCodec, PeerMessage},
        bep_0009::{
            Magnet, MetadataAction, MetadataDecodeError, MetadataDownload, MetadataEvent,
            MetadataIdentity, PeerHints, UtMetadataMessage,
        },
        bep_0010::{ExtensionMessage, LocalExtensionMap, PeerExtensionMap},
        bep_0012::AnnounceList,
        bep_0027::Discovery,
        bep_0052::{
            hashes::HashResponse,
            metainfo::{LayerPlan, TorrentVersion},
        },
    },
    torrent::Metainfo,
    tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession},
};
use anyhow::{Context, Result, bail, ensure};
use futures::{SinkExt, StreamExt, stream};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::codec::Framed;

/// Keep authenticated bytes and the route which supplied them together.
pub(super) struct ResolvedMagnet {
    meta: Metainfo,
    hints: Arc<PeerHints>,
}

impl ResolvedMagnet {
    pub(super) fn new(meta: Metainfo, topic: [u8; 20], peers: Vec<SocketAddr>) -> Self {
        Self {
            meta,
            hints: Arc::new(PeerHints::from((topic, peers))),
        }
    }

    pub(super) fn into_parts(self) -> (Metainfo, Arc<PeerHints>) {
        (self.meta, self.hints)
    }

    #[cfg(test)]
    pub(super) fn carries(&self, hash: [u8; 20], info: &[u8]) -> bool {
        self.meta.info_hash == hash && self.meta.info_dict_bytes == info
    }

    #[cfg(test)]
    pub(super) fn reached(&self, address: SocketAddr) -> bool {
        self.hints.contacts().any(|(contact, _)| contact == address)
    }

    fn preferring_tracker(mut self, index: usize) -> Self {
        self.meta.tracker_url_tiers[..=index].rotate_right(1);
        self
    }
}

const INACTIVITY: Duration = Duration::from_secs(15);

/// Preserve a private dictionary's decision even if the connection that
/// authenticated it cannot be used to retrieve anything else.
enum Supply {
    Verified(Box<Metainfo>),
    TrackerRequired,
}

impl Supply {
    fn resolve(self, topic: [u8; 20], peers: Vec<SocketAddr>) -> Result<ResolvedMagnet> {
        match self {
            Self::Verified(meta) => Ok(ResolvedMagnet::new(*meta, topic, peers)),
            Self::TrackerRequired => bail!("private torrent requires its tracker"),
        }
    }
}

#[derive(Clone, Copy)]
enum Origin<'a> {
    Untrusted,
    Tracker(&'a TrackerSession),
}

struct MetadataPeer {
    routes: SwarmRoutes,
    local: [u8; 20],
    topic: [u8; 20],
    expected: MetadataIdentity,
    port: Option<std::num::NonZeroU16>,
}

impl MetadataPeer {
    async fn race(
        &self,
        endpoints: &[impl Clone + Into<PeerTarget>],
        tiers: &[Vec<String>],
        origin: Origin<'_>,
    ) -> Option<Supply> {
        let replies = stream::iter(endpoints.iter().take(32).cloned())
            .map(|addr| self.retrieve(addr.into(), tiers, origin))
            .buffer_unordered(4);
        futures::pin_mut!(replies);
        while let Some(reply) = replies.next().await {
            if let Ok(supply) = reply {
                return Some(supply);
            }
        }
        None
    }

    async fn connect(
        &self,
        endpoint: PeerTarget,
        proof_topic: Option<[u8; 20]>,
        origin: Origin<'_>,
    ) -> Result<MetadataChannel> {
        let v2 = proof_topic.is_some()
            || matches!(self.expected, MetadataIdentity::V2(_))
            || self.expected.alternate() == Some(self.topic);
        // An address authorized by the current discovery scope may be retried
        // on the authenticated v2 topic. Never enable discovery on these sockets.
        let swarm = if v2 {
            SwarmIdentity::from_info(
                proof_topic.unwrap_or(self.topic),
                TorrentVersion::V2Only,
                None,
            )?
        } else {
            SwarmIdentity::new(self.topic, Discovery::TrackerOnly)
        };
        // Both metadata and proof sockets use the configured transport. The
        // unauthenticated identity still withholds DHT and local discovery.
        let network = self.routes.network(swarm);
        let handshake = OutboundHandshake::new(self.local, network.clone());
        let handshake = match origin {
            Origin::Tracker(session) => handshake.for_tracker(session),
            Origin::Untrusted => handshake,
        };
        let incoming = handshake.dial(endpoint, Duration::from_secs(5)).await?;
        let (stream, addr, peer_id, capabilities) = incoming
            .admit::<()>(&HashMap::new())
            .context("duplicate metadata peer")?;
        // A valid bitfield can arrive before the dictionary establishes
        // the exact piece count. Other frames retain their usual size limit.
        let mut wire = Framed::new(
            stream,
            PeerCodec::for_pieces(crate::bep::bep_0052::metainfo::V2TorrentInfo::MAX_PIECES as u32),
        );
        if capabilities.fast() {
            wire.send(PeerMessage::HaveNone).await?;
        }
        let extensions = if capabilities.extensions() {
            let map = network.extensions(LocalExtensionMap::default().tracker_only());
            wire.send(map.offer(
                addr.ip(),
                self.port.map(std::num::NonZeroU16::get),
                None,
                false,
            ))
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

    async fn retrieve(
        &self,
        endpoint: PeerTarget,
        tiers: &[Vec<String>],
        origin: Origin<'_>,
    ) -> Result<Supply> {
        let mut channel = self.connect(endpoint.clone(), None, origin).await?;
        let info = channel.dictionary(self.expected).await?;
        let discovery = Discovery::try_from(info.as_slice());
        if matches!(origin, Origin::Untrusted) && !matches!(discovery, Ok(Discovery::Public)) {
            return Ok(Supply::TrackerRequired);
        }
        discovery?;
        let plans = LayerPlan::for_metadata(&info)?;
        if !plans.is_empty() && !channel.v2 {
            // The original magnet authenticated these exact bytes. A v1 hash
            // handshake does not authorize BEP 52 messages, even for hybrids.
            use sha2::{Digest, Sha256};
            let v2 = MetadataIdentity::V2(Sha256::digest(&info).into());
            drop(channel);
            channel = self.connect(endpoint, Some(v2.wire_hash()), origin).await?;
        }
        let mut layers = Vec::new();
        for plan in plans {
            let mut hashes = Vec::new();
            for block in plan.requests() {
                // Only a validated proof advances to a fresh inactivity window.
                let response = timeout(INACTIVITY, channel.proof(block.message())).await??;
                hashes.extend_from_slice(block.authenticated(&response)?);
            }
            layers.push(plan.finish(hashes)?);
        }
        let meta = Metainfo::restore(&info, layers, tiers.to_vec())?;
        Ok(Supply::Verified(Box::new(meta)))
    }
}

enum Reception {
    Metadata(MetadataEvent),
    Proof(HashResponse),
}

/// One connection and one extension namespace for both acquisition phases.
struct MetadataChannel {
    wire: Framed<super::transport::PeerStream, PeerCodec>,
    extensions: Option<PeerExtensionMap>,
    v2: bool,
    peer_id: [u8; 20],
}

impl MetadataChannel {
    async fn receive(&mut self) -> Result<Reception> {
        let peer_id = self.peer_id;
        loop {
            let message = self
                .wire
                .next()
                .await
                .context("metadata peer disconnected")??;
            let event = match message {
                PeerMessage::Extended { ext_id: 0, payload } => {
                    let Some(map) = &mut self.extensions else {
                        continue;
                    };
                    let active = map.supports::<UtMetadataMessage>();
                    *map = map.negotiated(&payload)?;
                    if active && !map.supports::<UtMetadataMessage>() {
                        return Ok(Reception::Metadata(MetadataEvent::PeerDisabled { peer_id }));
                    }
                    // BEP 10 permits additive offers. The mapping and size may
                    // arrive in either order, or be disabled and re-enabled.
                    let Some(metadata_size) = map.metadata_size() else {
                        continue;
                    };
                    MetadataEvent::PeerHasMetadata {
                        peer_id,
                        metadata_size,
                    }
                }
                PeerMessage::Extended { ext_id, payload }
                    if self.extensions.as_ref().is_some_and(|map| {
                        map.receiving(ext_id) == Some(UtMetadataMessage::NAME)
                            && map.supports::<UtMetadataMessage>()
                    }) =>
                {
                    match UtMetadataMessage::decode(&payload) {
                        Ok(UtMetadataMessage::Data {
                            piece,
                            total_size,
                            data,
                        }) => MetadataEvent::PieceReceived {
                            peer_id,
                            piece,
                            total_size,
                            data,
                        },
                        Ok(UtMetadataMessage::Reject { piece }) => {
                            MetadataEvent::PieceRejected { peer_id, piece }
                        }
                        Ok(UtMetadataMessage::Request { piece }) => {
                            // A resolver advertises support but offers no data
                            // until the torrent and required layers are usable.
                            if let Some(reject) = self
                                .extensions
                                .as_ref()
                                .and_then(|map| map.frame(&UtMetadataMessage::Reject { piece }))
                            {
                                self.wire.send(reject).await?;
                            }
                            continue;
                        }
                        Err(MetadataDecodeError::UnknownMsgType(_)) => continue,
                        Err(invalid) => return Err(invalid.into()),
                    }
                }
                PeerMessage::HashRequest(request) if self.v2 => {
                    self.wire.send(PeerMessage::HashReject(request)).await?;
                    continue;
                }
                PeerMessage::Hashes { request, hashes } if self.v2 => {
                    return Ok(Reception::Proof(HashResponse::Hashes { request, hashes }));
                }
                PeerMessage::HashReject(request) if self.v2 => {
                    return Ok(Reception::Proof(HashResponse::Reject(request)));
                }
                _ => continue,
            };
            return Ok(Reception::Metadata(event));
        }
    }

    async fn dictionary(&mut self, expected: MetadataIdentity) -> Result<Vec<u8>> {
        let mut transfer = MetadataDownload::new(expected);
        let mut deadline = Instant::now() + INACTIVITY;
        loop {
            let Reception::Metadata(event) = timeout_at(deadline, self.receive()).await?? else {
                continue;
            };
            match &event {
                MetadataEvent::PieceRejected { piece, .. }
                    if transfer.awaiting(self.peer_id, *piece) =>
                {
                    bail!("metadata request rejected")
                }
                MetadataEvent::PieceReceived {
                    piece, total_size, ..
                } if transfer.awaiting(self.peer_id, *piece) => {
                    ensure!(
                        self.extensions
                            .as_ref()
                            .and_then(PeerExtensionMap::metadata_size)
                            == Some(*total_size),
                        "metadata size changed"
                    );
                    // Only a solicited block of the advertised size is progress.
                    // Repeated offers and unrelated wire traffic cannot renew it.
                    deadline = Instant::now() + INACTIVITY;
                }
                _ => {}
            }
            let (next, actions) = transfer.transition(event);
            transfer = next;
            for action in actions {
                match action {
                    MetadataAction::SendRequest { piece, .. } => {
                        let request = self
                            .extensions
                            .as_ref()
                            .and_then(|map| map.frame(&UtMetadataMessage::Request { piece }))
                            .context("metadata extension disabled")?;
                        timeout_at(deadline, self.wire.send(request)).await??;
                    }
                    MetadataAction::MetadataComplete { metadata } => return Ok(metadata),
                    MetadataAction::VerificationFailed => bail!("magnet identity mismatch"),
                }
            }
        }
    }

    async fn proof(&mut self, request: PeerMessage) -> Result<HashResponse> {
        ensure!(self.v2, "BEP 52 proof requires a v2 handshake");
        self.wire.send(request).await?;
        loop {
            if let Reception::Proof(reply) = self.receive().await? {
                return Ok(reply);
            }
        }
    }
}

#[derive(Clone)]
pub struct MagnetLookup {
    routes: SwarmRoutes,
    trackers: Arc<TrackerClient>,
    peer_id: [u8; 20],
    port: Option<std::num::NonZeroU16>,
}

impl MagnetLookup {
    pub fn new(
        routes: SwarmRoutes,
        trackers: Arc<TrackerClient>,
        peer_id: [u8; 20],
        port: Option<std::num::NonZeroU16>,
    ) -> Self {
        Self {
            routes,
            trackers,
            peer_id,
            port,
        }
    }

    pub(super) async fn routed(&self, magnet: &Magnet) -> Result<ResolvedMagnet> {
        let deadline = Instant::now() + Duration::from_secs(90);
        timeout_at(deadline, self.lookup(magnet, deadline))
            .await
            .context("magnet resolution timed out")?
    }

    pub(super) async fn direct(&self, magnet: &Magnet) -> Vec<SocketAddr> {
        let mut endpoints = Vec::new();
        if self.routes.anonymous_mode() {
            return endpoints;
        }
        for direct in magnet.peers().take(32) {
            if let Ok(Ok(resolved)) =
                timeout(Duration::from_secs(2), tokio::net::lookup_host(direct)).await
            {
                endpoints.extend(resolved.filter(|addr| addr.port() != 0).take(2));
            }
        }
        endpoints
    }

    fn peer(&self, expected: MetadataIdentity, hash: [u8; 20]) -> MetadataPeer {
        MetadataPeer {
            routes: self.routes.clone(),
            local: self.peer_id,
            topic: hash,
            expected,
            port: self.port,
        }
    }

    async fn lookup(&self, magnet: &Magnet, deadline: Instant) -> Result<ResolvedMagnet> {
        let identity = magnet.identity();
        let topics = std::iter::once(identity.wire_hash()).chain(identity.alternate());
        let mut seen = HashSet::new();
        let tiers: Vec<_> = magnet
            .trackers()
            .filter(|&url| seen.insert(url))
            .map(|uri| vec![uri.to_owned()])
            .collect();
        let endpoints = self.direct(magnet).await;
        if !endpoints.is_empty() {
            for hash in topics.clone() {
                match self
                    .peer(identity, hash)
                    .race(&endpoints, &tiers, Origin::Untrusted)
                    .await
                {
                    Some(Supply::TrackerRequired) if !tiers.is_empty() => break,
                    Some(supply) => return supply.resolve(hash, endpoints),
                    None => {}
                }
            }
        }
        if !tiers.is_empty() {
            // Exhaust each tracker and close all of its peer sessions before
            // contacting the next. Keep both topics in the same private scope.
            let mut turns = u32::try_from(tiers.len() * topics.clone().count())?;
            for index in 0..tiers.len() {
                for hash in topics.clone() {
                    // A silent UDP tracker can outlive the whole lookup. Share
                    // the remaining time between still untried announces. Once
                    // a tracker responds, peer progress has its own deadlines.
                    let now = Instant::now();
                    let until = now + deadline.saturating_duration_since(now) / turns;
                    turns -= 1;
                    if let Some(supply) =
                        self.via_tracker(identity, hash, &tiers, index, until).await
                    {
                        return Ok(supply.resolve(hash, Vec::new())?.preferring_tracker(index));
                    }
                }
            }
            bail!("no tracker peer supplied authenticated magnet metadata");
        }
        let topic_list: Vec<[u8; 20]> = topics.collect();
        for &hash in &topic_list {
            let public = self
                .routes
                .network(SwarmIdentity::new(hash, Discovery::Public));
            let Ok(found) = public.locate(hash).await else {
                continue;
            };
            if let Some(supply) = self
                .peer(identity, hash)
                .race(&found, &tiers, Origin::Untrusted)
                .await
            {
                return supply.resolve(hash, Vec::new());
            }
        }
        if magnet.is_trackerless()
            && let Some(extra) = self.trackers.extra_trackers()
        {
            let urls = extra.tracker_urls();
            if !urls.is_empty() {
                let mut turns = u32::try_from(topic_list.len())?;
                for &hash in &topic_list {
                    let now = Instant::now();
                    let topic_until = now + deadline.saturating_duration_since(now) / turns;
                    turns -= 1;
                    if let Some(supply) = self
                        .via_extra_trackers(identity, hash, &urls, topic_until)
                        .await
                    {
                        return supply.resolve(hash, Vec::new());
                    }
                }
            }
        }
        bail!("no peer supplied authenticated magnet metadata")
    }

    async fn via_extra_trackers(
        &self,
        identity: MetadataIdentity,
        hash: [u8; 20],
        extra_urls: &[String],
        until: Instant,
    ) -> Option<Supply> {
        const BATCH_SIZE: usize = 8;
        let public = self
            .routes
            .network(SwarmIdentity::new(hash, Discovery::Public));
        let mut tracker = TrackerSession::new(
            self.trackers.clone(),
            AnnounceList::from_tiers(vec![]),
            public.join_trackers(),
            hash,
            self.peer_id,
            self.port,
            1,
        );
        let peer = self.peer(identity, hash);
        let mut seen_sockets: HashSet<SocketAddr> = HashSet::new();
        let mut seen_named: Vec<crate::bep::bep_0023::NamedPeer> = Vec::new();
        let mut result = None;

        let batches: Vec<&[String]> = extra_urls.chunks(BATCH_SIZE).collect();
        let mut remaining_batches = u32::try_from(batches.len()).unwrap_or(1).max(1);
        'batches: for batch in batches {
            let now = Instant::now();
            if now >= until {
                break;
            }
            // Share remaining topic budget across batches for both tracker replies and peer
            // retrieval so silent UDP trackers or stalled peers cannot starve later batches.
            let share = until.saturating_duration_since(now) / remaining_batches;
            let batch_until = (now + share).min(until);
            let announce_cap = if remaining_batches > 1 {
                (share / 2).min(Duration::from_secs(5))
            } else {
                share
            };
            let announce_until = (now + announce_cap).min(batch_until);
            remaining_batches -= 1;

            let replies =
                tracker.announce_extra_batch(batch.to_vec(), AnnounceEvent::Started, 0, 0);
            futures::pin_mut!(replies);
            // Collect replies across all responsive trackers in this batch within the announce
            // window and round-robin interleave their candidates so stalled peers from one
            // tracker cannot starve working peers returned by a sibling tracker.
            let mut per_tracker: Vec<Vec<PeerTarget>> = Vec::new();
            while let Ok(Some(reply)) = timeout_at(announce_until, replies.next()).await {
                let Announcement::Response { response, .. } = reply else {
                    continue;
                };
                let candidates: Vec<_> = response
                    .identities
                    .targets(response.peers)
                    .filter(|target| match target {
                        PeerTarget::Socket(ep) => seen_sockets.insert(*ep.as_ref()),
                        PeerTarget::Named(named) => {
                            if seen_named.iter().any(|known| known.same_endpoint(named)) {
                                false
                            } else {
                                seen_named.push(named.clone());
                                true
                            }
                        }
                    })
                    .take(32)
                    .collect();
                if !candidates.is_empty() {
                    per_tracker.push(candidates);
                }
            }
            let mut interleaved = Vec::new();
            let mut round = 0usize;
            while interleaved.len() < 32 {
                let mut added = false;
                for list in &per_tracker {
                    if let Some(target) = list.get(round) {
                        interleaved.push(target.clone());
                        added = true;
                        if interleaved.len() == 32 {
                            break;
                        }
                    }
                }
                if !added {
                    break;
                }
                round += 1;
            }
            if !interleaved.is_empty()
                && let Ok(Some(supply)) =
                    timeout_at(batch_until, peer.race(&interleaved, &[], Origin::Untrusted)).await
            {
                result = Some(supply);
                break 'batches;
            }
        }
        tracker.stop(0, 0, Some(1)).await;
        result
    }

    async fn via_tracker(
        &self,
        identity: MetadataIdentity,
        hash: [u8; 20],
        tiers: &[Vec<String>],
        index: usize,
        until: Instant,
    ) -> Option<Supply> {
        let network = self.routes.network(SwarmIdentity::new(
            identity.wire_hash(),
            Discovery::TrackerOnly,
        ));
        let mut tracker = TrackerSession::new(
            self.trackers.clone(),
            AnnounceList::from_tiers(vec![tiers[index].clone()]),
            network.join_trackers(),
            hash,
            self.peer_id,
            self.port,
            1,
        );
        let mut candidates = Vec::new();
        {
            let replies = tracker.announce(AnnounceEvent::Started, 0, 0);
            futures::pin_mut!(replies);
            while let Some(reply) = timeout_at(until, replies.next()).await.ok()? {
                match reply {
                    Announcement::TrackerChanged => candidates.clear(),
                    Announcement::Response { response, .. } => {
                        candidates.extend(response.identities.targets(response.peers).take(32))
                    }
                }
            }
        }
        let peer = self.peer(identity, hash);
        let result = tracker
            .peer_task(peer.race(&candidates, tiers, Origin::Tracker(&tracker)))
            .await;
        let _ = timeout(
            Duration::from_secs(3),
            tracker
                .announce(AnnounceEvent::Stopped, 0, 0)
                .collect::<Vec<_>>(),
        )
        .await;
        result.flatten()
    }
}

#[cfg(test)]
mod discovery;
