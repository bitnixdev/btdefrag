//! Per-swarm scope for discovery and peer negotiation. Private swarms never
//! receive a DHT handle, even when another swarm in this process uses one.
use super::transport::{PeerStream, Transport};
use crate::bep::bep_0003::handshake::Handshake;
use crate::bep::bep_0003::messages::PeerMessage;
use crate::bep::bep_0004::{Capabilities, PeerProtocol};
use crate::bep::bep_0005::node::DhtHandle;
use crate::bep::bep_0009::PeerHints;
use crate::bep::bep_0014::LocalDiscovery;
use crate::bep::bep_0027::{Discovery, TrackerAccess, TrackerRegistry};
use crate::bep::bep_0052::metainfo::TorrentVersion;
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct SwarmIdentity {
    hash: [u8; 20],
    hybrid: Option<[u8; 20]>,
    direct_v2: bool,
    authenticated: bool,
    discovery: Discovery,
    direct: Option<Arc<PeerHints>>,
}

impl SwarmIdentity {
    pub fn new(hash: [u8; 20], discovery: Discovery) -> Self {
        Self {
            hash,
            discovery,
            hybrid: None,
            direct: None,
            direct_v2: false,
            authenticated: false,
        }
    }

    /// Only a verified BEP 52 hybrid may answer on both wire identities.
    pub fn from_info(hash: [u8; 20], version: TorrentVersion, info: Option<&[u8]>) -> Result<Self> {
        let discovery = info
            .map(Discovery::try_from)
            .transpose()?
            .unwrap_or(Discovery::TrackerOnly);
        let hybrid = info
            .filter(|_| version == TorrentVersion::Hybrid)
            .map(|info| {
                let digest: [u8; 32] = Sha256::digest(info).into();
                *digest.first_chunk::<20>().unwrap()
            });
        Ok(Self {
            hash,
            hybrid,
            direct_v2: version == TorrentVersion::V2Only,
            authenticated: info.is_some(),
            direct: None,
            discovery,
        })
    }

    pub(super) fn with_direct(self, direct: Option<Arc<PeerHints>>) -> Self {
        let direct = direct.and_then(|hints| {
            hints.for_swarm(self.hash, self.hybrid, self.discovery.allows_exchange())
        });
        Self { direct, ..self }
    }

    pub(super) fn initial_peers(&self) -> Option<Arc<PeerHints>> {
        self.direct.clone()
    }

    pub fn on(self, dht: Option<DhtHandle>) -> SwarmNetwork {
        SwarmNetwork {
            live: Default::default(),
            dht: dht.filter(|_| self.discovery.allows_exchange()),
            dht_source: None,
            identity: self,
            local_discovery: None,
            transport: Transport::default(),
            private_trackers: TrackerRegistry::default(),
            merkle: None,
            uploads: None,
        }
    }
}

#[derive(Clone)]
pub struct SwarmNetwork {
    pub(super) live: super::live::LivePeers,
    transport: Transport,
    local_discovery: Option<LocalDiscovery>,
    identity: SwarmIdentity,
    dht: Option<DhtHandle>,
    dht_source: Option<IpAddr>,
    private_trackers: TrackerRegistry,
    merkle: Option<crate::bep::bep_0030::MerkleTorrent>,
    uploads: Option<Arc<crate::storage::layout::upload::SeedPieces>>,
}

impl SwarmNetwork {
    /// A standalone v1 seed has the original BEP 3 piece table.
    pub fn for_v1_seed(self, hashes: Vec<[u8; 20]>) -> Result<Self> {
        anyhow::ensure!(
            !self.identity.direct_v2 && self.identity.hybrid.is_none(),
            "expected a v1 topic"
        );
        let checks = crate::storage::verification::PieceChecks::legacy(hashes, self.identity.hash);
        self.for_seed(Some(Arc::new(checks)))
    }

    pub(crate) fn for_seed(
        self,
        checks: Option<Arc<crate::storage::verification::PieceChecks>>,
    ) -> Result<Self> {
        let uploads = crate::storage::layout::upload::SeedPieces::authenticated(
            self.identity.hash,
            checks,
            self.piece_protocol(),
        )?;
        Ok(Self {
            uploads: Some(uploads),
            ..self
        })
    }

    pub(crate) fn upload_for(
        &self,
        protocol: PeerProtocol,
    ) -> Option<crate::storage::layout::upload::Upload> {
        let topic = self.referral_topic(protocol).unwrap_or(self.identity.hash);
        self.uploads.as_ref().map(|pieces| pieces.on(topic))
    }

    pub(crate) fn with_merkle(self, merkle: Option<crate::bep::bep_0030::MerkleTorrent>) -> Self {
        Self { merkle, ..self }
    }

    pub(crate) fn piece_protocol(&self) -> Option<crate::bep::bep_0030::MerkleTorrent> {
        self.merkle.clone()
    }

    /// Never issue an ordinary piece request to a Merkle peer until
    /// its own assignment has established bidirectional support.
    pub(super) fn request_window(
        &self,
        negotiated: Option<&crate::bep::bep_0010::PeerExtensionMap>,
        maximum: usize,
    ) -> usize {
        if self.merkle.is_some()
            && !negotiated.is_some_and(|m| m.supports::<crate::bep::bep_0030::HashPiece>())
        {
            return 0;
        }
        negotiated.map_or(maximum, |p| p.request_window(maximum))
    }

    pub(super) fn over(self, transport: Transport) -> Self {
        Self { transport, ..self }
    }

    pub(super) fn anonymous_mode(&self) -> bool {
        self.transport.anonymous_mode()
    }

    pub(super) async fn open(
        &self,
        target: crate::bep::bep_0023::PeerTarget,
    ) -> Result<(crate::bep::bep_0023::PeerEndpoint, PeerStream)> {
        self.transport.open(target).await
    }

    pub(super) async fn connect_utp(&self, addr: SocketAddr) -> std::io::Result<PeerStream> {
        self.transport.utp(addr).await
    }
    pub fn utp_addr(&self) -> Option<SocketAddr> {
        self.transport.utp_addr()
    }
    pub fn supports_utp(&self) -> bool {
        self.transport.supports_utp()
    }

    pub(super) fn with_local_discovery(self, local: Option<LocalDiscovery>) -> Self {
        // An unresolved trackerless magnet may query DHT but must never
        // announce itself on local networks before authenticating its flags.
        let local_discovery =
            local.filter(|_| self.identity.authenticated && self.allows_exchange());
        Self {
            local_discovery,
            ..self
        }
    }
    pub(super) fn sharing(self, trackers: &TrackerRegistry) -> Self {
        Self {
            private_trackers: trackers.clone(),
            ..self
        }
    }

    pub(super) fn join_trackers(&self) -> TrackerAccess {
        self.private_trackers
            .participate(self.identity.hash, self.identity.discovery)
    }

    /// Announce and dial under the successful metadata topic. Private tracker
    /// ownership stays on the common primary key for both hybrid identities.
    pub(super) fn tracker_topic(&self) -> [u8; 20] {
        self.secondary_tracker().unwrap_or(self.identity.hash)
    }
    pub(super) fn secondary_tracker(&self) -> Option<[u8; 20]> {
        self.identity.hybrid.filter(|secondary| {
            self.identity
                .direct
                .as_ref()
                .is_some_and(|route| route.on_secondary(*secondary))
        })
    }

    pub fn wire_hashes(&self) -> impl Iterator<Item = [u8; 20]> {
        std::iter::once(self.identity.hash).chain(self.identity.hybrid)
    }

    /// PEX carries addresses only. Match the referring connection's negotiated
    /// hash, including a v1 handshake that upgraded to v2.
    pub(super) fn referral_topic(&self, protocol: PeerProtocol) -> Option<[u8; 20]> {
        self.identity.hybrid.filter(|_| protocol.uses_v2())
    }

    pub(super) fn allows_additional_trackers(&self) -> bool {
        self.identity.discovery.allows_exchange()
    }

    pub fn allows_exchange(&self) -> bool {
        self.allows_additional_trackers() && !self.transport.anonymous_mode()
    }

    pub(crate) fn extensions(
        &self,
        local: crate::bep::bep_0010::LocalExtensionMap,
    ) -> crate::bep::bep_0010::PeerExtensionMap {
        use crate::bep::bep_0010::PeerExtensionMap;
        if self.transport.anonymous_mode() {
            PeerExtensionMap::anonymous(local)
        } else {
            PeerExtensionMap::new(local)
        }
    }

    /// BEP 32 limits PORT to the address actually used on this connection.
    /// A wildcard uTP socket does not establish a specific source interface.
    pub(super) fn negotiating(&self, stream: &PeerStream, remote: SocketAddr) -> Result<Self> {
        let via = remote.ip().to_canonical();
        let local = match stream {
            PeerStream::Left(tcp) => tcp.local_addr()?.ip().to_canonical(),
            PeerStream::Right(_) => match self.utp_addr().map(|addr| addr.ip().to_canonical()) {
                Some(ip) if ip.is_unspecified() && via.is_ipv4() => {
                    std::net::Ipv4Addr::UNSPECIFIED.into()
                }
                Some(ip) => ip,
                None => {
                    return Ok(Self {
                        dht: None,
                        ..self.clone()
                    });
                }
            },
        };
        Ok(self.on_interface(local))
    }

    pub(crate) fn on_interface(&self, local: IpAddr) -> Self {
        Self {
            dht: self
                .dht
                .clone()
                .filter(|node| node.participates(local.to_canonical())),
            dht_source: Some(local.to_canonical()),
            ..self.clone()
        }
    }

    fn capabilities(&self) -> Capabilities {
        if self.dht.as_ref().is_some_and(DhtHandle::serves_queries) {
            Capabilities::BASE.with_dht()
        } else {
            Capabilities::BASE
        }
    }

    pub fn offer(&self, peer_id: [u8; 20]) -> Handshake {
        let capabilities = self.capabilities();
        let advertised = if self.identity.hybrid.is_some() {
            capabilities.with_upgrade()
        } else {
            capabilities
        };
        let local = if self.transport.anonymous_mode() {
            rand::random()
        } else {
            peer_id
        };
        Handshake::new(self.identity.hash, local).advertising(advertised)
    }

    /// A peer discovered under the alternate v2 identity may not recognize
    /// the v1 swarm. A direct v2 handshake must not offer another upgrade.
    pub(super) fn via(self, hash: Option<[u8; 20]>) -> Self {
        if let Some(secondary) = self.identity.hybrid
            && hash == Some(secondary)
        {
            Self {
                identity: SwarmIdentity {
                    direct_v2: true,
                    ..SwarmIdentity::new(secondary, self.identity.discovery)
                },
                ..self
            }
        } else {
            self
        }
    }

    fn protocol(&self, reply: &Handshake, common: Capabilities) -> PeerProtocol {
        let v2 =
            self.identity.direct_v2 || self.identity.hybrid.is_some_and(|h| reply.identifies(&h));
        PeerProtocol::negotiated(common, v2).on_interface(self.dht_source)
    }

    pub fn accept(&self, sent: &Handshake, reply: &Handshake) -> Result<([u8; 20], PeerProtocol)> {
        let (id, common) = sent.accept(reply, self.identity.hybrid)?;
        Ok((id, self.protocol(reply, common)))
    }

    pub fn answer(
        &self,
        request: &Handshake,
        peer_id: [u8; 20],
    ) -> Result<(Handshake, [u8; 20], PeerProtocol)> {
        let (response, id, common) =
            request.response(peer_id, self.capabilities(), self.identity.hybrid)?;
        let protocol = self.protocol(&response, common);
        Ok((response, id, protocol))
    }

    pub fn port_message(
        &self,
        negotiated: PeerProtocol,
        remote: SocketAddr,
    ) -> Option<PeerMessage> {
        self.dht
            .as_ref()?
            .port_message(negotiated.dht_via(remote.ip())?)
    }

    pub async fn contact(&self, remote: SocketAddr, port: u16) {
        if let (Some(node), 1..) = (&self.dht, port) {
            let _ = node
                .ping(SocketAddr::new(remote.ip().to_canonical(), port))
                .await;
        }
    }

    /// A trackerless magnet only needs an initial lookup. Never announce a
    /// magnet until its metadata and private flag have been authenticated.
    pub async fn locate(&self, hash: [u8; 20]) -> Result<Vec<SocketAddr>> {
        let node = self
            .dht
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("magnet requires a tracker, x.pe or an enabled DHT"))?;
        node.get_peers(hash).await
    }

    /// Stream DHT peers incrementally on every KRPC reply without blocking on
    /// full Kademlia convergence. Never announces until metadata is authenticated.
    pub fn locate_stream(&self, hash: [u8; 20]) -> Option<mpsc::Receiver<SocketAddr>> {
        Some(self.dht.as_ref()?.stream_peers(hash))
    }

    pub fn has_dht(&self) -> bool {
        self.dht.is_some()
    }

    pub fn dht_bootstrapped(&self) -> bool {
        self.dht
            .as_ref()
            .is_some_and(DhtHandle::has_bootstrap_contacts)
    }

    pub async fn wait_for_dht_bootstrap(&self) -> bool {
        match &self.dht {
            Some(node) => node.wait_for_bootstrap().await,
            None => false,
        }
    }

    /// Keep discovery off the peer event loop. A lookup can span several RPC
    /// timeouts. Cancellation drops both the pending lookup and its receiver.
    pub fn discover(
        &self,
        port: Option<std::num::NonZeroU16>,
        cancel: CancellationToken,
    ) -> mpsc::Receiver<(SocketAddr, [u8; 20])> {
        self.discover_as(port, cancel, || false)
    }
    pub(super) fn discover_as(
        &self,
        port: Option<std::num::NonZeroU16>,
        cancel: CancellationToken,
        complete: impl Fn() -> bool + Send + Sync + 'static,
    ) -> mpsc::Receiver<(SocketAddr, [u8; 20])> {
        let (tx, rx) = mpsc::channel(128);
        // Persisted direct hints from an earlier session cannot authorize a dial.
        if self.transport.anonymous_mode() {
            return rx;
        }
        if let (Some(local), Some(_)) = (&self.local_discovery, port) {
            local.participate(self.wire_hashes(), &tx, &cancel);
        }
        for contact in self
            .identity
            .direct
            .iter()
            .flat_map(|peers| peers.contacts())
        {
            let _ = tx.try_send(contact);
        }
        let Some(node) = self.dht.clone() else {
            return rx;
        };
        let network = self.clone();
        tokio::spawn(async move {
            let discovery = async {
                loop {
                    // Bootstrap probes are asynchronous. Don't miss the first
                    // announce by a full refresh interval on a cold start.
                    let Ok(contacts) = node.bootstrap_contacts().await else {
                        return;
                    };
                    if contacts.into_iter().next().is_none() {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                    for hash in network.wire_hashes() {
                        if let Ok(peers) = node.get_peers_as(hash, complete()).await {
                            for peer in peers {
                                if tx.send((peer, hash)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        if let Some(port) = port {
                            let _ = node.announce_as(hash, port.get(), complete()).await;
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(15 * 60)).await;
                }
            };
            tokio::select! {
                _ = cancel.cancelled() => {},
                _ = tx.closed() => {},
                _ = discovery => {},
            }
        });
        rx
    }
}
