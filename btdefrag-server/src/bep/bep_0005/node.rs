// BEP 5 DHT node — async task coordinating KRPC over UDP.
//
// Manages routing table, token generation, peer store, transaction tracking,
// and iterative lookups. Runs as a tokio task with a command channel.

mod items;
use crate::bep::bep_0003::messages::PeerMessage;
use crate::bep::bep_0005::BootstrapNodes;
use crate::bep::bep_0005::lookup::{IterativeLookup, LookupAction, LookupEvent};
use crate::bep::bep_0005::node_id::NodeId;
use crate::bep::bep_0005::routing::{K, RoutingAction, RoutingEvent, SharedTable};
#[cfg(test)]
use crate::bep::bep_0005::rpc::CompactPeerInfo;
use crate::bep::bep_0005::rpc::{
    ERR_METHOD_UNKNOWN, ERR_PROTOCOL, KrpcMessage, QueryKind, ResponseKind, TransactionId,
};
use crate::bep::bep_0007::AnnounceSources;
use crate::bep::bep_0024::{ExternalIpConsensus, PublicAddress};
use crate::bep::bep_0032::{MAX_PAYLOAD, Referrals, Want};
use crate::bep::bep_0033::{Census, Estimate, PeerQuery, RecentScrapes};
use crate::bep::bep_0043::DhtMode;
use crate::bep::bep_0044::ItemStore;
use crate::bep::bep_0045::StartDelay;
use crate::bep::bep_0051::{NodeSample, Reply as SampleReply, Sampling};
use crate::protocol::datagram::Datagrams;
use anyhow::Result;
use log::{debug, info, warn};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
#[cfg(test)]
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// Maximum UDP datagram size for KRPC.
const MAX_PACKET_SIZE: usize = 1500;

/// Keep replies small enough to fit one datagram.
const MAX_RETURNED_PEERS: usize = 50;

/// Transaction timeout.
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(5);

/// Token secret rotation interval.
const TOKEN_ROTATE_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Peer store entry TTL.
const PEER_TTL: Duration = Duration::from_secs(30 * 60);

/// Bucket refresh interval.
const REFRESH_INTERVAL: Duration = Duration::from_secs(15 * 60);

/// Commands sent to the DHT node task.
enum DhtCommand {
    Topic {
        request: crate::bep::bep_0050::Subscription,
        reply: oneshot::Sender<Result<()>>,
    },
    ReadItem(Box<items::Read>),
    LocalItem(Box<items::Read>),
    WriteItem(items::Write),
    SampleInfoHashes {
        addr: SocketAddr,
        target: NodeId,
        reply: SampleReply,
    },
    Scrape {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Census>,
    },
    LocalScrape {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Census>,
    },
    BootstrapContacts {
        reply: oneshot::Sender<BootstrapNodes>,
    },
    GetPeers {
        options: PeerQuery,
        info_hash: [u8; 20],
        reply: oneshot::Sender<Vec<SocketAddr>>,
    },
    StreamPeers {
        options: PeerQuery,
        info_hash: [u8; 20],
        peers_tx: mpsc::Sender<SocketAddr>,
    },
    Announce {
        seed: bool,
        info_hash: [u8; 20],
        port: u16,
    },
    Ping {
        addr: SocketAddr,
    },
    BootstrapFamily(Vec<(NodeId, SocketAddr)>),
    AddBootstrapNode {
        addr: SocketAddr,
    },
}

/// One binding owns one routing table, token issuer and swarm store.
struct NodeRoute {
    tx: mpsc::Sender<DhtCommand>,
    local: SocketAddr,
    bootstrapped: tokio::sync::watch::Receiver<bool>,
}

impl NodeRoute {
    async fn dispatch(&self, command: DhtCommand) -> Result<()> {
        self.tx
            .send(command)
            .await
            .map_err(|_| anyhow::anyhow!("DHT node shut down"))
    }

    async fn lookup(&self, info_hash: [u8; 20], options: PeerQuery) -> Result<Vec<SocketAddr>> {
        let (reply, peers) = oneshot::channel();
        self.dispatch(DhtCommand::GetPeers {
            info_hash,
            options,
            reply,
        })
        .await?;
        Ok(peers.await?)
    }

    fn serves(&self, ip: IpAddr) -> bool {
        !self.tx.is_closed() && self.local.is_ipv6() == ip.is_ipv6()
    }
}

/// Bootstrap candidates never become verified just because another family
/// supplied them. Each opposite-family actor probes for its own ID.
#[derive(Clone)]
struct Partner(Arc<[(SharedTable, mpsc::WeakSender<DhtCommand>)]>);

impl Partner {
    fn family(nodes: &[DhtNode], routes: &[NodeRoute], ipv6: bool) -> Option<Self> {
        let contacts: Vec<_> = nodes
            .iter()
            .zip(routes)
            .filter(|(_, route)| route.local.is_ipv6() == ipv6)
            .map(|(node, route)| (node.routing_table.clone(), route.tx.downgrade()))
            .collect();
        (!contacts.is_empty()).then(|| Self(contacts.into()))
    }

    fn referrals(&self, target: &NodeId) -> Vec<super::rpc::CompactNodeInfo> {
        self.0
            .iter()
            .filter_map(|(table, tx)| {
                tx.upgrade()
                    .filter(|tx| !tx.is_closed())
                    .map(|_| table.referrals(target))
            })
            .find(|contacts| !contacts.is_empty())
            .unwrap_or_default()
    }

    fn bootstrap(&self, candidates: Vec<(NodeId, SocketAddr)>) {
        if candidates.is_empty() {
            return;
        }
        for (_, tx) in self.0.iter() {
            if let Some(tx) = tx.upgrade() {
                let _ = tx.try_send(DhtCommand::BootstrapFamily(candidates.clone()));
            }
        }
    }
}

/// Public swarms can look up both address families concurrently. A peer
/// listener can cover fewer addresses than the DHT, limiting announcements.
#[derive(Clone)]
pub struct DhtHandle {
    mode: DhtMode,
    nodes: Arc<[NodeRoute]>,
    peer_sources: Option<AnnounceSources>,
    scrapes: Arc<tokio::sync::Mutex<RecentScrapes>>,
}

impl DhtHandle {
    pub(crate) fn for_listener(self, peer_sources: AnnounceSources) -> Self {
        Self {
            peer_sources: Some(peer_sources),
            ..self
        }
    }

    pub(crate) fn serves_queries(&self) -> bool {
        self.mode.serves_queries()
    }

    pub(crate) fn participates(&self, local: IpAddr) -> bool {
        self.port_message(local).is_some()
    }

    /// Called only after negotiating DHT on a matching local interface.
    pub(crate) fn port_message(&self, via: IpAddr) -> Option<PeerMessage> {
        if !self.serves_queries() {
            return None;
        }
        let local = via.to_canonical();
        self.nodes
            .iter()
            .find(|route| {
                route.serves(local)
                    && (route.local.ip() == local || route.local.ip().is_unspecified())
            })
            .map(|route| PeerMessage::Port {
                port: route.local.port(),
            })
    }

    pub async fn bootstrap_contacts(&self) -> Result<BootstrapNodes> {
        let mut known = Vec::new();
        let mut seen = HashSet::new();
        for route in self.nodes.iter().filter(|n| !n.tx.is_closed()) {
            let (reply, contacts) = oneshot::channel();
            route
                .dispatch(DhtCommand::BootstrapContacts { reply })
                .await?;
            known.extend(
                contacts
                    .await?
                    .into_iter()
                    .filter(|contact| seen.insert(contact.clone())),
            );
        }
        Ok(BootstrapNodes(known))
    }

    fn routes(&self) -> impl Iterator<Item = (&NodeRoute, StartDelay)> {
        self.nodes
            .iter()
            .filter(|node| !node.tx.is_closed())
            .enumerate()
            .map(|(position, node)| (node, StartDelay::from(position)))
    }

    /// One low-priority scrape at a time, including when an RPC client
    /// disconnects while the actors are still completing their lookups.
    pub(crate) async fn scrape(&self, info_hash: [u8; 20]) -> Result<Estimate> {
        let mut cache = self
            .scrapes
            .clone()
            .try_lock_owned()
            .map_err(|_| anyhow::anyhow!("another DHT scrape is in progress"))?;
        if let Some(value) = cache.recent(&info_hash) {
            return Ok(value);
        }
        let nodes = self.nodes.clone();
        tokio::spawn(async move {
            let mut total = Census::default();
            // Each binding owns an independent peer store. Read all of them,
            // but stop querying the network after a response in that family.
            for v6 in [false, true] {
                let mut family = Census::default();
                for route in nodes
                    .iter()
                    .filter(|n| n.local.is_ipv6() == v6 && !n.tx.is_closed())
                {
                    let (reply, answer) = oneshot::channel();
                    let command = if family.needs_network() {
                        DhtCommand::Scrape { info_hash, reply }
                    } else {
                        DhtCommand::LocalScrape { info_hash, reply }
                    };
                    if route.dispatch(command).await.is_ok()
                        && let Ok(census) = answer.await
                    {
                        family.combine(census);
                    }
                }
                total.combine(family);
            }
            let estimate = total.estimate()?;
            cache.remember(info_hash, estimate);
            Ok(estimate)
        })
        .await?
    }

    pub async fn get_peers(&self, info_hash: [u8; 20]) -> Result<Vec<SocketAddr>> {
        self.get_peers_as(info_hash, false).await
    }

    /// Stream discovered peers immediately on every KRPC reply without waiting
    /// for full Kademlia convergence or blocking across IPv4/IPv6 families.
    /// Dropping the returned receiver aborts any in-flight lookups.
    pub fn stream_peers(&self, info_hash: [u8; 20]) -> mpsc::Receiver<SocketAddr> {
        let (tx, rx) = mpsc::channel(256);
        for (position, route) in self
            .nodes
            .iter()
            .filter(|node| !node.tx.is_closed())
            .enumerate()
        {
            let route_tx = route.tx.clone();
            let peers_tx = tx.clone();
            let delay = StartDelay::from(position);
            tokio::spawn(async move {
                delay.wait().await;
                if peers_tx.is_closed() {
                    return;
                }
                let _ = route_tx
                    .send(DhtCommand::StreamPeers {
                        info_hash,
                        options: PeerQuery::discovery(false),
                        peers_tx,
                    })
                    .await;
            });
        }
        rx
    }

    /// Returns true once at least one DHT route has verified a routing contact.
    pub fn has_bootstrap_contacts(&self) -> bool {
        self.nodes
            .iter()
            .any(|route| !route.tx.is_closed() && *route.bootstrapped.borrow())
    }

    /// Resolves as soon as any DHT route has at least one verified contact,
    /// returning `false` if all DHT routes shut down before bootstrapping.
    pub async fn wait_for_bootstrap(&self) -> bool {
        if self.has_bootstrap_contacts() {
            return true;
        }
        let mut waiters: Vec<_> = self
            .nodes
            .iter()
            .filter(|route| !route.tx.is_closed())
            .map(|route| {
                let mut rx = route.bootstrapped.clone();
                Box::pin(async move {
                    if *rx.borrow() {
                        return true;
                    }
                    loop {
                        if rx.changed().await.is_err() {
                            return false;
                        }
                        if *rx.borrow() {
                            return true;
                        }
                    }
                })
            })
            .collect();
        while !waiters.is_empty() {
            let (ready, _idx, remaining) = futures::future::select_all(waiters).await;
            if ready {
                return true;
            }
            waiters = remaining;
        }
        false
    }

    pub(crate) async fn get_peers_as(
        &self,
        info_hash: [u8; 20],
        seed: bool,
    ) -> Result<Vec<SocketAddr>> {
        let results = futures::future::join_all(self.routes().map(|(node, delay)| async move {
            delay.wait().await;
            node.lookup(info_hash, PeerQuery::discovery(seed)).await
        }))
        .await;
        let mut found = Vec::new();
        let mut success = false;
        for peers in results.into_iter().flatten() {
            success = true;
            for peer in peers {
                if !found.contains(&peer) {
                    found.push(peer)
                }
            }
        }
        anyhow::ensure!(success, "all DHT nodes shut down");
        Ok(found)
    }

    pub async fn announce(&self, info_hash: [u8; 20], port: u16) -> Result<()> {
        self.announce_as(info_hash, port, false).await
    }

    pub(crate) async fn announce_as(
        &self,
        info_hash: [u8; 20],
        port: u16,
        seed: bool,
    ) -> Result<()> {
        anyhow::ensure!(port != 0, "invalid peer listen port");
        let routes = self.routes().filter(|(route, _)| {
            self.peer_sources.as_ref().is_none_or(|sources| {
                sources.into_iter().any(|source| {
                    route.serves(source) && (source.is_unspecified() || route.local.ip() == source)
                })
            })
        });
        futures::future::try_join_all(routes.map(|(route, delay)| async move {
            delay.wait().await;
            route
                .dispatch(DhtCommand::Announce {
                    info_hash,
                    port,
                    seed,
                })
                .await
        }))
        .await?;
        Ok(())
    }

    /// Query exactly one endpoint. A referral is returned to the caller, never followed.
    pub async fn sample_infohashes(&self, addr: SocketAddr, target: NodeId) -> Result<NodeSample> {
        let addr = SocketAddr::new(addr.ip().to_canonical(), addr.port());
        anyhow::ensure!(
            addr.port() != 0
                && !addr.ip().is_multicast()
                && !addr.ip().is_unspecified()
                && !matches!(addr.ip(),IpAddr::V4(ip) if ip.is_broadcast()),
            "invalid sampling endpoint"
        );
        let route = self
            .nodes
            .iter()
            .find(|route| route.serves(addr.ip()))
            .ok_or_else(|| anyhow::anyhow!("no DHT socket for sampling endpoint"))?;
        let (reply, received) = oneshot::channel();
        route
            .dispatch(DhtCommand::SampleInfoHashes {
                addr,
                target,
                reply,
            })
            .await?;
        received.await?
    }
    pub async fn ping(&self, addr: SocketAddr) -> Result<()> {
        if let Some(route) = self.nodes.iter().find(|route| route.serves(addr.ip())) {
            route.dispatch(DhtCommand::Ping { addr }).await?;
        }
        Ok(())
    }

    pub async fn add_bootstrap_node(&self, addr: SocketAddr) -> Result<()> {
        // Different targets: each address bootstraps its own home bucket.
        for route in self.nodes.iter().filter(|route| route.serves(addr.ip())) {
            route
                .dispatch(DhtCommand::AddBootstrapNode { addr })
                .await?;
        }
        Ok(())
    }
}

/// Stored peer entry with timestamp.
struct StoredPeer {
    seed: bool,
    addr: SocketAddr,
    added: Instant,
}

/// Each IP owns one current endpoint and role per swarm (BEP 33).
/// Bound both per-swarm storage and the actor as a whole.
#[derive(Default)]
struct PeerStore {
    swarms: HashMap<[u8; 20], Vec<StoredPeer>>,
    oldest: std::collections::VecDeque<[u8; 20]>,
}

impl PeerStore {
    // Each announcement is appended, including an endpoint refresh.
    // A swarm has live values iff its newest entry is still usable.
    fn live_keys(&self) -> impl Iterator<Item = [u8; 20]> + '_ {
        let now = Instant::now();
        self.swarms.iter().filter_map(move |(key, peers)| {
            peers
                .last()
                .filter(|p| now.duration_since(p.added) < PEER_TTL)
                .map(|_| *key)
        })
    }
    const MAX_SWARMS: usize = 2048;
    const PER_SWARM: usize = 128;

    #[cfg(test)]
    fn announce(&mut self, hash: [u8; 20], addr: SocketAddr) {
        self.record(hash, addr, false);
    }
    fn record(&mut self, hash: [u8; 20], addr: SocketAddr, seed: bool) {
        if !self.swarms.contains_key(&hash) {
            if self.oldest.len() >= Self::MAX_SWARMS
                && let Some(first) = self.oldest.pop_front()
            {
                self.swarms.remove(&first);
            }
            self.oldest.push_back(hash);
        }
        let peers = self.swarms.entry(hash).or_default();
        peers.retain(|peer| peer.addr.ip() != addr.ip());
        if peers.len() >= Self::PER_SWARM {
            peers.remove(0);
        }
        peers.push(StoredPeer {
            seed,
            addr,
            added: Instant::now(),
        });
    }

    #[cfg(test)]
    fn recent(&self, hash: &[u8; 20]) -> impl Iterator<Item = SocketAddr> + '_ {
        self.live(hash).map(|(addr, _)| addr)
    }

    fn live(&self, hash: &[u8; 20]) -> impl Iterator<Item = (SocketAddr, bool)> + '_ {
        let now = Instant::now();
        self.swarms
            .get(hash)
            .into_iter()
            .flatten()
            .rev()
            .filter(move |p| now.duration_since(p.added) < PEER_TTL)
            .map(|p| (p.addr, p.seed))
    }

    fn expire(&mut self) {
        let now = Instant::now();
        self.swarms.retain(|_, peers| {
            peers.retain(|peer| now.duration_since(peer.added) < PEER_TTL);
            !peers.is_empty()
        });
        self.oldest.retain(|hash| self.swarms.contains_key(hash));
    }
}

/// Announce token for announce_peer validation.
pub(crate) struct AnnounceTokens {
    current_secret: [u8; 16],
    previous_secret: [u8; 16],
    last_rotation: Instant,
}

impl AnnounceTokens {
    pub(crate) fn new() -> Self {
        let mut current = [0u8; 16];
        let mut previous = [0u8; 16];
        rand::Rng::fill(&mut rand::rng(), &mut current);
        rand::Rng::fill(&mut rand::rng(), &mut previous);
        Self {
            current_secret: current,
            previous_secret: previous,
            last_rotation: Instant::now(),
        }
    }

    #[cfg(test)]
    fn new_with_secrets(current: [u8; 16], previous: [u8; 16]) -> Self {
        Self {
            current_secret: current,
            previous_secret: previous,
            last_rotation: Instant::now(),
        }
    }

    pub(crate) fn generate_token(&self, addr: &SocketAddr) -> Vec<u8> {
        self.make_token(&self.current_secret, addr)
    }

    pub(crate) fn validate_token(&self, token: &[u8], addr: &SocketAddr) -> bool {
        let current_token = self.make_token(&self.current_secret, addr);
        let previous_token = self.make_token(&self.previous_secret, addr);
        token == current_token.as_slice() || token == previous_token.as_slice()
    }

    fn make_token(&self, secret: &[u8; 16], addr: &SocketAddr) -> Vec<u8> {
        let mut hasher = Sha1::new();
        hasher.update(secret);
        match addr.ip() {
            IpAddr::V4(ip) => hasher.update(ip.octets()),
            IpAddr::V6(ip) => hasher.update(ip.octets()),
        }
        hasher.finalize().to_vec()
    }

    pub(crate) fn maybe_rotate(&mut self) {
        // A suspended actor can miss both epochs. In that case neither key survives.
        if self.last_rotation.elapsed() >= 2 * TOKEN_ROTATE_INTERVAL {
            *self = Self::new();
        } else if self.last_rotation.elapsed() >= TOKEN_ROTATE_INTERVAL {
            self.previous_secret = self.current_secret;
            rand::Rng::fill(&mut rand::rng(), &mut self.current_secret);
            self.last_rotation += TOKEN_ROTATE_INTERVAL;
        }
    }
}

/// A response must match the queried endpoint, expected node (if known) and method.
/// BEP 5 encodes ping and announce_peer acknowledgements identically.
struct PendingQuery {
    node_id: Option<NodeId>,
    addr: SocketAddr,
    sent_at: Instant,
    query: QueryKind,
    lookup: Option<LookupId>,
}

impl PendingQuery {
    fn timeout(&self) -> Duration {
        match self.query {
            QueryKind::GetPeers { options, .. } => options.timeout(TRANSACTION_TIMEOUT),
            _ => TRANSACTION_TIMEOUT,
        }
    }

    fn expired(&self) -> bool {
        self.sent_at.elapsed() >= self.timeout()
    }

    fn accepts_from(&self, addr: SocketAddr) -> bool {
        self.addr == addr && !self.expired()
    }

    fn accepts(&self, addr: SocketAddr, response: &ResponseKind) -> bool {
        self.accepts_from(addr)
            && self.node_id.is_none_or(|id| id == *response.sender_id())
            && match (&self.query, response) {
                // An empty get reply looks like get_peers with no values.
                (
                    QueryKind::ItemGet { .. },
                    ResponseKind::GetPeers {
                        values,
                        token,
                        filters: None,
                        ..
                    },
                ) => values.is_empty() && !token.is_empty(),
                (
                    QueryKind::ItemGet { .. },
                    ResponseKind::Item { .. } | ResponseKind::FindNode { .. },
                ) => true,
                (QueryKind::ItemPut { .. }, ResponseKind::Ping { .. }) => true,
                _ => matches!(
                    (&self.query, response),
                    (
                        QueryKind::SampleInfoHashes { .. },
                        ResponseKind::SampleInfoHashes(_) | ResponseKind::FindNode { .. }
                    ) | (
                        QueryKind::Ping { .. } | QueryKind::AnnouncePeer { .. },
                        ResponseKind::Ping { .. } | ResponseKind::AnnouncePeer { .. }
                    ) | (QueryKind::FindNode { .. }, ResponseKind::FindNode { .. })
                        | (
                            QueryKind::GetPeers { .. },
                            ResponseKind::GetPeers { .. } | ResponseKind::FindNode { .. }
                        )
                ),
            }
    }
}

/// Unique identifier for an active lookup.
type LookupId = u64;

/// An active iterative lookup.
struct ActiveLookup {
    lookup: IterativeLookup,
    kind: ActiveLookupKind,
}

/// Only the DHT listener is reachable via the UDP source port. A
/// torrent may use a different TCP mapping even on the same local port.
enum AnnouncedListener {
    Peer { port: u16, seed: bool },
    Topic,
}

enum ActiveLookupKind {
    Topic {
        info_hash: [u8; 20],
    },
    Item(Box<items::Read>),
    Scrape {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Census>,
        census: Box<Census>,
    },
    GetPeers {
        options: PeerQuery,
        info_hash: [u8; 20],
        reply: oneshot::Sender<Vec<SocketAddr>>,
    },
    StreamPeers {
        options: PeerQuery,
        info_hash: [u8; 20],
        peers_tx: mpsc::Sender<SocketAddr>,
        emitted: HashSet<SocketAddr>,
    },
    FindNode {
        target: NodeId,
    },
    Announce {
        seed: bool,
        info_hash: [u8; 20],
        port: u16,
    },
}

impl ActiveLookupKind {
    fn target(&self) -> NodeId {
        match self {
            Self::Topic { info_hash }
            | Self::GetPeers { info_hash, .. }
            | Self::StreamPeers { info_hash, .. }
            | Self::Announce { info_hash, .. }
            | Self::Scrape { info_hash, .. } => NodeId::from(*info_hash),
            Self::Item(read) => read.target(),
            Self::FindNode { target } => *target,
        }
    }

    fn query(&self, id: NodeId, dual: bool) -> QueryKind {
        match self {
            Self::GetPeers {
                info_hash, options, ..
            }
            | Self::StreamPeers {
                info_hash, options, ..
            } => QueryKind::GetPeers {
                want: Want::default(),
                id,
                info_hash: *info_hash,
                options: *options,
            },
            Self::Announce {
                info_hash, seed, ..
            } => QueryKind::GetPeers {
                want: Want::default(),
                id,
                info_hash: *info_hash,
                options: PeerQuery::discovery(*seed),
            },
            Self::Topic { info_hash } => QueryKind::GetPeers {
                want: Want::default(),
                id,
                info_hash: *info_hash,
                options: Default::default(),
            },
            Self::Scrape { info_hash, .. } => QueryKind::GetPeers {
                want: Want::default(),
                id,
                info_hash: *info_hash,
                options: PeerQuery::SCRAPE,
            },
            Self::Item(read) => read.query(id),
            Self::FindNode { target } => QueryKind::FindNode {
                want: if dual && *target == id {
                    Want::both()
                } else {
                    Want::default()
                },
                id,
                target: *target,
            },
        }
    }
}

/// The DHT node task.
pub struct DhtNode {
    topics: crate::bep::bep_0050::Overlays,
    mode: DhtMode,
    own_id: NodeId,
    address_reports: ExternalIpConsensus,
    routing_table: SharedTable,
    bootstrapped: tokio::sync::watch::Sender<bool>,
    partner: Option<Partner>,
    announce_tokens: AnnounceTokens,
    sampling: Sampling,
    peer_store: PeerStore,
    items: ItemStore,
    item_writes: HashMap<LookupId, oneshot::Sender<Result<()>>>,
    pending_queries: HashMap<TransactionId, PendingQuery>,
    next_lookup_id: u64,
    active_lookups: HashMap<LookupId, ActiveLookup>,
    socket: Datagrams,
    command_rx: mpsc::Receiver<DhtCommand>,
    cancel: CancellationToken,
}

impl DhtNode {
    pub async fn start(bind_addr: SocketAddr, cancel: CancellationToken) -> Result<DhtHandle> {
        let socket = Datagrams::bind(bind_addr)?;
        Ok(Self::start_with_socket(socket, cancel).await?.0)
    }

    pub async fn start_with_socket(
        socket: impl TryInto<Datagrams, Error: Into<anyhow::Error>>,
        cancel: CancellationToken,
    ) -> Result<(DhtHandle, NodeId)> {
        let (node, handle) = Self::with_socket(socket, cancel)?;
        let own_id = node.own_id;
        tokio::spawn(node.run());
        Ok((handle, own_id))
    }

    fn with_socket(
        socket: impl TryInto<Datagrams, Error: Into<anyhow::Error>>,
        cancel: CancellationToken,
    ) -> Result<(Self, DhtHandle)> {
        let (node, route) = Self::bound(
            socket.try_into().map_err(Into::into)?,
            NodeId::generate(),
            cancel,
        );
        Ok((
            node,
            DhtHandle {
                mode: DhtMode::default(),
                nodes: Arc::new([route]),
                peer_sources: None,
                scrapes: Default::default(),
            },
        ))
    }

    #[cfg(test)]
    pub(crate) fn start_all(
        sockets: Vec<Datagrams>,
        cancel: CancellationToken,
    ) -> Result<Option<DhtHandle>> {
        Self::start_all_with_mode(sockets, DhtMode::default(), cancel)
    }

    pub(crate) fn start_all_with_mode(
        sockets: Vec<Datagrams>,
        mode: DhtMode,
        cancel: CancellationToken,
    ) -> Result<Option<DhtHandle>> {
        if sockets.is_empty() {
            return Ok(None);
        }
        // BEP 45 requires distinct socket IDs even when a peer uses the same
        // identity in both DHTs as recommended by BEP 32.
        let (mut nodes, routes): (Vec<_>, Vec<_>) = sockets
            .into_iter()
            .map(|socket| Self::bound(socket, NodeId::generate(), cancel.clone()))
            .unzip();
        let mut ids = HashSet::new();
        anyhow::ensure!(
            nodes.iter().all(|node| ids.insert(node.own_id)),
            "duplicate DHT node ID"
        );
        let families = [false, true].map(|v6| Partner::family(&nodes, &routes, v6));
        for (node, route) in nodes.iter_mut().zip(&routes) {
            node.partner = families[usize::from(route.local.is_ipv4())].clone();
        }
        for node in nodes {
            tokio::spawn(Self { mode, ..node }.run());
        }
        Ok(Some(DhtHandle {
            mode,
            nodes: routes.into(),
            peer_sources: None,
            scrapes: Default::default(),
        }))
    }

    fn bound(socket: Datagrams, own_id: NodeId, cancel: CancellationToken) -> (Self, NodeRoute) {
        let (tx, rx) = mpsc::channel(256);
        let (bootstrapped_tx, bootstrapped_rx) = tokio::sync::watch::channel(false);
        let local = socket.local_addr();
        let own_id = if PublicAddress::try_from(local.ip()).is_ok() {
            own_id.bound_to(local.ip())
        } else {
            own_id
        };
        let node = Self {
            topics: Default::default(),
            mode: DhtMode::default(),
            own_id,
            address_reports: ExternalIpConsensus::default(),
            routing_table: SharedTable::new(own_id),
            bootstrapped: bootstrapped_tx,
            partner: None,
            announce_tokens: AnnounceTokens::new(),
            sampling: Sampling::default(),
            peer_store: PeerStore::default(),
            items: ItemStore::default(),
            item_writes: HashMap::new(),
            pending_queries: HashMap::new(),
            next_lookup_id: 0,
            active_lookups: HashMap::new(),
            socket,
            command_rx: rx,
            cancel,
        };
        (
            node,
            NodeRoute {
                tx,
                local,
                bootstrapped: bootstrapped_rx,
            },
        )
    }

    fn next_tid(&self) -> TransactionId {
        loop {
            let tid = TransactionId(rand::random::<[u8; 4]>().to_vec());
            if !self.pending_queries.contains_key(&tid) {
                return tid;
            }
        }
    }

    async fn send_krpc(&self, msg: &KrpcMessage, addr: SocketAddr) {
        match msg
            .encode_with_mode(Some(addr), self.mode)
            .or_else(|error| msg.item_error(addr, error))
        {
            Ok(data) if data.len() > MAX_PAYLOAD => debug!("oversized KRPC response"),
            Ok(data) => {
                if let Err(e) = self.socket.send_to(&data, addr).await {
                    debug!("failed to send KRPC to {}: {}", addr, e);
                }
            }
            Err(e) => {
                warn!("failed to encode KRPC: {}", e);
            }
        }
    }

    async fn send_query(
        &mut self,
        query: QueryKind,
        addr: SocketAddr,
        node_id: Option<NodeId>,
        lookup: Option<LookupId>,
    ) {
        let transaction_id = self.next_tid();
        self.pending_queries.insert(
            transaction_id.clone(),
            PendingQuery {
                node_id,
                addr,
                sent_at: Instant::now(),
                query: query.clone(),
                lookup,
            },
        );
        self.send_krpc(
            &KrpcMessage::Query {
                transaction_id,
                query,
            },
            addr,
        )
        .await;
    }

    async fn send_ping(&mut self, addr: SocketAddr, id: Option<NodeId>) {
        if !self
            .pending_queries
            .values()
            .any(|pending| pending.addr == addr && matches!(pending.query, QueryKind::Ping { .. }))
        {
            self.send_query(QueryKind::Ping { id: self.own_id }, addr, id, None)
                .await;
        }
    }

    async fn send_announce_peer_to(
        &mut self,
        info_hash: [u8; 20],
        listener: AnnouncedListener,
        token: Vec<u8>,
        addr: SocketAddr,
        remote_id: NodeId,
    ) {
        let (port, seed, implied_port) = match listener {
            AnnouncedListener::Peer { port, seed } => (port, seed, false),
            AnnouncedListener::Topic => (self.socket.local_addr().port(), false, true),
        };
        self.send_query(
            QueryKind::AnnouncePeer {
                id: self.own_id,
                info_hash,
                port,
                token,
                seed,
                implied_port,
            },
            addr,
            Some(remote_id),
            None,
        )
        .await;
    }

    async fn run(mut self) {
        let mut buf = vec![0u8; MAX_PACKET_SIZE + 1];
        let mut refresh_timer = tokio::time::interval(REFRESH_INTERVAL);
        let mut cleanup_timer = tokio::time::interval(Duration::from_secs(60));
        let mut transaction_timer = tokio::time::interval(Duration::from_secs(1));

        info!("DHT node started with ID {}", self.own_id);

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    info!("DHT node shutting down");
                    break;
                }
                result = self.socket.recv_from(&mut buf) => {
                    match result {
                        Ok((len, addr)) => {
                            if len <= MAX_PACKET_SIZE && addr.is_ipv6()==self.socket.local_addr().is_ipv6() {
                                self.handle_incoming(&buf[..len], addr).await;
                            }
                        }
                        Err(e) => {
                            if e.kind()==std::io::ErrorKind::BrokenPipe {break}
                            warn!("DHT recv error: {}", e);
                        }
                    }
                }
                cmd = self.command_rx.recv() => {
                    let Some(cmd) = cmd else { break };
                    self.handle_command(cmd).await;
                }
                _ = refresh_timer.tick() => {
                    self.refresh_stale_buckets().await;
                }
                _ = cleanup_timer.tick() => {
                    self.announce_tokens.maybe_rotate();
                    self.peer_store.expire();
                    self.items.expire();
                }
                _ = transaction_timer.tick() => self.cleanup_transactions().await,
            }
        }
    }

    async fn handle_incoming(&mut self, data: &[u8], addr: SocketAddr) {
        match self.topics.receive(data, addr) {
            Ok(None) => {}
            Ok(Some(packets)) => {
                self.send_topic_packets(packets).await;
                return;
            }
            Err(_) => return,
        }
        let (msg, report, sender) = match KrpcMessage::incoming(data) {
            Ok(m) => m,
            Err(e) => {
                if self.mode.serves_queries()
                    && let Some(query) = e.downcast_ref::<super::rpc::MalformedQuery>()
                {
                    self.send_krpc(&query.rejection(), addr).await;
                }
                debug!("invalid KRPC from {}: {}", addr, e);
                return;
            }
        };

        match msg {
            KrpcMessage::Query {
                transaction_id,
                query,
            } => {
                if !self.mode.serves_queries() {
                    return;
                }
                // A read-only caller still receives service. Never extend a
                // verified contact's lifetime based on such a query.
                if sender.serves_queries()
                    && let Some(&id) = query.sender_id()
                {
                    self.routing_table
                        .apply(RoutingEvent::NodeQueried { id, addr });
                }
                let reply = self.answer(transaction_id, query, addr);
                self.send_krpc(&reply, addr).await;
            }
            KrpcMessage::Response {
                transaction_id,
                response,
            } => {
                self.handle_response(transaction_id, response, addr, report)
                    .await;
            }
            KrpcMessage::Error {
                transaction_id,
                code,
                message,
            } => {
                debug!(
                    "KRPC error from {} (tid={:?}): {} {}",
                    addr, transaction_id.0, code, message
                );
                if self
                    .pending_queries
                    .get(&transaction_id)
                    .is_some_and(|pending| pending.accepts_from(addr))
                {
                    self.observe_address(addr, report);
                    // A KRPC error completes the lookup step without supplying referrals.
                    self.reject_put(&transaction_id, code);
                    self.fail_query(&transaction_id, false).await;
                }
            }
        }
    }

    fn referrals(&self, via: SocketAddr, want: &Want, target: &NodeId) -> Referrals {
        want.referrals(via, |ipv6| {
            if via.is_ipv6() == ipv6 {
                self.routing_table.referrals(target)
            } else {
                self.partner
                    .as_ref()
                    .map(|other| other.referrals(target))
                    .unwrap_or_default()
            }
        })
    }

    fn answer(&mut self, tid: TransactionId, query: QueryKind, addr: SocketAddr) -> KrpcMessage {
        self.announce_tokens.maybe_rotate();
        let response = match query {
            QueryKind::SampleInfoHashes { target, want, .. } => {
                ResponseKind::SampleInfoHashes(NodeSample::draw(
                    self.own_id,
                    self.referrals(addr, &want, &target),
                    self.peer_store.live_keys(),
                ))
            }
            QueryKind::Ping { .. } => ResponseKind::Ping { id: self.own_id },
            QueryKind::FindNode { target, want, .. } => ResponseKind::FindNode {
                id: self.own_id,
                nodes: self.referrals(addr, &want, &target),
            },
            QueryKind::GetPeers {
                info_hash,
                want,
                options,
                ..
            } => {
                let (values, filters) =
                    options.answer(addr, self.peer_store.live(&info_hash), MAX_RETURNED_PEERS);
                ResponseKind::GetPeers {
                    id: self.own_id,
                    token: self.announce_tokens.generate_token(&addr),
                    nodes: self.referrals(addr, &want, &NodeId::from(info_hash)),
                    values,
                    filters,
                }
            }
            QueryKind::AnnouncePeer {
                info_hash,
                port,
                token,
                implied_port,
                seed,
                ..
            } => {
                if !self.announce_tokens.validate_token(&token, &addr) {
                    return KrpcMessage::Error {
                        transaction_id: tid,
                        code: ERR_PROTOCOL,
                        message: "Invalid token".to_string(),
                    };
                }

                let peer_addr = if implied_port {
                    addr
                } else {
                    SocketAddr::new(addr.ip(), port)
                };

                self.peer_store.record(info_hash, peer_addr, seed);
                ResponseKind::AnnouncePeer { id: self.own_id }
            }
            QueryKind::ItemGet { target, since, .. } => ResponseKind::Item {
                id: self.own_id,
                token: self.announce_tokens.generate_token(&addr),
                nodes: self.referrals(addr, &Want::both(), &target),
                content: self.items.resolve(target.as_bytes(), since),
            },
            QueryKind::ItemPut { token, content, .. } => {
                return self.record_item(tid, addr, token, content);
            }
            QueryKind::Unknown { method } => {
                return KrpcMessage::Error {
                    transaction_id: tid,
                    code: ERR_METHOD_UNKNOWN,
                    message: format!("Method Unknown: {method}"),
                };
            }
        };

        KrpcMessage::Response {
            transaction_id: tid,
            response,
        }
    }

    /// Only live, correlated responses and errors vote. A socket behind
    /// NAT can learn a different address from the peer listener or tracker.
    fn observe_address(&mut self, reporter: SocketAddr, report: Option<SocketAddr>) {
        let Some(observed) = report else { return };
        self.address_reports.record(reporter.ip(), observed.ip());
        if let Some(external) = self.address_reports.confirmed().next()
            && !self.own_id.valid_for(external)
        {
            self.own_id = NodeId::generate().bound_to(external);
            self.routing_table.recenter(self.own_id);
        }
    }

    async fn handle_response(
        &mut self,
        tid: TransactionId,
        response: ResponseKind,
        addr: SocketAddr,
        report: Option<SocketAddr>,
    ) {
        let Some(pending) = self.pending_queries.get(&tid) else {
            return;
        };
        let from_id = *response.sender_id();
        if !pending.accepts(addr, &response) || from_id == self.own_id {
            return;
        }
        let bridge = matches!(&pending.query, QueryKind::FindNode {want,..} if want.requests(addr,!addr.is_ipv6()));
        let sampling = matches!(pending.query, QueryKind::SampleInfoHashes { .. });
        let lookup = pending.lookup;
        self.pending_queries.remove(&tid);
        if let Some(lid) = lookup
            && let ResponseKind::Item { content, .. } = &response
            && let Some(ActiveLookup {
                kind: ActiveLookupKind::Item(read),
                ..
            }) = self.active_lookups.get_mut(&lid)
            && read.observe(from_id, addr, content).is_err()
        {
            self.advance_lookup(lid, LookupEvent::Timeout { node_id: from_id })
                .await;
            return;
        }
        self.observe_address(addr, report);
        let first_contact = self.routing_table.is_empty();
        let actions = self
            .routing_table
            .apply(RoutingEvent::NodeResponded { id: from_id, addr });
        if !self.routing_table.is_empty() && !*self.bootstrapped.borrow() {
            let _ = self.bootstrapped.send(true);
        }
        self.execute_routing_actions(actions).await;

        if let Some(ActiveLookup {
            kind: ActiveLookupKind::Scrape { census, .. },
            ..
        }) = lookup.and_then(|id| self.active_lookups.get_mut(&id))
        {
            match &response {
                ResponseKind::GetPeers {
                    values, filters, ..
                } => census.observe(filters.as_deref(), values),
                // A tokenless empty get_peers response looks like find_node.
                ResponseKind::FindNode { .. } => census.observe(None, &[]),
                _ => {}
            }
        }
        if let Some(lid) = lookup
            && let Some(reply) = self.item_writes.remove(&lid)
        {
            let _ = reply.send(Ok(()));
            return;
        }
        // Referrals are candidates for a lookup. Only their own replies establish reachability.
        let (contacts, peers, token) = match response {
            ResponseKind::SampleInfoHashes(page) => {
                self.sampling.resolve(addr, Ok(page));
                return;
            }
            // Older forward-compatible nodes answer any target query as find_node.
            ResponseKind::FindNode { .. } if sampling => {
                self.sampling.resolve(
                    addr,
                    Err(anyhow::anyhow!("DHT node does not support sampling")),
                );
                return;
            }
            ResponseKind::Item { nodes, token, .. } => (nodes, Vec::new(), Some(token)),
            ResponseKind::FindNode { nodes, .. } => (nodes, Vec::new(), None),
            ResponseKind::GetPeers {
                nodes,
                values,
                token,
                ..
            } => (
                nodes,
                values.into_iter().map(|peer| peer.addr).collect(),
                (!token.is_empty()).then_some(token),
            ),
            ResponseKind::Ping { .. } | ResponseKind::AnnouncePeer { .. } => {
                if first_contact {
                    // A legacy bootstrap can still introduce compliant
                    // candidates without occupying a routing-table slot.
                    self.begin_lookup(
                        ActiveLookupKind::FindNode {
                            target: self.own_id,
                        },
                        vec![(from_id, addr)],
                    )
                    .await;
                }
                return;
            }
        };
        // An ID can be valid in both DHTs. Exclude the responder only
        // within its own family and probe cross-family candidates directly.
        let candidates = |ipv6| {
            contacts
                .contacts(ipv6)
                .iter()
                .filter(|node| {
                    node.id != self.own_id && (ipv6 != addr.is_ipv6() || node.id != from_id)
                })
                .take(K)
                .map(|node| (node.id, node.addr))
                .collect::<Vec<_>>()
        };
        if bridge && let Some(partner) = &self.partner {
            partner.bootstrap(candidates(!addr.is_ipv6()));
        }
        let nodes = candidates(addr.is_ipv6());
        if let Some(lid) = lookup {
            self.advance_lookup(
                lid,
                LookupEvent::Response {
                    from_id,
                    nodes,
                    peers,
                    token,
                },
            )
            .await;
        } else if !nodes.is_empty() {
            // The initial, unaddressed find_node to a bootstrap contact uses our own ID.
            self.begin_lookup(
                ActiveLookupKind::FindNode {
                    target: self.own_id,
                },
                nodes,
            )
            .await;
        }
    }

    async fn handle_command(&mut self, cmd: DhtCommand) {
        match cmd {
            DhtCommand::Topic { request, reply } => {
                let _ = reply.send(self.subscribe_to(request).await);
            }
            DhtCommand::ReadItem(read) => self.start_lookup(ActiveLookupKind::Item(read)).await,
            DhtCommand::LocalItem(read) => read.finish(None, &self.items),
            DhtCommand::WriteItem(write) => self.issue_put(write).await,
            DhtCommand::BootstrapContacts { reply } => {
                let _ = reply.send(self.routing_table.bootstrap_contacts());
            }
            DhtCommand::LocalScrape { info_hash, reply } => {
                let mut census = Census::default();
                census.local(self.peer_store.live(&info_hash));
                let _ = reply.send(census);
            }
            DhtCommand::Scrape { info_hash, reply } => {
                self.start_lookup(ActiveLookupKind::Scrape {
                    info_hash,
                    reply,
                    census: Default::default(),
                })
                .await;
            }
            DhtCommand::GetPeers {
                info_hash,
                options,
                reply,
            } => {
                self.start_lookup(ActiveLookupKind::GetPeers {
                    info_hash,
                    options,
                    reply,
                })
                .await;
            }
            DhtCommand::StreamPeers {
                info_hash,
                options,
                peers_tx,
            } => {
                let mut emitted = HashSet::new();
                for (addr, seed) in self.peer_store.live(&info_hash) {
                    if options.includes(seed) && emitted.insert(addr) {
                        match peers_tx.try_send(addr) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {}
                            Err(mpsc::error::TrySendError::Closed(_)) => return,
                        }
                    }
                }
                if peers_tx.is_closed() {
                    return;
                }
                self.start_lookup(ActiveLookupKind::StreamPeers {
                    info_hash,
                    options,
                    peers_tx,
                    emitted,
                })
                .await;
            }
            DhtCommand::Announce {
                info_hash,
                port,
                seed,
            } => {
                self.start_lookup(ActiveLookupKind::Announce {
                    info_hash,
                    port,
                    seed,
                })
                .await;
            }
            DhtCommand::SampleInfoHashes {
                addr,
                target,
                reply,
            } => {
                if self.sampling.begin(addr, reply) {
                    self.send_query(
                        QueryKind::SampleInfoHashes {
                            id: self.own_id,
                            target,
                            want: Want::both(),
                        },
                        addr,
                        None,
                        None,
                    )
                    .await;
                }
            }
            DhtCommand::Ping { addr } => self.send_ping(addr, None).await,
            DhtCommand::BootstrapFamily(candidates) => {
                if self.routing_table.is_empty()
                    && !self
                        .active_lookups
                        .values()
                        .any(|active| matches!(active.kind, ActiveLookupKind::FindNode { .. }))
                {
                    self.begin_lookup(
                        ActiveLookupKind::FindNode {
                            target: self.own_id,
                        },
                        candidates,
                    )
                    .await;
                }
            }
            DhtCommand::AddBootstrapNode { addr } => {
                self.send_query(
                    QueryKind::FindNode {
                        id: self.own_id,
                        target: self.own_id,
                        want: if self.partner.is_some() {
                            Want::both()
                        } else {
                            Want::default()
                        },
                    },
                    addr,
                    None,
                    None,
                )
                .await;
            }
        }
    }

    async fn start_lookup(&mut self, kind: ActiveLookupKind) {
        let initial = self.routing_table.lookup_seeds(&kind.target());
        self.begin_lookup(kind, initial).await;
    }

    async fn begin_lookup(&mut self, kind: ActiveLookupKind, initial: Vec<(NodeId, SocketAddr)>) {
        let mut lookup = IterativeLookup::new(kind.target(), initial);
        if matches!(
            kind,
            ActiveLookupKind::Announce { .. } | ActiveLookupKind::Topic { .. }
        ) || matches!(kind, ActiveLookupKind::Item(_))
        {
            lookup = lookup.for_storage();
        }
        let actions = lookup.start();
        let lid = self.next_lookup_id;
        self.next_lookup_id += 1;
        self.active_lookups
            .insert(lid, ActiveLookup { kind, lookup });
        self.execute_lookup_actions(lid, actions).await;
    }

    fn retire_lookup(&mut self, lid: LookupId) {
        self.active_lookups.remove(&lid);
        self.pending_queries
            .retain(|_, pending| pending.lookup != Some(lid));
    }

    async fn advance_lookup(&mut self, lid: LookupId, event: LookupEvent) {
        let Some(active) = self.active_lookups.get_mut(&lid) else {
            return;
        };
        if let ActiveLookupKind::StreamPeers {
            peers_tx, emitted, ..
        } = &mut active.kind
        {
            if peers_tx.is_closed() {
                self.retire_lookup(lid);
                return;
            }
            if let LookupEvent::Response { peers, .. } = &event {
                for &peer in peers {
                    if emitted.insert(peer) {
                        match peers_tx.try_send(peer) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {}
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                self.retire_lookup(lid);
                                return;
                            }
                        }
                    }
                }
            }
        }
        let actions = active.lookup.apply(event);
        self.execute_lookup_actions(lid, actions).await;
    }

    async fn execute_lookup_actions(&mut self, lid: LookupId, actions: Vec<LookupAction>) {
        if matches!(
            self.active_lookups.get(&lid).map(|a| &a.kind),
            Some(ActiveLookupKind::StreamPeers { peers_tx, .. }) if peers_tx.is_closed()
        ) {
            self.retire_lookup(lid);
            return;
        }
        for LookupAction::SendQuery { id, addr } in actions {
            let query = self.active_lookups[&lid]
                .kind
                .query(self.own_id, self.partner.is_some());
            self.send_query(query, addr, Some(id), Some(lid)).await;
        }
        if !self.active_lookups[&lid].lookup.is_converged() {
            return;
        }
        let Some(ActiveLookup { kind, lookup }) = self.active_lookups.remove(&lid) else {
            return;
        };
        match kind {
            ActiveLookupKind::Scrape {
                info_hash,
                reply,
                mut census,
            } => {
                census.local(self.peer_store.live(&info_hash));
                let _ = reply.send(*census);
            }
            ActiveLookupKind::GetPeers {
                info_hash,
                options,
                reply,
            } => {
                let mut peers = lookup.collected_peers().to_vec();
                for (addr, seed) in self.peer_store.live(&info_hash) {
                    if options.includes(seed) && !peers.contains(&addr) {
                        peers.push(addr);
                    }
                }
                let _ = reply.send(peers);
            }
            ActiveLookupKind::StreamPeers { .. } => {}
            ActiveLookupKind::Announce {
                info_hash,
                port,
                seed,
            } => {
                for (id, addr, token) in lookup.announcements() {
                    self.send_announce_peer_to(
                        info_hash,
                        AnnouncedListener::Peer { port, seed },
                        token,
                        addr,
                        id,
                    )
                    .await;
                }
            }
            ActiveLookupKind::Item(read) => read.finish(Some(lookup), &self.items),
            ActiveLookupKind::FindNode { .. } => {}
            ActiveLookupKind::Topic { info_hash } => {
                self.topic_bootstrapped(info_hash, lookup).await
            }
        }
    }

    async fn refresh_stale_buckets(&mut self) {
        for target in self.routing_table.refresh_targets(REFRESH_INTERVAL) {
            self.start_lookup(ActiveLookupKind::FindNode { target })
                .await;
        }
    }

    async fn execute_routing_actions(&mut self, actions: Vec<RoutingAction>) {
        for RoutingAction::PingNode { id, addr } in actions {
            self.send_ping(addr, Some(id)).await;
        }
    }

    async fn cleanup_transactions(&mut self) {
        self.service_topics().await;
        let closed: Vec<LookupId> = self
            .active_lookups
            .iter()
            .filter_map(|(&lid, active)| {
                matches!(&active.kind, ActiveLookupKind::StreamPeers { peers_tx, .. } if peers_tx.is_closed())
                    .then_some(lid)
            })
            .collect();
        for lid in closed {
            self.retire_lookup(lid);
        }
        let timed_out: Vec<_> = self
            .pending_queries
            .iter()
            .filter(|(_, pending)| pending.expired())
            .map(|(tid, _)| tid.clone())
            .collect();
        for tid in timed_out {
            self.fail_query(&tid, true).await;
        }
    }

    async fn fail_query(&mut self, tid: &TransactionId, timed_out: bool) {
        let Some(pending) = self.pending_queries.remove(tid) else {
            return;
        };
        if matches!(pending.query, QueryKind::SampleInfoHashes { .. }) {
            let cause = if timed_out {
                "sampling request timed out"
            } else {
                "DHT node rejected sampling"
            };
            self.sampling
                .resolve(pending.addr, Err(anyhow::anyhow!(cause)));
            return;
        }
        if let Some(node_id) = pending.node_id {
            if timed_out {
                let actions = self.routing_table.apply(RoutingEvent::NodeFailed {
                    id: node_id,
                    addr: pending.addr,
                });
                self.execute_routing_actions(actions).await;
            }
            if let Some(lid) = pending.lookup {
                if let Some(reply) = self.item_writes.remove(&lid) {
                    let _ = reply.send(Err(anyhow::anyhow!("DHT put timed out")));
                    return;
                }
                self.advance_lookup(lid, LookupEvent::Timeout { node_id })
                    .await;
            }
        }
    }
}

#[cfg(test)]
mod addresses;
#[cfg(test)]
mod fallback;
#[cfg(test)]
mod topic_port;
mod topics;

#[cfg(test)]
mod envelope;
#[cfg(test)]
mod identity;
#[cfg(test)]
mod read_only;
#[cfg(test)]
mod sampling;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0005::rpc::CompactNodeInfo;
    use std::net::Ipv4Addr;

    fn localhost(port: u16) -> SocketAddr {
        SocketAddr::new(Ipv4Addr::new(127, 0, 0, 1).into(), port)
    }

    #[tokio::test(start_paused = true)]
    async fn announcements_are_bounded_and_replace_the_previous_port() {
        let mut store = PeerStore::default();
        let target = [0x71; 20];
        for port in 1..=1000 {
            store.announce(target, localhost(port));
        }
        assert_eq!(store.recent(&target).collect::<Vec<_>>(), [localhost(1000)]);
        for last in 1..=254 {
            store.announce(
                target,
                SocketAddr::new(Ipv4Addr::new(192, 0, 2, last).into(), 6881),
            );
        }
        assert_eq!(store.recent(&target).count(), PeerStore::PER_SWARM);
        for i in 0..=PeerStore::MAX_SWARMS {
            let mut hash = [0; 20];
            hash[..8].copy_from_slice(&(i as u64).to_be_bytes());
            store.announce(hash, localhost(6881));
        }
        assert_eq!(store.swarms.len(), PeerStore::MAX_SWARMS);
        assert_eq!(store.recent(&target).count(), 0);
        store.announce(target, localhost(6881));
        store.announce(target, localhost(6882));
        tokio::time::advance(PEER_TTL / 2).await;
        store.announce(target, localhost(6881));
        tokio::time::advance(PEER_TTL / 2).await;
        assert_eq!(store.recent(&target).collect::<Vec<_>>(), [localhost(6881)]);
        store.expire();
        assert_eq!(store.oldest.len(), 1);
        tokio::time::advance(PEER_TTL / 2).await;
        store.expire();
        assert!(store.oldest.is_empty());
        assert!(store.swarms.is_empty());
    }

    /// Observe the wire responses of the actor, with the production token check and peer store.
    #[tokio::test(start_paused = true)]
    #[ignore = "requires spock"]
    async fn spock_bep_0005() {
        use serde_json::json;
        let socket = UdpSocket::bind(localhost(0)).await.unwrap();
        let (mut node, _handle) = DhtNode::with_socket(socket, CancellationToken::new()).unwrap();
        let id = NodeId::from([0x7d; 20]);
        let info_hash = [0x5a; 20];
        let tid = TransactionId(vec![0x00, 0xff]);
        let observed = |node: &mut DhtNode| {
            let reply = node.answer(
                tid.clone(),
                QueryKind::GetPeers {
                    options: Default::default(),
                    id,
                    info_hash,
                    want: Want::default(),
                },
                localhost(4000),
            );
            let (token, values) = match reply {
                KrpcMessage::Response {
                    response: ResponseKind::GetPeers { token, values, .. },
                    ..
                } => (token, values),
                _ => panic!("missing get_peers response"),
            };
            let peers: Vec<_> = values
                .into_iter()
                .map(|peer| {
                    if peer.addr == localhost(6881) {
                        "explicit"
                    } else if peer.addr == localhost(5000) {
                        "implied"
                    } else {
                        "foreign"
                    }
                })
                .collect();
            (token, peers)
        };
        let mut run = vec![json!({"state":{"peers":observed(&mut node).1}})];
        let mut token = vec![];
        for step in [
            "explicit", "issue", "foreign", "explicit", "explicit", "rotate", "implied", "rotate",
            "explicit", "issue", "implied",
        ] {
            let observation = match step {
                "issue" => {
                    let (new_token, peers) = observed(&mut node);
                    token = new_token;
                    json!({"action":"issue","state":{"peers":peers}})
                }
                "rotate" => {
                    tokio::time::advance(TOKEN_ROTATE_INTERVAL).await;
                    json!({"action":"rotate","state":{"peers":observed(&mut node).1}})
                }
                _ => {
                    let sender = if step == "foreign" {
                        SocketAddr::new(Ipv4Addr::new(127, 0, 0, 2).into(), 5000)
                    } else {
                        localhost(5000)
                    };
                    let reply = node.answer(
                        tid.clone(),
                        QueryKind::AnnouncePeer {
                            seed: false,
                            id,
                            info_hash,
                            port: 6881,
                            token: token.clone(),
                            implied_port: step == "implied",
                        },
                        sender,
                    );
                    let accepted = match reply {
                        KrpcMessage::Response {
                            response: ResponseKind::AnnouncePeer { .. },
                            ..
                        } => true,
                        KrpcMessage::Error {
                            code: ERR_PROTOCOL, ..
                        } => false,
                        _ => panic!("unexpected announce response {reply:?}"),
                    };
                    json!({"action":"announce", "args":[step], "state":{"peers":observed(&mut node).1, "accepted":accepted}})
                }
            };
            run.push(observation);
        }
        crate::bep::conformance::trace(5, run);
    }

    async fn recv_query(socket: &UdpSocket) -> (TransactionId, QueryKind) {
        let mut buf = [0; MAX_PACKET_SIZE];
        let bytes = tokio::time::timeout(Duration::from_secs(2), socket.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let KrpcMessage::Query {
            transaction_id,
            query,
        } = KrpcMessage::decode(&buf[..bytes]).unwrap()
        else {
            panic!("expected KRPC query")
        };
        (transaction_id, query)
    }

    #[tokio::test]
    async fn lookup_only_completes_for_the_expected_node_and_method_or_its_error() {
        let socket = UdpSocket::bind(localhost(0)).await.unwrap();
        let (mut node, _handle) = DhtNode::with_socket(socket, CancellationToken::new()).unwrap();
        let remote = UdpSocket::bind(localhost(0)).await.unwrap();
        let addr = remote.local_addr().unwrap();
        let other = localhost(if addr.port() == 5001 { 5002 } else { 5001 });
        let id = NodeId::from([0x77; 20]);
        node.routing_table
            .apply(RoutingEvent::NodeResponded { id, addr });
        let (reply, mut result) = oneshot::channel();
        node.handle_command(DhtCommand::GetPeers {
            options: Default::default(),
            info_hash: [0xcd; 20],
            reply,
        })
        .await;
        let (tid, query) = recv_query(&remote).await;
        assert!(matches!(query, QueryKind::GetPeers { .. }));
        let values = |id| ResponseKind::GetPeers {
            filters: None,
            nodes: Referrals::default(),
            id,
            token: vec![0x44],
            values: vec![CompactPeerInfo {
                addr: localhost(6881),
            }],
        };
        node.handle_response(tid.clone(), values(id), other, None)
            .await;
        node.handle_response(tid.clone(), values(NodeId::from([0x55; 20])), addr, None)
            .await;
        node.handle_response(tid.clone(), ResponseKind::Ping { id }, addr, None)
            .await;
        let error = KrpcMessage::Error {
            transaction_id: tid,
            code: ERR_PROTOCOL,
            message: "Invalid argument".into(),
        }
        .encode()
        .unwrap();
        node.handle_incoming(&error, other).await;
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        node.handle_incoming(&error, addr).await;
        assert!(result.try_recv().unwrap().is_empty());
        assert!(node.pending_queries.is_empty());
        assert!(node.active_lookups.is_empty());
    }

    async fn referral_timeouts() -> Result<Vec<serde_json::Value>> {
        use serde_json::json;
        let socket = UdpSocket::bind(localhost(0)).await?;
        let (mut node, _handle) = DhtNode::with_socket(socket, CancellationToken::new())?;
        let verified = UdpSocket::bind(localhost(0)).await?;
        let stale = UdpSocket::bind(localhost(0)).await?;
        let id = NodeId::from([0x77; 20]);
        let addr = verified.local_addr()?;
        let other = stale.local_addr()?;
        node.routing_table
            .apply(RoutingEvent::NodeResponded { id, addr });
        let observe = |node: &DhtNode| {
            json!({
                "pending":!node.active_lookups.is_empty(),
                "current":node.pending_queries.values().any(|q| q.addr == addr),
                "advertised":node.routing_table.referrals(&id).iter().any(|entry| entry.addr == addr),
                "usable":node.routing_table.lookup_seeds(&id).contains(&(id,addr)),
            })
        };
        let mut trace = vec![json!({"state":observe(&node)})];
        for endpoint in [other, other, addr, other, addr] {
            let (reply, mut result) = oneshot::channel();
            node.begin_lookup(
                ActiveLookupKind::GetPeers {
                    options: Default::default(),
                    info_hash: [0xab; 20],
                    reply,
                },
                vec![(id, endpoint)],
            )
            .await;
            trace.push(json!({"action":"issue","args":[endpoint==addr],"state":observe(&node)}));
            tokio::time::advance(TRANSACTION_TIMEOUT).await;
            node.cleanup_transactions().await;
            assert!(result.try_recv()?.is_empty());
            assert!(node.pending_queries.is_empty());
            trace.push(json!({"action":"expire","state":observe(&node)}));
        }
        Ok(trace)
    }

    #[tokio::test(start_paused = true)]
    async fn a_stale_referral_times_out_without_penalizing_the_verified_endpoint() -> Result<()> {
        let trace = referral_timeouts().await?;
        let outcomes = trace.iter().skip(2).step_by(2).map(|event| {
            let state = &event["state"];
            (state["advertised"] == true, state["usable"] == true)
        });
        assert!(outcomes.eq([
            (true, true),
            (true, true),
            (false, true),
            (false, true),
            (false, false)
        ]));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[ignore = "requires spock"]
    async fn spock_bep_0005_timeout() -> Result<()> {
        crate::bep::conformance::trace_model("bep_0005_timeout", 5, referral_timeouts().await?);
        Ok(())
    }

    #[tokio::test]
    async fn bootstrap_checks_referrals_and_announces_the_requested_tcp_port() {
        let socket = UdpSocket::bind(localhost(0)).await.unwrap();
        let port = socket.local_addr().unwrap().port();
        let (mut node, handle) = DhtNode::with_socket(socket, CancellationToken::new()).unwrap();
        assert_eq!(
            handle.port_message(localhost(0).ip()),
            Some(PeerMessage::Port { port })
        );
        let router = UdpSocket::bind(localhost(0)).await.unwrap();
        let remote = UdpSocket::bind(localhost(0)).await.unwrap();
        let bootstrap = router.local_addr().unwrap();
        let addr = remote.local_addr().unwrap();
        let id = NodeId::from([0x6a; 20]);
        let router_id = NodeId::from([0x55; 20]);
        node.handle_command(DhtCommand::AddBootstrapNode { addr: bootstrap })
            .await;
        let (tid, query) = recv_query(&router).await;
        assert!(
            matches!(query, QueryKind::FindNode { id, target, .. } if id == target && id == node.own_id)
        );
        node.handle_response(
            tid,
            ResponseKind::FindNode {
                id: router_id,
                nodes: Referrals::v4(vec![CompactNodeInfo { id, addr }]),
            },
            bootstrap,
            None,
        )
        .await;
        assert_eq!(
            node.routing_table
                .bootstrap_contacts()
                .into_iter()
                .collect::<Vec<_>>(),
            [(bootstrap.ip().to_string(), bootstrap.port())]
        );
        let (tid, _) = recv_query(&remote).await;
        node.handle_response(
            tid,
            ResponseKind::FindNode {
                id,
                nodes: Referrals::v4(vec![]),
            },
            addr,
            None,
        )
        .await;
        assert_eq!(
            node.routing_table.bootstrap_contacts().into_iter().count(),
            2
        );
        let info_hash = [0x31; 20];
        node.handle_command(DhtCommand::Announce {
            seed: false,
            info_hash,
            port: 6881,
        })
        .await;
        for (socket, id, addr, opaque) in [
            (&router, router_id, bootstrap, 0xaa),
            (&remote, id, addr, 0xbb),
        ] {
            let (tid, query) = recv_query(socket).await;
            assert!(matches!(query, QueryKind::GetPeers {info_hash:h, ..} if h == info_hash));
            node.handle_response(
                tid,
                ResponseKind::GetPeers {
                    filters: None,
                    values: vec![],
                    id,
                    nodes: Referrals::v4(vec![]),
                    token: vec![opaque],
                },
                addr,
                None,
            )
            .await;
        }
        for (socket, opaque) in [(&router, 0xaa), (&remote, 0xbb)] {
            let (_, query) = recv_query(socket).await;
            assert_eq!(
                query,
                QueryKind::AnnouncePeer {
                    seed: false,
                    id: node.own_id,
                    info_hash,
                    port: 6881,
                    token: vec![opaque],
                    implied_port: false
                }
            );
        }
    }

    // -- Announce token tests --

    #[test]
    fn token_validates_current() {
        let tm = AnnounceTokens::new();
        let addr = localhost(6881);
        let token = tm.generate_token(&addr);
        assert!(tm.validate_token(&token, &addr));
    }

    #[test]
    fn token_follows_ip_across_nat_port_changes() {
        let tm = AnnounceTokens::new();
        let addr1 = localhost(6881);
        let addr2 = localhost(6882);
        let token = tm.generate_token(&addr1);
        assert!(tm.validate_token(&token, &addr2));
        let other = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 2).into(), 6881);
        assert!(!tm.validate_token(&token, &other));
    }

    #[test]
    fn token_validates_previous_secret() {
        let current = [0x01; 16];
        let previous = [0x02; 16];
        let tm = AnnounceTokens::new_with_secrets(current, previous);
        let addr = localhost(6881);

        // Token from previous secret should also validate
        let old_token = tm.make_token(&previous, &addr);
        assert!(tm.validate_token(&old_token, &addr));
    }

    #[test]
    fn token_rejects_random_bytes() {
        let tm = AnnounceTokens::new();
        let addr = localhost(6881);
        assert!(!tm.validate_token(b"random_garbage", &addr));
    }

    // -- DhtNode integration tests --

    #[tokio::test]
    async fn ping_roundtrip() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_addr = localhost(socket.local_addr().unwrap().port());
        let (_handle, dht_id) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        // Create a mock peer
        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_id = NodeId::generate();

        // Send a ping query to the DHT node
        let ping = KrpcMessage::Query {
            transaction_id: TransactionId(b"pp".to_vec()),
            query: QueryKind::Ping { id: mock_id },
        };
        let data = ping.encode().unwrap();
        mock.send_to(&data, dht_addr).await.unwrap();

        // Receive response
        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let response = KrpcMessage::decode(&buf[..len]).unwrap();
        match response {
            KrpcMessage::Response {
                transaction_id,
                response: ResponseKind::Ping { id },
            } => {
                assert_eq!(transaction_id, TransactionId(b"pp".to_vec()));
                assert_eq!(id, dht_id);
            }
            other => panic!("expected ping response, got {:?}", other),
        }

        cancel.cancel();
    }

    #[tokio::test]
    async fn find_node_returns_nodes() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_addr = localhost(socket.local_addr().unwrap().port());
        let (_handle, dht_id) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_id = NodeId::generate();
        let target = NodeId::generate();

        // Send find_node
        let query = KrpcMessage::Query {
            transaction_id: TransactionId(b"fn".to_vec()),
            query: QueryKind::FindNode {
                want: Want::default(),
                id: mock_id,
                target,
            },
        };
        mock.send_to(&query.encode().unwrap(), dht_addr)
            .await
            .unwrap();

        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let response = KrpcMessage::decode(&buf[..len]).unwrap();
        match response {
            KrpcMessage::Response {
                response: ResponseKind::FindNode { id, nodes },
                ..
            } => {
                assert_eq!(id, dht_id);
                assert!(
                    nodes.contacts(false).is_empty(),
                    "a query alone cannot prove reachability"
                );
            }
            other => panic!("expected find_node response, got {:?}", other),
        }

        cancel.cancel();
    }

    #[tokio::test]
    async fn get_peers_without_peers_returns_nodes() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_addr = localhost(socket.local_addr().unwrap().port());
        let (_handle, dht_id) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_id = NodeId::generate();

        let query = KrpcMessage::Query {
            transaction_id: TransactionId(b"gp".to_vec()),
            query: QueryKind::GetPeers {
                options: Default::default(),
                want: Want::default(),
                id: mock_id,
                info_hash: [0xAA; 20],
            },
        };
        mock.send_to(&query.encode().unwrap(), dht_addr)
            .await
            .unwrap();

        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let response = KrpcMessage::decode(&buf[..len]).unwrap();
        match response {
            KrpcMessage::Response {
                response: ResponseKind::GetPeers { id, token, .. },
                ..
            } => {
                assert_eq!(id, dht_id);
                assert!(!token.is_empty());
            }
            other => panic!("expected get_peers nodes response, got {:?}", other),
        }

        cancel.cancel();
    }

    #[tokio::test]
    async fn announce_peer_with_valid_token() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_addr = localhost(socket.local_addr().unwrap().port());
        let (_handle, dht_id) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_id = NodeId::generate();
        let info_hash = [0xBB; 20];

        // First get a token via get_peers
        let gp = KrpcMessage::Query {
            transaction_id: TransactionId(b"g1".to_vec()),
            query: QueryKind::GetPeers {
                options: Default::default(),
                want: Want::default(),
                id: mock_id,
                info_hash,
            },
        };
        mock.send_to(&gp.encode().unwrap(), dht_addr).await.unwrap();

        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let token = match KrpcMessage::decode(&buf[..len]).unwrap() {
            KrpcMessage::Response {
                response: ResponseKind::GetPeers { token, .. },
                ..
            } => token,
            other => panic!("expected get_peers response, got {:?}", other),
        };

        // Now announce with that token
        let announce = KrpcMessage::Query {
            transaction_id: TransactionId(b"a1".to_vec()),
            query: QueryKind::AnnouncePeer {
                seed: false,
                id: mock_id,
                info_hash,
                port: 6881,
                token,
                implied_port: false,
            },
        };
        mock.send_to(&announce.encode().unwrap(), dht_addr)
            .await
            .unwrap();

        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let response = KrpcMessage::decode(&buf[..len]).unwrap();
        match response {
            KrpcMessage::Response {
                response: ResponseKind::Ping { id },
                ..
            } => {
                // announce_peer response is indistinguishable from ping
                assert_eq!(id, dht_id);
            }
            other => panic!("expected announce response, got {:?}", other),
        }

        // Now get_peers should return the announced peer
        let gp2 = KrpcMessage::Query {
            transaction_id: TransactionId(b"g2".to_vec()),
            query: QueryKind::GetPeers {
                options: Default::default(),
                want: Want::default(),
                id: mock_id,
                info_hash,
            },
        };
        mock.send_to(&gp2.encode().unwrap(), dht_addr)
            .await
            .unwrap();

        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        match KrpcMessage::decode(&buf[..len]).unwrap() {
            KrpcMessage::Response {
                response: ResponseKind::GetPeers { values, .. },
                ..
            } => {
                assert_eq!(values.len(), 1);
                assert_eq!(values[0].addr.port(), 6881);
            }
            other => panic!("expected get_peers with values, got {:?}", other),
        }

        cancel.cancel();
    }

    #[tokio::test]
    async fn announce_peer_with_invalid_token() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_addr = localhost(socket.local_addr().unwrap().port());
        let (_handle, _) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_id = NodeId::generate();

        let announce = KrpcMessage::Query {
            transaction_id: TransactionId(b"a2".to_vec()),
            query: QueryKind::AnnouncePeer {
                seed: false,
                id: mock_id,
                info_hash: [0xCC; 20],
                port: 6881,
                token: b"bad_token".to_vec(),
                implied_port: false,
            },
        };
        mock.send_to(&announce.encode().unwrap(), dht_addr)
            .await
            .unwrap();

        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let response = KrpcMessage::decode(&buf[..len]).unwrap();
        match response {
            KrpcMessage::Error { code, .. } => {
                assert_eq!(code, ERR_PROTOCOL);
            }
            other => panic!("expected error response, got {:?}", other),
        }

        cancel.cancel();
    }

    #[tokio::test]
    async fn handle_via_command_channel() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (handle, _) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        // Test that ping command doesn't panic
        handle.ping(localhost(9999)).await.unwrap();

        // Test get_peers returns (empty since no peers known)
        assert!(
            handle
                .bootstrap_contacts()
                .await
                .unwrap()
                .into_iter()
                .next()
                .is_none()
        );
        let peers = handle.get_peers([0xDD; 20]).await.unwrap();
        assert!(peers.is_empty());

        cancel.cancel();
    }

    #[tokio::test]
    async fn invalid_arguments_retain_the_query_transaction_id() {
        let cancel = CancellationToken::new();
        let socket = UdpSocket::bind(localhost(0)).await.unwrap();
        let addr = socket.local_addr().unwrap();
        let (_handle, _) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();
        let remote = UdpSocket::bind(localhost(0)).await.unwrap();
        remote
            .send_to(b"d1:ad2:id1:xe1:q4:ping1:t2:xx1:y1:qe", addr)
            .await
            .unwrap();
        let mut buf = [0; MAX_PACKET_SIZE];
        let bytes = tokio::time::timeout(Duration::from_secs(2), remote.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(KrpcMessage::decode(&buf[..bytes]).unwrap(), KrpcMessage::Error {
            transaction_id, code: ERR_PROTOCOL, ..
        } if transaction_id.0 == b"xx")
        );
        cancel.cancel();
    }

    #[tokio::test]
    async fn unknown_method_returns_error() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_addr = localhost(socket.local_addr().unwrap().port());
        let (_handle, _) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        // Build a raw query with an unknown method
        let mut args = std::collections::HashMap::new();
        args.insert(
            b"id".to_vec(),
            serde_bencode::value::Value::Bytes(vec![0x01; 20]),
        );
        let mut d = std::collections::HashMap::new();
        d.insert(
            b"t".to_vec(),
            serde_bencode::value::Value::Bytes(b"um".to_vec()),
        );
        d.insert(
            b"y".to_vec(),
            serde_bencode::value::Value::Bytes(b"q".to_vec()),
        );
        d.insert(
            b"q".to_vec(),
            serde_bencode::value::Value::Bytes(b"fancy_new_method".to_vec()),
        );
        d.insert(b"a".to_vec(), serde_bencode::value::Value::Dict(args));
        let data = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(d)).unwrap();
        mock.send_to(&data, dht_addr).await.unwrap();

        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let response = KrpcMessage::decode(&buf[..len]).unwrap();
        match response {
            KrpcMessage::Error {
                code,
                message,
                transaction_id,
            } => {
                assert_eq!(code, ERR_METHOD_UNKNOWN);
                assert_eq!(transaction_id, TransactionId(b"um".to_vec()));
                assert!(message.contains("fancy_new_method"));
            }
            other => panic!("expected error response, got {:?}", other),
        }

        cancel.cancel();
    }

    #[tokio::test]
    async fn announce_peer_with_implied_port() {
        let cancel = CancellationToken::new();

        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dht_addr = localhost(socket.local_addr().unwrap().port());
        let (_handle, _) = DhtNode::start_with_socket(socket, cancel.clone())
            .await
            .unwrap();

        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_port = mock.local_addr().unwrap().port();
        let mock_id = NodeId::generate();
        let info_hash = [0xDD; 20];

        // Get a token
        let gp = KrpcMessage::Query {
            transaction_id: TransactionId(b"t1".to_vec()),
            query: QueryKind::GetPeers {
                options: Default::default(),
                want: Want::default(),
                id: mock_id,
                info_hash,
            },
        };
        mock.send_to(&gp.encode().unwrap(), dht_addr).await.unwrap();

        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let token = match KrpcMessage::decode(&buf[..len]).unwrap() {
            KrpcMessage::Response {
                response: ResponseKind::GetPeers { token, .. },
                ..
            } => token,
            other => panic!("expected get_peers response, got {:?}", other),
        };

        // Announce with implied_port=true — port field should be ignored,
        // UDP source port (mock_port) should be used instead
        let announce = KrpcMessage::Query {
            transaction_id: TransactionId(b"t2".to_vec()),
            query: QueryKind::AnnouncePeer {
                seed: false,
                id: mock_id,
                info_hash,
                port: 9999, // should be ignored
                token,
                implied_port: true,
            },
        };
        mock.send_to(&announce.encode().unwrap(), dht_addr)
            .await
            .unwrap();

        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        // Should get a successful response (ping-like)
        match KrpcMessage::decode(&buf[..len]).unwrap() {
            KrpcMessage::Response {
                response: ResponseKind::Ping { .. },
                ..
            } => {}
            other => panic!("expected announce response, got {:?}", other),
        }

        // Verify the stored peer uses mock_port (UDP source), not 9999
        let gp2 = KrpcMessage::Query {
            transaction_id: TransactionId(b"t3".to_vec()),
            query: QueryKind::GetPeers {
                options: Default::default(),
                want: Want::default(),
                id: mock_id,
                info_hash,
            },
        };
        mock.send_to(&gp2.encode().unwrap(), dht_addr)
            .await
            .unwrap();

        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        match KrpcMessage::decode(&buf[..len]).unwrap() {
            KrpcMessage::Response {
                response: ResponseKind::GetPeers { values, .. },
                ..
            } => {
                assert_eq!(values.len(), 1);
                // implied_port means the UDP source port is used
                assert_eq!(values[0].addr.port(), mock_port);
            }
            other => panic!("expected get_peers with values, got {:?}", other),
        }

        cancel.cancel();
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0005_transaction() {
        use serde_json::json;
        let socket = UdpSocket::bind(localhost(0)).await.unwrap();
        let (mut node, _handle) = DhtNode::with_socket(socket, CancellationToken::new()).unwrap();
        let remote = UdpSocket::bind(localhost(0)).await.unwrap();
        let addr = remote.local_addr().unwrap();
        let other = localhost(if addr.port() == 5001 { 5002 } else { 5001 });
        let expected = NodeId::from([0x35; 20]);
        node.send_query(
            QueryKind::FindNode {
                want: Want::default(),
                id: node.own_id,
                target: node.own_id,
            },
            addr,
            Some(expected),
            None,
        )
        .await;
        let (tid, _) = recv_query(&remote).await;
        let observe = |node: &DhtNode| {
            json!({
                "pending":node.pending_queries.contains_key(&tid),
                "verified":!node.routing_table.referrals(&expected).is_empty(),
            })
        };
        let mut trace = vec![json!({"state":observe(&node)})];
        // Deliver every mismatch before the only matching response, then replay it.
        for bits in (0..16).chain([15]) {
            let args = [1, 2, 4, 8].map(|mask| bits & mask != 0);
            let transaction = if args[0] {
                tid.clone()
            } else {
                TransactionId(vec![0x7f])
            };
            let source = if args[1] { addr } else { other };
            let id = if args[2] {
                expected
            } else {
                NodeId::from([0xd3; 20])
            };
            let response = if args[3] {
                ResponseKind::FindNode {
                    id,
                    nodes: Referrals::v4(vec![]),
                }
            } else {
                ResponseKind::Ping { id }
            };
            node.handle_response(transaction, response, source, None)
                .await;
            trace.push(json!({"action":"receive","args":args,"state":observe(&node)}));
        }
        crate::bep::conformance::trace_model("bep_0005_transaction", 5, trace);
    }

    #[tokio::test]
    async fn stream_peers_yields_immediately_before_convergence_and_aborts_on_drop() {
        let cancel = CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        let handle = DhtNode::start("127.0.0.1:0".parse().unwrap(), cancel.clone())
            .await
            .unwrap();

        let fast = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let fast_addr = fast.local_addr().unwrap();
        let silent_addr = silent.local_addr().unwrap();
        let expected_peer: SocketAddr = "127.0.0.1:41111".parse().unwrap();
        let hash = [0x42; 20];
        let fast_id = NodeId::from([0x11; 20]);
        let silent_id = NodeId::from([0x22; 20]);

        let wait_task = {
            let h = handle.clone();
            tokio::spawn(async move { h.wait_for_bootstrap().await })
        };

        // Fast responder answers ping/find_node and returns a peer + referral to a silent node.
        let responder = tokio::spawn(async move {
            let mut buf = [0u8; 1500];
            loop {
                let Ok((n, src)) = fast.recv_from(&mut buf).await else {
                    break;
                };
                let Ok(KrpcMessage::Query {
                    transaction_id,
                    query,
                }) = KrpcMessage::decode(&buf[..n])
                else {
                    continue;
                };
                let response = match query {
                    QueryKind::Ping { .. } => ResponseKind::Ping { id: fast_id },
                    QueryKind::FindNode { .. } => ResponseKind::FindNode {
                        id: fast_id,
                        nodes: Referrals::v4(vec![crate::bep::bep_0005::rpc::CompactNodeInfo {
                            id: silent_id,
                            addr: silent_addr,
                        }]),
                    },
                    QueryKind::GetPeers { .. } => ResponseKind::GetPeers {
                        id: fast_id,
                        token: vec![1, 2],
                        nodes: Referrals::v4(vec![crate::bep::bep_0005::rpc::CompactNodeInfo {
                            id: silent_id,
                            addr: silent_addr,
                        }]),
                        values: vec![CompactPeerInfo {
                            addr: expected_peer,
                        }],
                        filters: None,
                    },
                    _ => continue,
                };
                let encoded = KrpcMessage::Response {
                    transaction_id,
                    response,
                }
                .encode()
                .unwrap();
                let _ = fast.send_to(&encoded, src).await;
            }
        });

        handle.ping(fast_addr).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), wait_task)
                .await
                .unwrap()
                .unwrap(),
            "wait_for_bootstrap must wake immediately when first contact replies"
        );
        assert!(handle.has_bootstrap_contacts());

        // Stream peers: must deliver expected_peer well before the 5s timeout of `silent`.
        let mut rx = handle.stream_peers(hash);
        let got = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("peer should arrive immediately without waiting for silent node timeout");
        assert_eq!(got, Some(expected_peer));

        // Dropping receiver cancels the lookup and retires pending transactions
        // before the 5s transaction timeout can trigger NodeFailed.
        drop(rx);
        responder.abort();
    }

    #[tokio::test]
    async fn stream_peers_drop_retires_pending_queries_without_node_failed() {
        let cancel = CancellationToken::new();
        let socket = Datagrams::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let (mut node, _handle) = DhtNode::with_socket(socket, cancel).unwrap();
        let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let silent_addr = silent.local_addr().unwrap();
        let silent_id = NodeId::from([0x33; 20]);
        node.routing_table.apply(RoutingEvent::NodeResponded {
            id: silent_id,
            addr: silent_addr,
        });

        let (peers_tx, peers_rx) = mpsc::channel(8);
        node.handle_command(DhtCommand::StreamPeers {
            info_hash: [0x99; 20],
            options: PeerQuery::discovery(false),
            peers_tx,
        })
        .await;
        assert_eq!(node.active_lookups.len(), 1);
        assert_eq!(node.pending_queries.len(), 1);

        // Drop the receiver and run the 1s cleanup tick before the 5s query timeout.
        drop(peers_rx);
        node.cleanup_transactions().await;
        assert!(node.active_lookups.is_empty(), "lookup must be retired");
        assert!(
            node.pending_queries.is_empty(),
            "pending queries for cancelled stream must be retired immediately"
        );
        // Routing table must still contain the node unharmed (no NodeFailed).
        assert!(
            !node.routing_table.referrals(&silent_id).is_empty(),
            "cancelled lookup must not penalize silent node"
        );
    }
}

#[cfg(test)]
mod scrapes;

#[cfg(test)]
mod scrape_routes;
