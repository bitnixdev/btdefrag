// BEP 5 DHT node — async task coordinating KRPC over UDP.
//
// Manages routing table, token generation, peer store, transaction tracking,
// and iterative lookups. Runs as a tokio task with a command channel.

use crate::bep::bep_0003::messages::PeerMessage;
use crate::bep::bep_0005::BootstrapNodes;
use crate::bep::bep_0005::lookup::{IterativeLookup, LookupAction, LookupEvent};
use crate::bep::bep_0005::node_id::NodeId;
use crate::bep::bep_0005::routing::{K, RoutingAction, RoutingEvent, RoutingTable};
use crate::bep::bep_0005::rpc::{
    CompactPeerInfo, ERR_METHOD_UNKNOWN, ERR_PROTOCOL, KrpcMessage, QueryKind, ResponseKind,
    TransactionId,
};
use crate::protocol::datagram::Datagrams;
use anyhow::Result;
use log::{debug, info, warn};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::net::SocketAddrV4;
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
    BootstrapContacts {
        reply: oneshot::Sender<BootstrapNodes>,
    },
    GetPeers {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Vec<SocketAddrV4>>,
    },
    Announce {
        info_hash: [u8; 20],
        port: u16,
    },
    Ping {
        addr: SocketAddrV4,
    },
    AddBootstrapNode {
        addr: SocketAddrV4,
    },
}

/// Handle for sending commands to the DHT node.
#[derive(Clone)]
pub struct DhtHandle {
    tx: mpsc::Sender<DhtCommand>,
    port: u16,
}

impl DhtHandle {
    /// The peer wire advertises our bound UDP port, including when binding port 0.
    pub fn port_message(&self) -> PeerMessage {
        PeerMessage::Port { port: self.port }
    }

    /// Restart contacts must be probed again before the routing table trusts them.
    pub async fn bootstrap_contacts(&self) -> Result<BootstrapNodes> {
        let (reply, contacts) = oneshot::channel();
        self.tx
            .send(DhtCommand::BootstrapContacts { reply })
            .await
            .map_err(|_| anyhow::anyhow!("DHT node shut down"))?;
        Ok(contacts.await?)
    }

    pub async fn get_peers(&self, info_hash: [u8; 20]) -> Result<Vec<SocketAddrV4>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(DhtCommand::GetPeers {
                info_hash,
                reply: reply_tx,
            })
            .await
            .map_err(|_| anyhow::anyhow!("DHT node shut down"))?;
        reply_rx
            .await
            .map_err(|_| anyhow::anyhow!("DHT node dropped reply"))
    }

    pub async fn announce(&self, info_hash: [u8; 20], port: u16) -> Result<()> {
        anyhow::ensure!(port != 0, "invalid peer listen port");
        self.tx
            .send(DhtCommand::Announce { info_hash, port })
            .await
            .map_err(|_| anyhow::anyhow!("DHT node shut down"))
    }

    pub async fn ping(&self, addr: SocketAddrV4) -> Result<()> {
        self.tx
            .send(DhtCommand::Ping { addr })
            .await
            .map_err(|_| anyhow::anyhow!("DHT node shut down"))
    }

    pub async fn add_bootstrap_node(&self, addr: SocketAddrV4) -> Result<()> {
        self.tx
            .send(DhtCommand::AddBootstrapNode { addr })
            .await
            .map_err(|_| anyhow::anyhow!("DHT node shut down"))
    }
}

/// Stored peer entry with timestamp.
struct StoredPeer {
    addr: SocketAddrV4,
    added: Instant,
}

/// Bound a single sender, a single swarm and the actor as a whole. A valid
/// token permits multiple ports behind a NAT, but cannot reserve every slot.
#[derive(Default)]
struct PeerStore {
    swarms: HashMap<[u8; 20], Vec<StoredPeer>>,
    oldest: std::collections::VecDeque<[u8; 20]>,
}

impl PeerStore {
    const MAX_SWARMS: usize = 2048;
    const PER_SWARM: usize = 128;
    const PER_IP: usize = 8;

    fn announce(&mut self, hash: [u8; 20], addr: SocketAddrV4) {
        if !self.swarms.contains_key(&hash) {
            if self.oldest.len() >= Self::MAX_SWARMS
                && let Some(first) = self.oldest.pop_front()
            {
                self.swarms.remove(&first);
            }
            self.oldest.push_back(hash);
        }
        let peers = self.swarms.entry(hash).or_default();
        peers.retain(|peer| peer.addr != addr);
        let mut shared = peers
            .iter()
            .enumerate()
            .filter(|(_, peer)| peer.addr.ip() == addr.ip());
        if let Some((index, _)) = shared.next()
            && shared.count() + 1 >= Self::PER_IP
        {
            peers.remove(index);
        } else if peers.len() >= Self::PER_SWARM {
            peers.remove(0);
        }
        peers.push(StoredPeer {
            addr,
            added: Instant::now(),
        });
    }

    fn recent(&self, hash: &[u8; 20]) -> impl Iterator<Item = SocketAddrV4> + '_ {
        let now = Instant::now();
        self.swarms
            .get(hash)
            .into_iter()
            .flatten()
            .rev()
            .filter(move |p| now.duration_since(p.added) < PEER_TTL)
            .map(|p| p.addr)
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
struct AnnounceTokens {
    current_secret: [u8; 16],
    previous_secret: [u8; 16],
    last_rotation: Instant,
}

impl AnnounceTokens {
    fn new() -> Self {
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

    fn generate_token(&self, addr: &SocketAddrV4) -> Vec<u8> {
        self.make_token(&self.current_secret, addr)
    }

    fn validate_token(&self, token: &[u8], addr: &SocketAddrV4) -> bool {
        let current_token = self.make_token(&self.current_secret, addr);
        let previous_token = self.make_token(&self.previous_secret, addr);
        token == current_token.as_slice() || token == previous_token.as_slice()
    }

    fn make_token(&self, secret: &[u8; 16], addr: &SocketAddrV4) -> Vec<u8> {
        let mut hasher = Sha1::new();
        hasher.update(secret);
        hasher.update(addr.ip().octets());
        hasher.finalize().to_vec()
    }

    fn maybe_rotate(&mut self) {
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
    addr: SocketAddrV4,
    sent_at: Instant,
    query: QueryKind,
    lookup: Option<LookupId>,
}

impl PendingQuery {
    fn accepts(&self, addr: SocketAddrV4, response: &ResponseKind) -> bool {
        self.addr == addr
            && self.node_id.is_none_or(|id| id == *response.sender_id())
            && matches!(
                (&self.query, response),
                (
                    QueryKind::Ping { .. } | QueryKind::AnnouncePeer { .. },
                    ResponseKind::Ping { .. } | ResponseKind::AnnouncePeer { .. }
                ) | (QueryKind::FindNode { .. }, ResponseKind::FindNode { .. })
                    | (
                        QueryKind::GetPeers { .. },
                        ResponseKind::GetPeersNodes { .. } | ResponseKind::GetPeersValues { .. }
                    )
            )
    }
}

/// Unique identifier for an active lookup.
type LookupId = u64;

/// An active iterative lookup.
struct ActiveLookup {
    lookup: IterativeLookup,
    kind: ActiveLookupKind,
}

enum ActiveLookupKind {
    GetPeers {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Vec<SocketAddrV4>>,
    },
    FindNode {
        target: NodeId,
    },
    Announce {
        info_hash: [u8; 20],
        port: u16,
    },
}

impl ActiveLookupKind {
    fn target(&self) -> NodeId {
        match self {
            Self::GetPeers { info_hash, .. } | Self::Announce { info_hash, .. } => {
                NodeId::from(*info_hash)
            }
            Self::FindNode { target } => *target,
        }
    }

    fn query(&self, id: NodeId) -> QueryKind {
        match self {
            Self::GetPeers { info_hash, .. } | Self::Announce { info_hash, .. } => {
                QueryKind::GetPeers {
                    id,
                    info_hash: *info_hash,
                }
            }
            Self::FindNode { target } => QueryKind::FindNode {
                id,
                target: *target,
            },
        }
    }
}

/// The DHT node task.
pub struct DhtNode {
    own_id: NodeId,
    routing_table: RoutingTable,
    announce_tokens: AnnounceTokens,
    peer_store: PeerStore,
    pending_queries: HashMap<TransactionId, PendingQuery>,
    next_lookup_id: u64,
    active_lookups: HashMap<LookupId, ActiveLookup>,
    socket: Datagrams,
    command_rx: mpsc::Receiver<DhtCommand>,
    cancel: CancellationToken,
}

impl DhtNode {
    /// Start a new DHT node. Returns a handle for sending commands.
    pub async fn start(bind_addr: SocketAddrV4, cancel: CancellationToken) -> Result<DhtHandle> {
        let socket = UdpSocket::bind(bind_addr).await?;
        let (handle, _) = Self::start_with_socket(socket, cancel).await?;
        Ok(handle)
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
        let own_id = NodeId::generate();
        let (tx, rx) = mpsc::channel(256);
        let socket = socket.try_into().map_err(Into::into)?;
        let port = socket.port();
        let node = Self {
            own_id,
            routing_table: RoutingTable::new(own_id),
            announce_tokens: AnnounceTokens::new(),
            peer_store: PeerStore::default(),
            pending_queries: HashMap::new(),
            next_lookup_id: 0,
            active_lookups: HashMap::new(),
            socket,
            command_rx: rx,
            cancel,
        };
        Ok((node, DhtHandle { tx, port }))
    }

    fn next_tid(&self) -> TransactionId {
        loop {
            let tid = TransactionId(rand::random::<[u8; 4]>().to_vec());
            if !self.pending_queries.contains_key(&tid) {
                return tid;
            }
        }
    }

    async fn send_krpc(&self, msg: &KrpcMessage, addr: SocketAddrV4) {
        match msg.encode() {
            Ok(data) if data.len() > MAX_PACKET_SIZE => debug!("oversized KRPC response"),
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
        addr: SocketAddrV4,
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

    async fn send_ping(&mut self, addr: SocketAddrV4, id: Option<NodeId>) {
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
        port: u16,
        token: Vec<u8>,
        addr: SocketAddrV4,
        remote_id: NodeId,
    ) {
        self.send_query(
            QueryKind::AnnouncePeer {
                id: self.own_id,
                info_hash,
                port,
                token,
                implied_port: false, // The advertised TCP port can differ from the DHT port.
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
                            if len <= MAX_PACKET_SIZE && let Ok(addr) = to_v4(addr) {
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
                }
                _ = transaction_timer.tick() => self.cleanup_transactions().await,
            }
        }
    }

    async fn handle_incoming(&mut self, data: &[u8], addr: SocketAddrV4) {
        let msg = match KrpcMessage::decode(data) {
            Ok(m) => m,
            Err(e) => {
                if let Some(query) = e.downcast_ref::<super::rpc::MalformedQuery>() {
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
                let reply = self.answer(transaction_id, query, addr);
                self.send_krpc(&reply, addr).await;
            }
            KrpcMessage::Response {
                transaction_id,
                response,
            } => {
                self.handle_response(transaction_id, response, addr).await;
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
                    .is_some_and(|pending| pending.addr == addr)
                {
                    // A KRPC error completes the lookup step without supplying referrals.
                    self.fail_query(&transaction_id, false).await;
                }
            }
        }
    }

    fn answer(&mut self, tid: TransactionId, query: QueryKind, addr: SocketAddrV4) -> KrpcMessage {
        self.announce_tokens.maybe_rotate();
        if let Some(&id) = query.sender_id() {
            self.routing_table
                .apply(RoutingEvent::NodeQueried { id, addr });
        }
        let response = match query {
            QueryKind::Ping { .. } => ResponseKind::Ping { id: self.own_id },
            QueryKind::FindNode { target, .. } => {
                let nodes = self.routing_table.referrals(&target);
                ResponseKind::FindNode {
                    id: self.own_id,
                    nodes,
                }
            }
            QueryKind::GetPeers { info_hash, .. } => {
                let token = self.announce_tokens.generate_token(&addr);
                let values: Vec<_> = self
                    .peer_store
                    .recent(&info_hash)
                    .take(MAX_RETURNED_PEERS)
                    .map(|addr| CompactPeerInfo { addr })
                    .collect();
                if !values.is_empty() {
                    ResponseKind::GetPeersValues {
                        id: self.own_id,
                        token,
                        values,
                    }
                } else {
                    let nodes = self.routing_table.referrals(&NodeId::from(info_hash));
                    ResponseKind::GetPeersNodes {
                        id: self.own_id,
                        token,
                        nodes,
                    }
                }
            }
            QueryKind::AnnouncePeer {
                info_hash,
                port,
                token,
                implied_port,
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
                    SocketAddrV4::new(*addr.ip(), port)
                };

                self.peer_store.announce(info_hash, peer_addr);
                ResponseKind::AnnouncePeer { id: self.own_id }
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

    async fn handle_response(
        &mut self,
        tid: TransactionId,
        response: ResponseKind,
        addr: SocketAddrV4,
    ) {
        let Some(pending) = self.pending_queries.get(&tid) else {
            return;
        };
        let from_id = *response.sender_id();
        if !pending.accepts(addr, &response)
            || from_id == self.own_id
            || pending.sent_at.elapsed() >= TRANSACTION_TIMEOUT
        {
            return;
        }
        let lookup = pending.lookup;
        self.pending_queries.remove(&tid);
        let first_contact = self.routing_table.is_empty();
        let actions = self
            .routing_table
            .apply(RoutingEvent::NodeResponded { id: from_id, addr });
        self.execute_routing_actions(actions).await;

        // Referrals are candidates for a lookup. Only their own replies establish reachability.
        let (contacts, peers, token) = match response {
            ResponseKind::FindNode { nodes, .. } => (nodes, Vec::new(), None),
            ResponseKind::GetPeersNodes { nodes, token, .. } => (nodes, Vec::new(), Some(token)),
            ResponseKind::GetPeersValues { values, token, .. } => (
                Vec::new(),
                values.into_iter().map(|p| p.addr).collect(),
                Some(token),
            ),
            ResponseKind::Ping { .. } | ResponseKind::AnnouncePeer { .. } => {
                if first_contact {
                    self.start_lookup(ActiveLookupKind::FindNode {
                        target: self.own_id,
                    })
                    .await;
                }
                return;
            }
        };
        let nodes: Vec<_> = contacts
            .into_iter()
            .filter(|n| n.id != self.own_id && n.id != from_id && n.addr.port() != 0)
            .take(K)
            .map(|n| (n.id, n.addr))
            .collect();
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
            DhtCommand::BootstrapContacts { reply } => {
                let _ = reply.send(self.routing_table.bootstrap_contacts());
            }
            DhtCommand::GetPeers { info_hash, reply } => {
                self.start_lookup(ActiveLookupKind::GetPeers { info_hash, reply })
                    .await;
            }
            DhtCommand::Announce { info_hash, port } => {
                self.start_lookup(ActiveLookupKind::Announce { info_hash, port })
                    .await;
            }
            DhtCommand::Ping { addr } => self.send_ping(addr, None).await,
            DhtCommand::AddBootstrapNode { addr } => {
                self.send_query(
                    QueryKind::FindNode {
                        id: self.own_id,
                        target: self.own_id,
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

    async fn begin_lookup(&mut self, kind: ActiveLookupKind, initial: Vec<(NodeId, SocketAddrV4)>) {
        let mut lookup = IterativeLookup::new(kind.target(), initial);
        let actions = lookup.start();
        let lid = self.next_lookup_id;
        self.next_lookup_id += 1;
        self.active_lookups
            .insert(lid, ActiveLookup { kind, lookup });
        self.execute_lookup_actions(lid, actions).await;
    }

    async fn advance_lookup(&mut self, lid: LookupId, event: LookupEvent) {
        if let Some(active) = self.active_lookups.get_mut(&lid) {
            let actions = active.lookup.apply(event);
            self.execute_lookup_actions(lid, actions).await;
        }
    }

    async fn execute_lookup_actions(&mut self, lid: LookupId, actions: Vec<LookupAction>) {
        for LookupAction::SendQuery { id, addr } in actions {
            let query = self.active_lookups[&lid].kind.query(self.own_id);
            self.send_query(query, addr, Some(id), Some(lid)).await;
        }
        if !self.active_lookups[&lid].lookup.is_converged() {
            return;
        }
        let Some(ActiveLookup { kind, lookup }) = self.active_lookups.remove(&lid) else {
            return;
        };
        match kind {
            ActiveLookupKind::GetPeers { info_hash, reply } => {
                let mut peers = lookup.collected_peers().to_vec();
                for addr in self.peer_store.recent(&info_hash) {
                    if !peers.contains(&addr) {
                        peers.push(addr);
                    }
                }
                let _ = reply.send(peers);
            }
            ActiveLookupKind::Announce { info_hash, port } => {
                for (id, addr, token) in lookup.announcements() {
                    self.send_announce_peer_to(info_hash, port, token, addr, id)
                        .await;
                }
            }
            ActiveLookupKind::FindNode { .. } => {}
        }
    }

    async fn refresh_stale_buckets(&mut self) {
        for index in self.routing_table.buckets_needing_refresh(REFRESH_INTERVAL) {
            let target = self.routing_table.random_id_in_bucket(index);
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
        let timed_out: Vec<_> = self
            .pending_queries
            .iter()
            .filter(|(_, pending)| pending.sent_at.elapsed() >= TRANSACTION_TIMEOUT)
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
        if let Some(node_id) = pending.node_id {
            if timed_out {
                let actions = self.routing_table.apply(RoutingEvent::NodeFailed {
                    id: node_id,
                    addr: pending.addr,
                });
                self.execute_routing_actions(actions).await;
            }
            if let Some(lid) = pending.lookup {
                self.advance_lookup(lid, LookupEvent::Timeout { node_id })
                    .await;
            }
        }
    }
}

fn to_v4(addr: std::net::SocketAddr) -> Result<SocketAddrV4> {
    match addr {
        std::net::SocketAddr::V4(v4) => Ok(v4),
        std::net::SocketAddr::V6(_) => {
            anyhow::bail!("IPv6 not supported in DHT (see BEP 32)")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0005::rpc::CompactNodeInfo;
    use std::net::Ipv4Addr;

    fn localhost(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), port)
    }

    #[tokio::test(start_paused = true)]
    async fn announcements_are_bounded_and_refresh_only_the_announced_endpoint() {
        let mut store = PeerStore::default();
        let target = [0x71; 20];
        for port in 1..=1000 {
            store.announce(target, localhost(port));
        }
        assert_eq!(
            store.recent(&target).collect::<Vec<_>>(),
            (993..=1000).rev().map(localhost).collect::<Vec<_>>()
        );
        for last in 1..=254 {
            store.announce(
                target,
                SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, last), 6881),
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
                QueryKind::GetPeers { id, info_hash },
                localhost(4000),
            );
            let (token, values) = match reply {
                KrpcMessage::Response {
                    response: ResponseKind::GetPeersNodes { token, .. },
                    ..
                } => (token, vec![]),
                KrpcMessage::Response {
                    response: ResponseKind::GetPeersValues { token, values, .. },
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
                        SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 2), 5000)
                    } else {
                        localhost(5000)
                    };
                    let reply = node.answer(
                        tid.clone(),
                        QueryKind::AnnouncePeer {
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
        let addr = to_v4(remote.local_addr().unwrap()).unwrap();
        let other = localhost(if addr.port() == 5001 { 5002 } else { 5001 });
        let id = NodeId::from([0x77; 20]);
        node.routing_table
            .apply(RoutingEvent::NodeResponded { id, addr });
        let (reply, mut result) = oneshot::channel();
        node.handle_command(DhtCommand::GetPeers {
            info_hash: [0xcd; 20],
            reply,
        })
        .await;
        let (tid, query) = recv_query(&remote).await;
        assert!(matches!(query, QueryKind::GetPeers { .. }));
        let values = |id| ResponseKind::GetPeersValues {
            id,
            token: vec![0x44],
            values: vec![CompactPeerInfo {
                addr: localhost(6881),
            }],
        };
        node.handle_response(tid.clone(), values(id), other).await;
        node.handle_response(tid.clone(), values(NodeId::from([0x55; 20])), addr)
            .await;
        node.handle_response(tid.clone(), ResponseKind::Ping { id }, addr)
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
        let addr = to_v4(verified.local_addr()?)?;
        let other = to_v4(stale.local_addr()?)?;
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
        assert_eq!(handle.port_message(), PeerMessage::Port { port });
        let router = UdpSocket::bind(localhost(0)).await.unwrap();
        let remote = UdpSocket::bind(localhost(0)).await.unwrap();
        let bootstrap = to_v4(router.local_addr().unwrap()).unwrap();
        let addr = to_v4(remote.local_addr().unwrap()).unwrap();
        let id = NodeId::from([0x6a; 20]);
        let router_id = NodeId::from([0x55; 20]);
        node.handle_command(DhtCommand::AddBootstrapNode { addr: bootstrap })
            .await;
        let (tid, query) = recv_query(&router).await;
        assert!(
            matches!(query, QueryKind::FindNode { id, target } if id == target && id == node.own_id)
        );
        node.handle_response(
            tid,
            ResponseKind::FindNode {
                id: router_id,
                nodes: vec![CompactNodeInfo { id, addr }],
            },
            bootstrap,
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
        node.handle_response(tid, ResponseKind::FindNode { id, nodes: vec![] }, addr)
            .await;
        assert_eq!(
            node.routing_table.bootstrap_contacts().into_iter().count(),
            2
        );
        let info_hash = [0x31; 20];
        node.handle_command(DhtCommand::Announce {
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
                ResponseKind::GetPeersNodes {
                    id,
                    nodes: vec![],
                    token: vec![opaque],
                },
                addr,
            )
            .await;
        }
        for (socket, opaque) in [(&router, 0xaa), (&remote, 0xbb)] {
            let (_, query) = recv_query(socket).await;
            assert_eq!(
                query,
                QueryKind::AnnouncePeer {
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
        let other = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 2), 6881);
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
                assert!(nodes.is_empty(), "a query alone cannot prove reachability");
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
                response: ResponseKind::GetPeersNodes { id, token, .. },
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
                response: ResponseKind::GetPeersNodes { token, .. },
                ..
            } => token,
            other => panic!("expected get_peers response, got {:?}", other),
        };

        // Now announce with that token
        let announce = KrpcMessage::Query {
            transaction_id: TransactionId(b"a1".to_vec()),
            query: QueryKind::AnnouncePeer {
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
                response: ResponseKind::GetPeersValues { values, .. },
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
                response: ResponseKind::GetPeersNodes { token, .. },
                ..
            } => token,
            other => panic!("expected get_peers response, got {:?}", other),
        };

        // Announce with implied_port=true — port field should be ignored,
        // UDP source port (mock_port) should be used instead
        let announce = KrpcMessage::Query {
            transaction_id: TransactionId(b"t2".to_vec()),
            query: QueryKind::AnnouncePeer {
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
                response: ResponseKind::GetPeersValues { values, .. },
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
        let addr = to_v4(remote.local_addr().unwrap()).unwrap();
        let other = localhost(if addr.port() == 5001 { 5002 } else { 5001 });
        let expected = NodeId::from([0x35; 20]);
        node.send_query(
            QueryKind::FindNode {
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
                ResponseKind::FindNode { id, nodes: vec![] }
            } else {
                ResponseKind::Ping { id }
            };
            node.handle_response(transaction, response, source).await;
            trace.push(json!({"action":"receive","args":args,"state":observe(&node)}));
        }
        crate::bep::conformance::trace_model("bep_0005_transaction", 5, trace);
    }
}
