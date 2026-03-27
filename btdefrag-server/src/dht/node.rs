// BEP 5 DHT node — async task coordinating KRPC over UDP.
//
// Manages routing table, token generation, peer store, transaction tracking,
// and iterative lookups. Runs as a tokio task with a command channel.

use crate::dht::lookup::{IterativeLookup, LookupAction, LookupEvent};
use crate::dht::routing::{RoutingAction, RoutingEvent, RoutingTable, K};
use crate::dht::rpc::{
    CompactNodeInfo, CompactPeerInfo, KrpcMessage, QueryKind, ResponseKind, TransactionId,
    ERR_METHOD_UNKNOWN, ERR_PROTOCOL,
};
use crate::protocol::node_id::NodeId;
use anyhow::Result;
use log::{debug, info, warn};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::net::SocketAddrV4;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

/// Maximum UDP datagram size for KRPC.
const MAX_PACKET_SIZE: usize = 1500;

/// Concurrency parameter for iterative lookups.
const ALPHA: usize = 3;

/// Transaction timeout.
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(5);

/// Token secret rotation interval.
const TOKEN_ROTATE_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Peer store entry TTL.
const PEER_TTL: Duration = Duration::from_secs(30 * 60);

/// Bucket refresh interval.
const REFRESH_INTERVAL: Duration = Duration::from_secs(15 * 60);

/// Commands sent to the DHT node task.
pub enum DhtCommand {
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
}

impl DhtHandle {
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

/// Token manager for announce_peer validation.
struct TokenManager {
    current_secret: [u8; 16],
    previous_secret: [u8; 16],
    last_rotation: Instant,
}

impl TokenManager {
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
        hasher.update(addr.port().to_be_bytes());
        hasher.finalize().to_vec()
    }

    fn maybe_rotate(&mut self) {
        if self.last_rotation.elapsed() > TOKEN_ROTATE_INTERVAL {
            self.previous_secret = self.current_secret;
            rand::Rng::fill(&mut rand::rng(), &mut self.current_secret);
            self.last_rotation = Instant::now();
        }
    }
}

/// Pending outbound query.
struct PendingQuery {
    node_id: Option<NodeId>,
    addr: SocketAddrV4,
    sent_at: Instant,
    kind: PendingQueryKind,
}

enum PendingQueryKind {
    Ping,
    FindNode {
        target: NodeId,
    },
    GetPeers {
        info_hash: [u8; 20],
    },
    AnnouncePeer,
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
        reply: Option<oneshot::Sender<Vec<SocketAddrV4>>>,
    },
    FindNode,
    Announce {
        info_hash: [u8; 20],
        port: u16,
    },
}

/// The DHT node task.
pub struct DhtNode {
    own_id: NodeId,
    routing_table: RoutingTable,
    token_manager: TokenManager,
    peer_store: HashMap<[u8; 20], Vec<StoredPeer>>,
    pending_queries: HashMap<Vec<u8>, PendingQuery>,
    next_transaction_id: AtomicU16,
    next_lookup_id: u64,
    active_lookups: HashMap<LookupId, ActiveLookup>,
    /// Maps transaction ID → lookup ID for in-flight lookup queries.
    tid_to_lookup: HashMap<Vec<u8>, LookupId>,
    socket: UdpSocket,
    command_rx: mpsc::Receiver<DhtCommand>,
    cancel: CancellationToken,
}

impl DhtNode {
    /// Start a new DHT node. Returns a handle for sending commands.
    pub async fn start(
        bind_addr: SocketAddrV4,
        cancel: CancellationToken,
    ) -> Result<DhtHandle> {
        let socket = UdpSocket::bind(bind_addr).await?;
        let own_id = NodeId::generate();
        let (tx, rx) = mpsc::channel(256);

        let node = Self {
            own_id,
            routing_table: RoutingTable::new(own_id),
            token_manager: TokenManager::new(),
            peer_store: HashMap::new(),
            pending_queries: HashMap::new(),
            next_transaction_id: AtomicU16::new(0),
            next_lookup_id: 0,
            active_lookups: HashMap::new(),
            tid_to_lookup: HashMap::new(),
            socket,
            command_rx: rx,
            cancel,
        };

        tokio::spawn(node.run());

        Ok(DhtHandle { tx })
    }

    /// Start with a pre-bound socket (for testing).
    #[cfg(test)]
    async fn start_with_socket(
        socket: UdpSocket,
        cancel: CancellationToken,
    ) -> Result<(DhtHandle, NodeId)> {
        let own_id = NodeId::generate();
        let (tx, rx) = mpsc::channel(256);

        let node = Self {
            own_id,
            routing_table: RoutingTable::new(own_id),
            token_manager: TokenManager::new(),
            peer_store: HashMap::new(),
            pending_queries: HashMap::new(),
            next_transaction_id: AtomicU16::new(0),
            next_lookup_id: 0,
            active_lookups: HashMap::new(),
            tid_to_lookup: HashMap::new(),
            socket,
            command_rx: rx,
            cancel,
        };

        tokio::spawn(node.run());

        Ok((DhtHandle { tx }, own_id))
    }

    fn next_tid(&self) -> TransactionId {
        let id = self.next_transaction_id.fetch_add(1, Ordering::Relaxed);
        TransactionId(id.to_be_bytes().to_vec())
    }

    async fn send_krpc(&self, msg: &KrpcMessage, addr: SocketAddrV4) {
        match msg.encode() {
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
        remote_id: Option<NodeId>,
    ) {
        let tid = self.next_tid();
        let kind = match &query {
            QueryKind::Ping { .. } => PendingQueryKind::Ping,
            QueryKind::FindNode { target, .. } => PendingQueryKind::FindNode { target: *target },
            QueryKind::GetPeers { info_hash, .. } => PendingQueryKind::GetPeers {
                info_hash: *info_hash,
            },
            QueryKind::AnnouncePeer { .. } => PendingQueryKind::AnnouncePeer,
            QueryKind::Unknown { .. } => return, // never send unknown queries
        };

        self.pending_queries.insert(
            tid.0.clone(),
            PendingQuery {
                node_id: remote_id,
                addr,
                sent_at: Instant::now(),
                kind,
            },
        );

        let msg = KrpcMessage::Query {
            transaction_id: tid,
            query,
        };
        self.send_krpc(&msg, addr).await;
    }

    async fn send_ping(&mut self, addr: SocketAddrV4) {
        self.send_query(QueryKind::Ping { id: self.own_id }, addr, None)
            .await;
    }

    async fn send_find_node(&mut self, target: NodeId, addr: SocketAddrV4) {
        self.send_query(
            QueryKind::FindNode {
                id: self.own_id,
                target,
            },
            addr,
            None,
        )
        .await;
    }

    async fn send_find_node_to(
        &mut self,
        target: NodeId,
        addr: SocketAddrV4,
        remote_id: NodeId,
    ) {
        self.send_query(
            QueryKind::FindNode {
                id: self.own_id,
                target,
            },
            addr,
            Some(remote_id),
        )
        .await;
    }

    async fn send_get_peers_to(
        &mut self,
        info_hash: [u8; 20],
        addr: SocketAddrV4,
        remote_id: NodeId,
    ) {
        self.send_query(
            QueryKind::GetPeers {
                id: self.own_id,
                info_hash,
            },
            addr,
            Some(remote_id),
        )
        .await;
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
                implied_port: true, // use UDP source port
            },
            addr,
            Some(remote_id),
        )
        .await;
    }

    async fn run(mut self) {
        let mut buf = vec![0u8; MAX_PACKET_SIZE];
        let mut refresh_timer = tokio::time::interval(REFRESH_INTERVAL);
        let mut cleanup_timer = tokio::time::interval(Duration::from_secs(60));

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
                            if let Ok(addr) = to_v4(addr) {
                                self.handle_incoming(&buf[..len], addr).await;
                            }
                        }
                        Err(e) => {
                            warn!("DHT recv error: {}", e);
                        }
                    }
                }
                Some(cmd) = self.command_rx.recv() => {
                    self.handle_command(cmd).await;
                }
                _ = refresh_timer.tick() => {
                    self.refresh_stale_buckets().await;
                }
                _ = cleanup_timer.tick() => {
                    self.token_manager.maybe_rotate();
                    self.cleanup_peers();
                    self.cleanup_transactions().await;
                }
            }
        }
    }

    async fn handle_incoming(&mut self, data: &[u8], addr: SocketAddrV4) {
        let msg = match KrpcMessage::decode(data) {
            Ok(m) => m,
            Err(e) => {
                debug!("invalid KRPC from {}: {}", addr, e);
                return;
            }
        };

        match msg {
            KrpcMessage::Query {
                transaction_id,
                query,
            } => {
                self.handle_query(transaction_id, query, addr).await;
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
                // Treat as a failed response for routing purposes
                if let Some(pending) = self.pending_queries.remove(&transaction_id.0) {
                    // We don't have the node ID from the error, but we stored the addr
                    debug!("error response for pending query to {}", pending.addr);
                }
            }
        }
    }

    async fn handle_query(
        &mut self,
        tid: TransactionId,
        query: QueryKind,
        addr: SocketAddrV4,
    ) {
        // Handle unknown methods with ERR_METHOD_UNKNOWN
        if let QueryKind::Unknown { method } = &query {
            let error = KrpcMessage::Error {
                transaction_id: tid,
                code: ERR_METHOD_UNKNOWN,
                message: format!("Method Unknown: {}", method),
            };
            self.send_krpc(&error, addr).await;
            return;
        }

        // Update routing table with the querying node
        if let Some(&sender_id) = query.sender_id() {
            let actions = self.routing_table.apply(RoutingEvent::NodeResponded {
                id: sender_id,
                addr,
            });
            self.execute_routing_actions(actions).await;
        }

        let response = match query {
            QueryKind::Ping { .. } => ResponseKind::Ping { id: self.own_id },
            QueryKind::FindNode { target, .. } => {
                let closest = self.routing_table.closest_nodes(&target, K);
                let nodes = closest
                    .into_iter()
                    .map(|n| CompactNodeInfo {
                        id: n.id,
                        addr: n.addr,
                    })
                    .collect();
                ResponseKind::FindNode {
                    id: self.own_id,
                    nodes,
                }
            }
            QueryKind::GetPeers { info_hash, .. } => {
                let token = self.token_manager.generate_token(&addr);
                if let Some(peers) = self.peer_store.get(&info_hash) {
                    let values = peers
                        .iter()
                        .map(|p| CompactPeerInfo { addr: p.addr })
                        .collect();
                    ResponseKind::GetPeersValues {
                        id: self.own_id,
                        token,
                        values,
                    }
                } else {
                    let closest = self
                        .routing_table
                        .closest_nodes(&NodeId::from(info_hash), K);
                    let nodes = closest
                        .into_iter()
                        .map(|n| CompactNodeInfo {
                            id: n.id,
                            addr: n.addr,
                        })
                        .collect();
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
                if !self.token_manager.validate_token(&token, &addr) {
                    let error = KrpcMessage::Error {
                        transaction_id: tid,
                        code: ERR_PROTOCOL,
                        message: "Invalid token".to_string(),
                    };
                    self.send_krpc(&error, addr).await;
                    return;
                }

                let peer_addr = if implied_port {
                    addr
                } else {
                    SocketAddrV4::new(*addr.ip(), port)
                };

                self.store_peer(info_hash, peer_addr);
                ResponseKind::AnnouncePeer { id: self.own_id }
            }
            QueryKind::Unknown { .. } => {
                // Already handled above, should be unreachable
                return;
            }
        };

        let msg = KrpcMessage::Response {
            transaction_id: tid,
            response,
        };
        self.send_krpc(&msg, addr).await;
    }

    async fn handle_response(
        &mut self,
        tid: TransactionId,
        response: ResponseKind,
        addr: SocketAddrV4,
    ) {
        let pending = match self.pending_queries.remove(&tid.0) {
            Some(p) => p,
            None => {
                debug!("unexpected response from {} (tid={:?})", addr, tid.0);
                return;
            }
        };

        // Update routing table
        let sender_id = *response.sender_id();
        let actions = self.routing_table.apply(RoutingEvent::NodeResponded {
            id: sender_id,
            addr,
        });
        self.execute_routing_actions(actions).await;

        // Check if this response belongs to an active lookup
        let lookup_id = self.tid_to_lookup.remove(&tid.0);

        // Extract data from response for routing table and lookup
        match &response {
            ResponseKind::FindNode { nodes, .. } => {
                // Add discovered nodes to routing table
                for node in nodes {
                    let actions = self.routing_table.apply(RoutingEvent::NodeResponded {
                        id: node.id,
                        addr: node.addr,
                    });
                    self.execute_routing_actions(actions).await;
                }

                // Feed to lookup if applicable
                if let Some(lid) = lookup_id {
                    let node_list: Vec<(NodeId, SocketAddrV4)> =
                        nodes.iter().map(|n| (n.id, n.addr)).collect();
                    self.advance_lookup(
                        lid,
                        LookupEvent::Response {
                            from_id: sender_id,
                            nodes: node_list,
                            peers: vec![],
                            token: None,
                        },
                    )
                    .await;
                }
            }
            ResponseKind::GetPeersNodes { nodes, token, .. } => {
                for node in nodes {
                    let actions = self.routing_table.apply(RoutingEvent::NodeResponded {
                        id: node.id,
                        addr: node.addr,
                    });
                    self.execute_routing_actions(actions).await;
                }

                if let Some(lid) = lookup_id {
                    let node_list: Vec<(NodeId, SocketAddrV4)> =
                        nodes.iter().map(|n| (n.id, n.addr)).collect();
                    self.advance_lookup(
                        lid,
                        LookupEvent::Response {
                            from_id: sender_id,
                            nodes: node_list,
                            peers: vec![],
                            token: Some(token.clone()),
                        },
                    )
                    .await;
                }
            }
            ResponseKind::GetPeersValues {
                values, token, ..
            } => {
                let peers: Vec<SocketAddrV4> = values.iter().map(|p| p.addr).collect();

                if let Some(lid) = lookup_id {
                    self.advance_lookup(
                        lid,
                        LookupEvent::Response {
                            from_id: sender_id,
                            nodes: vec![],
                            peers,
                            token: Some(token.clone()),
                        },
                    )
                    .await;
                }
            }
            ResponseKind::Ping { .. } | ResponseKind::AnnouncePeer { .. } => {
                // Nothing to feed to lookup
                let _ = pending;
            }
        }
    }

    async fn handle_command(&mut self, cmd: DhtCommand) {
        match cmd {
            DhtCommand::GetPeers { info_hash, reply } => {
                self.start_get_peers_lookup(info_hash, reply).await;
            }
            DhtCommand::Announce { info_hash, port } => {
                self.start_announce_lookup(info_hash, port).await;
            }
            DhtCommand::Ping { addr } => {
                self.send_ping(addr).await;
            }
            DhtCommand::AddBootstrapNode { addr } => {
                // Bootstrap: do find_node for our own ID to populate routing table
                self.send_find_node(self.own_id, addr).await;
            }
        }
    }

    /// Start an iterative get_peers lookup.
    async fn start_get_peers_lookup(
        &mut self,
        info_hash: [u8; 20],
        reply: oneshot::Sender<Vec<SocketAddrV4>>,
    ) {
        let target = NodeId::from(info_hash);
        let initial: Vec<(NodeId, SocketAddrV4)> = self
            .routing_table
            .closest_nodes(&target, K)
            .into_iter()
            .map(|n| (n.id, n.addr))
            .collect();

        if initial.is_empty() {
            // No nodes known — return local peers only
            let mut peers = Vec::new();
            if let Some(stored) = self.peer_store.get(&info_hash) {
                for p in stored {
                    peers.push(p.addr);
                }
            }
            let _ = reply.send(peers);
            return;
        }

        let mut lookup = IterativeLookup::new(target, initial);
        let actions = lookup.start();

        let lid = self.next_lookup_id;
        self.next_lookup_id += 1;

        self.active_lookups.insert(
            lid,
            ActiveLookup {
                lookup,
                kind: ActiveLookupKind::GetPeers {
                    info_hash,
                    reply: Some(reply),
                },
            },
        );

        self.execute_lookup_actions(lid, &actions, Some(info_hash))
            .await;
    }

    /// Start an iterative announce (get_peers first to collect tokens, then announce_peer).
    async fn start_announce_lookup(&mut self, info_hash: [u8; 20], port: u16) {
        let target = NodeId::from(info_hash);
        let initial: Vec<(NodeId, SocketAddrV4)> = self
            .routing_table
            .closest_nodes(&target, K)
            .into_iter()
            .map(|n| (n.id, n.addr))
            .collect();

        if initial.is_empty() {
            debug!(
                "announce for {} skipped: no nodes in routing table",
                hex::encode(info_hash)
            );
            return;
        }

        let mut lookup = IterativeLookup::new(target, initial);
        let actions = lookup.start();

        let lid = self.next_lookup_id;
        self.next_lookup_id += 1;

        self.active_lookups.insert(
            lid,
            ActiveLookup {
                lookup,
                kind: ActiveLookupKind::Announce { info_hash, port },
            },
        );

        self.execute_lookup_actions(lid, &actions, Some(info_hash))
            .await;
    }

    /// Advance a lookup with an event, execute resulting actions, and finalize if converged.
    async fn advance_lookup(&mut self, lid: LookupId, event: LookupEvent) {
        let actions = {
            let active = match self.active_lookups.get_mut(&lid) {
                Some(a) => a,
                None => return,
            };
            active.lookup.apply(event)
        };

        let info_hash = match self.active_lookups.get(&lid) {
            Some(a) => match &a.kind {
                ActiveLookupKind::GetPeers { info_hash, .. } => Some(*info_hash),
                ActiveLookupKind::Announce { info_hash, .. } => Some(*info_hash),
                ActiveLookupKind::FindNode => None,
            },
            None => return,
        };

        self.execute_lookup_actions(lid, &actions, info_hash).await;

        // Check for convergence
        let converged = self
            .active_lookups
            .get(&lid)
            .map(|a| a.lookup.is_converged())
            .unwrap_or(false);

        if converged {
            self.finalize_lookup(lid).await;
        }
    }

    /// Execute lookup actions (send queries and track their TIDs).
    async fn execute_lookup_actions(
        &mut self,
        lid: LookupId,
        actions: &[LookupAction],
        info_hash: Option<[u8; 20]>,
    ) {
        for action in actions {
            let LookupAction::SendQuery { id, addr } = action;
            let tid = self.next_tid();

            // Determine query type based on lookup kind
            let query = if let Some(ih) = info_hash {
                QueryKind::GetPeers {
                    id: self.own_id,
                    info_hash: ih,
                }
            } else {
                QueryKind::FindNode {
                    id: self.own_id,
                    target: *self
                        .active_lookups
                        .get(&lid)
                        .map(|a| a.lookup.target())
                        .unwrap_or(&self.own_id),
                }
            };

            self.pending_queries.insert(
                tid.0.clone(),
                PendingQuery {
                    node_id: Some(*id),
                    addr: *addr,
                    sent_at: Instant::now(),
                    kind: match &query {
                        QueryKind::GetPeers { info_hash, .. } => PendingQueryKind::GetPeers {
                            info_hash: *info_hash,
                        },
                        QueryKind::FindNode { target, .. } => {
                            PendingQueryKind::FindNode { target: *target }
                        }
                        _ => PendingQueryKind::Ping,
                    },
                },
            );

            self.tid_to_lookup.insert(tid.0.clone(), lid);

            let msg = KrpcMessage::Query {
                transaction_id: tid,
                query,
            };
            self.send_krpc(&msg, *addr).await;
        }
    }

    /// Finalize a converged lookup.
    async fn finalize_lookup(&mut self, lid: LookupId) {
        let active = match self.active_lookups.remove(&lid) {
            Some(a) => a,
            None => return,
        };

        // Clean up TID mappings
        self.tid_to_lookup.retain(|_, l| *l != lid);

        match active.kind {
            ActiveLookupKind::GetPeers {
                info_hash,
                reply: Some(reply),
                ..
            } => {
                let mut peers: Vec<SocketAddrV4> =
                    active.lookup.collected_peers().to_vec();

                // Also include locally stored peers
                if let Some(stored) = self.peer_store.get(&info_hash) {
                    for p in stored {
                        if !peers.contains(&p.addr) {
                            peers.push(p.addr);
                        }
                    }
                }

                let _ = reply.send(peers);
            }
            ActiveLookupKind::Announce { info_hash, port } => {
                // Send announce_peer to nodes that gave us tokens
                let tokens = active.lookup.tokens().clone();
                for (node_id, (addr, token)) in tokens {
                    self.send_announce_peer_to(info_hash, port, token, addr, node_id)
                        .await;
                }

                // Also announce to K closest that responded (even without tokens, try)
                debug!(
                    "announce for {} on port {} completed (tokens from {} nodes)",
                    hex::encode(info_hash),
                    port,
                    active.lookup.tokens().len()
                );
            }
            ActiveLookupKind::FindNode => {
                // Nothing to finalize
            }
            ActiveLookupKind::GetPeers { reply: None, .. } => {}
        }
    }

    async fn refresh_stale_buckets(&mut self) {
        let stale = self
            .routing_table
            .buckets_needing_refresh(REFRESH_INTERVAL);

        for bucket_idx in stale.iter().take(3) {
            // Generate a random target in this bucket's range per BEP 5
            let target = self.routing_table.random_id_in_bucket(*bucket_idx);
            let closest = self.routing_table.closest_nodes(&target, ALPHA);
            for node in closest {
                self.send_find_node_to(target, node.addr, node.id).await;
            }
        }
    }

    async fn execute_routing_actions(&mut self, actions: Vec<RoutingAction>) {
        for action in actions {
            match action {
                RoutingAction::PingNode { addr, .. } => {
                    self.send_ping(addr).await;
                }
            }
        }
    }

    fn store_peer(&mut self, info_hash: [u8; 20], addr: SocketAddrV4) {
        let peers = self.peer_store.entry(info_hash).or_default();
        // Remove existing entry for same addr
        peers.retain(|p| p.addr != addr);
        peers.push(StoredPeer {
            addr,
            added: Instant::now(),
        });
    }

    fn cleanup_peers(&mut self) {
        let now = Instant::now();
        self.peer_store.retain(|_, peers| {
            peers.retain(|p| now.duration_since(p.added) < PEER_TTL);
            !peers.is_empty()
        });
    }

    async fn cleanup_transactions(&mut self) {
        let now = Instant::now();
        let timed_out: Vec<Vec<u8>> = self
            .pending_queries
            .iter()
            .filter(|(_, q)| now.duration_since(q.sent_at) > TRANSACTION_TIMEOUT)
            .map(|(tid, _)| tid.clone())
            .collect();

        for tid in timed_out {
            if let Some(pending) = self.pending_queries.remove(&tid) {
                // Emit NodeFailed so routing table can track unreliable nodes
                if let Some(node_id) = pending.node_id {
                    let actions = self
                        .routing_table
                        .apply(RoutingEvent::NodeFailed { id: node_id });
                    self.execute_routing_actions(actions).await;

                    // Feed timeout to active lookup if applicable
                    if let Some(lid) = self.tid_to_lookup.remove(&tid) {
                        self.advance_lookup(lid, LookupEvent::Timeout { node_id })
                            .await;
                    }
                }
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
    use std::net::Ipv4Addr;

    fn localhost(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), port)
    }

    // -- Token manager tests --

    #[test]
    fn token_validates_current() {
        let tm = TokenManager::new();
        let addr = localhost(6881);
        let token = tm.generate_token(&addr);
        assert!(tm.validate_token(&token, &addr));
    }

    #[test]
    fn token_rejects_wrong_addr() {
        let tm = TokenManager::new();
        let addr1 = localhost(6881);
        let addr2 = localhost(6882);
        let token = tm.generate_token(&addr1);
        assert!(!tm.validate_token(&token, &addr2));
    }

    #[test]
    fn token_validates_previous_secret() {
        let current = [0x01; 16];
        let previous = [0x02; 16];
        let tm = TokenManager::new_with_secrets(current, previous);
        let addr = localhost(6881);

        // Token from previous secret should also validate
        let old_token = tm.make_token(&previous, &addr);
        assert!(tm.validate_token(&old_token, &addr));
    }

    #[test]
    fn token_rejects_random_bytes() {
        let tm = TokenManager::new();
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
                response: ResponseKind::FindNode { id, .. },
                ..
            } => {
                assert_eq!(id, dht_id);
                // The mock peer itself was added to the routing table when
                // the query was processed, so nodes may not be empty.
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
        mock.send_to(&gp.encode().unwrap(), dht_addr)
            .await
            .unwrap();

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
        let peers = handle.get_peers([0xDD; 20]).await.unwrap();
        assert!(peers.is_empty());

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
        d.insert(
            b"a".to_vec(),
            serde_bencode::value::Value::Dict(args),
        );
        let data =
            serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(d)).unwrap();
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
        mock.send_to(&gp.encode().unwrap(), dht_addr)
            .await
            .unwrap();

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
}
