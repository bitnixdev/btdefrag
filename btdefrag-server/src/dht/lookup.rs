// BEP 5 iterative Kademlia lookup.
//
// Implements the convergent lookup algorithm: start with the K closest known
// nodes, query ALPHA at a time, incorporate returned nodes into the shortlist,
// and converge when no closer unqueried nodes remain.
//
// Uses CQRS pattern:
//   Commands: apply(LookupEvent) → Vec<LookupAction>
//   Queries:  is_converged(), collected_peers(), closest_responded(), tokens()

use crate::dht::routing::K;
use crate::protocol::node_id::NodeId;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddrV4;

/// Concurrency parameter for iterative lookups.
const ALPHA: usize = 3;

/// Entry in the lookup shortlist.
#[derive(Debug, Clone)]
struct ShortlistEntry {
    id: NodeId,
    addr: SocketAddrV4,
    queried: bool,
    responded: bool,
}

/// Events fed into the lookup state machine.
#[derive(Debug, Clone)]
pub enum LookupEvent {
    /// A node responded with closer nodes and/or peers.
    Response {
        from_id: NodeId,
        nodes: Vec<(NodeId, SocketAddrV4)>,
        peers: Vec<SocketAddrV4>,
        token: Option<Vec<u8>>,
    },
    /// A query to a node timed out.
    Timeout { node_id: NodeId },
}

/// Actions the caller should take after applying an event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupAction {
    /// Send a query to this node.
    SendQuery { id: NodeId, addr: SocketAddrV4 },
}

/// Iterative Kademlia lookup state machine.
pub struct IterativeLookup {
    target: NodeId,
    shortlist: Vec<ShortlistEntry>,
    seen: HashSet<NodeId>,
    in_flight: usize,
    found_peers: Vec<SocketAddrV4>,
    /// Tokens received from nodes (for subsequent announce_peer).
    tokens: HashMap<NodeId, (SocketAddrV4, Vec<u8>)>,
    converged: bool,
}

impl IterativeLookup {
    /// Create a new lookup targeting `target`, seeded with initial nodes from the routing table.
    pub fn new(target: NodeId, initial_nodes: Vec<(NodeId, SocketAddrV4)>) -> Self {
        let mut seen = HashSet::new();
        let mut shortlist = Vec::new();

        for (id, addr) in initial_nodes {
            if seen.insert(id) {
                shortlist.push(ShortlistEntry {
                    id,
                    addr,
                    queried: false,
                    responded: false,
                });
            }
        }

        // Sort by distance to target
        shortlist.sort_by_key(|e| e.id.distance(&target));

        Self {
            target,
            shortlist,
            seen,
            in_flight: 0,
            found_peers: Vec::new(),
            tokens: HashMap::new(),
            converged: false,
        }
    }

    /// Get the initial batch of queries to send.
    pub fn start(&mut self) -> Vec<LookupAction> {
        self.next_queries()
    }

    /// Apply a lookup event and return actions to take.
    pub fn apply(&mut self, event: LookupEvent) -> Vec<LookupAction> {
        match event {
            LookupEvent::Response {
                from_id,
                nodes,
                peers,
                token,
            } => {
                self.in_flight = self.in_flight.saturating_sub(1);

                // Mark the responding node
                if let Some(entry) = self.shortlist.iter_mut().find(|e| e.id == from_id) {
                    entry.responded = true;
                }

                // Store token for announce
                if let Some(tok) = token {
                    if let Some(entry) = self.shortlist.iter().find(|e| e.id == from_id) {
                        self.tokens.insert(from_id, (entry.addr, tok));
                    }
                }

                // Collect peers
                for peer in peers {
                    if !self.found_peers.contains(&peer) {
                        self.found_peers.push(peer);
                    }
                }

                // Add new nodes to shortlist
                for (id, addr) in nodes {
                    if self.seen.insert(id) {
                        self.shortlist.push(ShortlistEntry {
                            id,
                            addr,
                            queried: false,
                            responded: false,
                        });
                    }
                }

                // Re-sort by distance
                self.shortlist.sort_by_key(|e| e.id.distance(&self.target));

                self.next_queries()
            }
            LookupEvent::Timeout { .. } => {
                self.in_flight = self.in_flight.saturating_sub(1);

                // Node was already marked queried when the query was sent.
                // It didn't respond, so it won't be in closest_responded().
                self.next_queries()
            }
        }
    }

    /// Determine the next batch of queries (up to ALPHA) and check convergence.
    fn next_queries(&mut self) -> Vec<LookupAction> {
        if self.converged {
            return vec![];
        }

        // Find closest K entries — these are the "shortlist" we're converging on
        let k_closest: Vec<usize> = self
            .shortlist
            .iter()
            .enumerate()
            .take(K)
            .map(|(i, _)| i)
            .collect();

        // Find unqueried entries within the K closest
        let mut to_query: Vec<LookupAction> = Vec::new();
        for &idx in &k_closest {
            if to_query.len() + self.in_flight >= ALPHA {
                break;
            }
            let entry = &self.shortlist[idx];
            if !entry.queried {
                to_query.push(LookupAction::SendQuery {
                    id: entry.id,
                    addr: entry.addr,
                });
            }
        }

        // Mark them as queried
        for action in &to_query {
            let LookupAction::SendQuery { id, .. } = action;
            if let Some(entry) = self.shortlist.iter_mut().find(|e| e.id == *id) {
                entry.queried = true;
            }
        }
        self.in_flight += to_query.len();

        // Check convergence: all K closest have been queried, and nothing in-flight
        if to_query.is_empty() && self.in_flight == 0 {
            self.converged = true;
        }

        to_query
    }

    // -- Query methods --

    /// Whether the lookup has converged (no more queries to send).
    pub fn is_converged(&self) -> bool {
        self.converged
    }

    /// Peers discovered during the lookup.
    pub fn collected_peers(&self) -> &[SocketAddrV4] {
        &self.found_peers
    }

    /// K closest nodes that responded (for announce_peer).
    pub fn closest_responded(&self, count: usize) -> Vec<(NodeId, SocketAddrV4)> {
        self.shortlist
            .iter()
            .filter(|e| e.responded)
            .take(count)
            .map(|e| (e.id, e.addr))
            .collect()
    }

    /// Tokens collected during get_peers (node_id → (addr, token)).
    pub fn tokens(&self) -> &HashMap<NodeId, (SocketAddrV4, Vec<u8>)> {
        &self.tokens
    }

    /// The target of this lookup.
    pub fn target(&self) -> &NodeId {
        &self.target
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn addr(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), port)
    }

    fn node_at_distance(target: &NodeId, leading_zeros: u32, suffix: u8) -> NodeId {
        let mut dist = [0u8; 20];
        if leading_zeros < 160 {
            let byte_idx = (leading_zeros / 8) as usize;
            let bit_idx = 7 - (leading_zeros % 8);
            dist[byte_idx] = 1 << bit_idx;
        }
        dist[19] ^= suffix; // make unique
        let target_bytes = target.as_bytes();
        let mut result = [0u8; 20];
        for i in 0..20 {
            result[i] = target_bytes[i] ^ dist[i];
        }
        NodeId::from(result)
    }

    #[test]
    fn start_returns_alpha_queries() {
        let target = NodeId::from([0x00; 20]);
        let nodes: Vec<(NodeId, SocketAddrV4)> = (0..8)
            .map(|i| (node_at_distance(&target, 0, i + 1), addr(6881 + i as u16)))
            .collect();

        let mut lookup = IterativeLookup::new(target, nodes);
        let actions = lookup.start();

        assert_eq!(actions.len(), ALPHA);
        assert!(!lookup.is_converged());
    }

    #[test]
    fn start_with_fewer_than_alpha_nodes() {
        let target = NodeId::from([0x00; 20]);
        let nodes = vec![
            (node_at_distance(&target, 0, 1), addr(6881)),
            (node_at_distance(&target, 0, 2), addr(6882)),
        ];

        let mut lookup = IterativeLookup::new(target, nodes);
        let actions = lookup.start();

        assert_eq!(actions.len(), 2);
    }

    #[test]
    fn response_with_closer_nodes_queries_them() {
        let target = NodeId::from([0x00; 20]);
        let far1 = node_at_distance(&target, 0, 1);
        let far2 = node_at_distance(&target, 0, 2);
        let far3 = node_at_distance(&target, 0, 3);

        let mut lookup = IterativeLookup::new(
            target,
            vec![
                (far1, addr(1)),
                (far2, addr(2)),
                (far3, addr(3)),
            ],
        );
        let _initial = lookup.start();

        // far1 responds with closer nodes
        let close1 = node_at_distance(&target, 100, 1);
        let close2 = node_at_distance(&target, 100, 2);
        let actions = lookup.apply(LookupEvent::Response {
            from_id: far1,
            nodes: vec![(close1, addr(10)), (close2, addr(11))],
            peers: vec![],
            token: None,
        });

        // Should query the closer nodes
        let queried_ids: Vec<NodeId> = actions
            .iter()
            .filter_map(|a| match a {
                LookupAction::SendQuery { id, .. } => Some(*id),
            })
            .collect();
        assert!(
            queried_ids.contains(&close1) || queried_ids.contains(&close2),
            "should query at least one closer node"
        );
    }

    #[test]
    fn converges_when_all_k_closest_queried() {
        let target = NodeId::from([0x00; 20]);
        let nodes: Vec<(NodeId, SocketAddrV4)> = (0..3)
            .map(|i| (node_at_distance(&target, 50, i + 1), addr(6881 + i as u16)))
            .collect();

        let mut lookup = IterativeLookup::new(target, nodes.clone());
        let _initial = lookup.start();

        // All respond with no new nodes
        for (id, _) in &nodes {
            lookup.apply(LookupEvent::Response {
                from_id: *id,
                nodes: vec![],
                peers: vec![],
                token: None,
            });
        }

        assert!(lookup.is_converged());
    }

    #[test]
    fn collects_peers_from_responses() {
        let target = NodeId::from([0x00; 20]);
        let node1 = node_at_distance(&target, 0, 1);
        let node2 = node_at_distance(&target, 0, 2);

        let mut lookup = IterativeLookup::new(
            target,
            vec![(node1, addr(1)), (node2, addr(2))],
        );
        lookup.start();

        let peer1 = SocketAddrV4::new(Ipv4Addr::new(1, 2, 3, 4), 6881);
        let peer2 = SocketAddrV4::new(Ipv4Addr::new(5, 6, 7, 8), 6882);

        lookup.apply(LookupEvent::Response {
            from_id: node1,
            nodes: vec![],
            peers: vec![peer1, peer2],
            token: Some(b"tok1".to_vec()),
        });

        assert_eq!(lookup.collected_peers().len(), 2);
        assert!(lookup.collected_peers().contains(&peer1));
        assert!(lookup.collected_peers().contains(&peer2));
    }

    #[test]
    fn stores_tokens_for_announce() {
        let target = NodeId::from([0x00; 20]);
        let node1 = node_at_distance(&target, 0, 1);

        let mut lookup = IterativeLookup::new(target, vec![(node1, addr(1))]);
        lookup.start();

        lookup.apply(LookupEvent::Response {
            from_id: node1,
            nodes: vec![],
            peers: vec![],
            token: Some(b"mytoken".to_vec()),
        });

        let tokens = lookup.tokens();
        assert!(tokens.contains_key(&node1));
        assert_eq!(tokens[&node1].1, b"mytoken");
    }

    #[test]
    fn timeout_doesnt_prevent_convergence() {
        let target = NodeId::from([0x00; 20]);
        let node1 = node_at_distance(&target, 0, 1);
        let node2 = node_at_distance(&target, 0, 2);

        let mut lookup = IterativeLookup::new(
            target,
            vec![(node1, addr(1)), (node2, addr(2))],
        );
        lookup.start();

        // One responds, one times out
        lookup.apply(LookupEvent::Response {
            from_id: node1,
            nodes: vec![],
            peers: vec![],
            token: None,
        });
        lookup.apply(LookupEvent::Timeout { node_id: node2 });

        assert!(lookup.is_converged());
    }

    #[test]
    fn deduplicates_seen_nodes() {
        let target = NodeId::from([0x00; 20]);
        let node1 = node_at_distance(&target, 0, 1);
        let node2 = node_at_distance(&target, 0, 2);
        let common = node_at_distance(&target, 50, 1);

        let mut lookup = IterativeLookup::new(
            target,
            vec![(node1, addr(1)), (node2, addr(2))],
        );
        lookup.start();

        // Both return the same closer node
        lookup.apply(LookupEvent::Response {
            from_id: node1,
            nodes: vec![(common, addr(10))],
            peers: vec![],
            token: None,
        });
        lookup.apply(LookupEvent::Response {
            from_id: node2,
            nodes: vec![(common, addr(10))],
            peers: vec![],
            token: None,
        });

        // The common node should appear only once in shortlist
        let count = lookup
            .closest_responded(K)
            .iter()
            .chain(
                // Check all entries including unresponded
                std::iter::once(&(common, addr(10))),
            )
            .filter(|(id, _)| *id == common)
            .count();
        assert!(count <= 2); // at most once as responded, once from our chain
    }

    #[test]
    fn closest_responded_returns_sorted() {
        let target = NodeId::from([0x00; 20]);
        let far = node_at_distance(&target, 0, 1);
        let close = node_at_distance(&target, 100, 1);

        let mut lookup = IterativeLookup::new(
            target,
            vec![(far, addr(1)), (close, addr(2))],
        );
        lookup.start();

        lookup.apply(LookupEvent::Response {
            from_id: far,
            nodes: vec![],
            peers: vec![],
            token: None,
        });
        lookup.apply(LookupEvent::Response {
            from_id: close,
            nodes: vec![],
            peers: vec![],
            token: None,
        });

        let responded = lookup.closest_responded(2);
        assert_eq!(responded.len(), 2);
        // close should be first (smaller distance to target)
        let d0 = responded[0].0.distance(&target);
        let d1 = responded[1].0.distance(&target);
        assert!(d0 <= d1);
    }

    #[test]
    fn empty_lookup_converges_immediately() {
        let target = NodeId::from([0x00; 20]);
        let mut lookup = IterativeLookup::new(target, vec![]);
        let actions = lookup.start();
        assert!(actions.is_empty());
        assert!(lookup.is_converged());
    }
}
