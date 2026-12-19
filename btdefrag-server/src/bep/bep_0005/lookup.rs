// BEP 5 iterative Kademlia lookup.
//
// Implements the convergent lookup algorithm: start with the K closest known
// nodes, query ALPHA at a time, incorporate returned nodes into the shortlist,
// and converge when no closer unqueried nodes remain.
//
// Uses CQRS pattern:
//   Commands: apply(LookupEvent) → Vec<LookupAction>
//   Queries:  is_converged(), collected_peers(), announcements()

use crate::bep::bep_0005::node_id::NodeId;
use crate::bep::bep_0005::routing::K;
use std::collections::HashSet;
use std::net::SocketAddr;

/// Concurrency parameter for iterative lookups.
const ALPHA: usize = 3;
/// Bound even a chain of referrals that moves only one bit closer at a time.
const MAX_CANDIDATES: usize = 256;
const MAX_PEERS: usize = 512;

/// Entry in the lookup shortlist.
#[derive(Debug, Clone)]
struct ShortlistEntry {
    id: NodeId,
    addr: SocketAddr,
    state: ContactState,
}

#[derive(Debug, Clone)]
enum ContactState {
    Candidate,
    InFlight,
    Responded(Option<Vec<u8>>),
}

/// Events fed into the lookup state machine.
#[derive(Debug, Clone)]
pub enum LookupEvent {
    /// A node responded with closer nodes and/or peers.
    Response {
        from_id: NodeId,
        nodes: Vec<(NodeId, SocketAddr)>,
        peers: Vec<SocketAddr>,
        token: Option<Vec<u8>>,
    },
    /// A query to a node timed out.
    Timeout { node_id: NodeId },
}

/// Actions the caller should take after applying an event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupAction {
    /// Send a query to this node.
    SendQuery { id: NodeId, addr: SocketAddr },
}

/// Iterative Kademlia lookup state machine.
pub struct IterativeLookup {
    target: NodeId,
    shortlist: Vec<ShortlistEntry>,
    seen: HashSet<NodeId>,
    in_flight: usize,
    found_peers: Vec<SocketAddr>,
    converged: bool,
    require_token: bool,
}

impl IterativeLookup {
    /// Create a new lookup targeting `target`, seeded with initial nodes from the routing table.
    pub fn new(target: NodeId, initial_nodes: Vec<(NodeId, SocketAddr)>) -> Self {
        let mut seen = HashSet::new();
        let mut shortlist = Vec::new();

        for (id, addr) in initial_nodes {
            if seen.len() >= MAX_CANDIDATES {
                break;
            }
            if seen.insert(id) {
                shortlist.push(ShortlistEntry {
                    id,
                    addr,
                    state: ContactState::Candidate,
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
            converged: false,
            require_token: false,
        }
    }

    /// A responder without a write token contributes referrals but cannot
    /// displace a willing storage node from the K announcement destinations.
    pub(super) fn for_storage(self) -> Self {
        Self {
            require_token: true,
            ..self
        }
    }

    /// Get the initial batch of queries to send.
    pub fn start(&mut self) -> Vec<LookupAction> {
        self.next_queries()
    }

    /// Apply a lookup event and return actions to take.
    pub fn apply(&mut self, event: LookupEvent) -> Vec<LookupAction> {
        let sender = match &event {
            LookupEvent::Response { from_id, .. } => from_id,
            LookupEvent::Timeout { node_id } => node_id,
        };
        let Some(index) = self
            .shortlist
            .iter()
            .position(|entry| entry.id == *sender && matches!(entry.state, ContactState::InFlight))
        else {
            return Vec::new();
        };
        self.in_flight -= 1;
        match event {
            LookupEvent::Response {
                nodes,
                peers,
                token,
                ..
            } => {
                // BEP 42 allows data and referrals from legacy nodes.
                // Only a compliant respondent can fill a nearest slot or
                // issue a write token. Keep the ID in seen to avoid retries.
                let contact = &mut self.shortlist[index];
                if contact.id.valid_for(contact.addr.ip())
                    && (!self.require_token || token.as_ref().is_some_and(|t| !t.is_empty()))
                {
                    contact.state = ContactState::Responded(token);
                } else {
                    self.shortlist.remove(index);
                }
                // Collect peers
                for peer in peers {
                    if self.found_peers.len() >= MAX_PEERS {
                        break;
                    }
                    if !self.found_peers.contains(&peer) {
                        self.found_peers.push(peer);
                    }
                }

                // Add new nodes to shortlist
                for (id, addr) in nodes {
                    if self.seen.len() >= MAX_CANDIDATES {
                        break;
                    }
                    if self.seen.insert(id) {
                        self.shortlist.push(ShortlistEntry {
                            id,
                            addr,
                            state: ContactState::Candidate,
                        });
                    }
                }

                // Re-sort by distance
                self.shortlist.sort_by_key(|e| e.id.distance(&self.target));
            }
            LookupEvent::Timeout { .. } => {
                // Failed nodes cannot displace the next closest live candidate.
                // Keep the ID in seen so another referral cannot cause a second query.
                self.shortlist.remove(index);
            }
        }
        self.next_queries()
    }

    fn next_queries(&mut self) -> Vec<LookupAction> {
        let mut to_query = Vec::new();
        for entry in self.shortlist.iter_mut().take(K) {
            if self.in_flight == ALPHA {
                break;
            }
            if matches!(entry.state, ContactState::Candidate) {
                entry.state = ContactState::InFlight;
                self.in_flight += 1;
                to_query.push(LookupAction::SendQuery {
                    id: entry.id,
                    addr: entry.addr,
                });
            }
        }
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
    pub fn collected_peers(&self) -> &[SocketAddr] {
        &self.found_peers
    }

    #[cfg(test)]
    pub fn closest_responded(&self, count: usize) -> Vec<(NodeId, SocketAddr)> {
        self.shortlist
            .iter()
            .filter(|e| matches!(e.state, ContactState::Responded(_)))
            .take(count)
            .map(|e| (e.id, e.addr))
            .collect()
    }

    /// Consume the lookup in XOR order. Each token goes only to its issuer.
    pub fn announcements(self) -> impl Iterator<Item = (NodeId, SocketAddr, Vec<u8>)> {
        self.shortlist
            .into_iter()
            .filter_map(|entry| match entry.state {
                ContactState::Responded(Some(token)) if !token.is_empty() => {
                    Some((entry.id, entry.addr, token))
                }
                _ => None,
            })
            .take(K)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::new(Ipv4Addr::new(10, 0, 0, 1).into(), port)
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
    fn a_stream_of_closer_referrals_has_finite_work() {
        let mut lookup = IterativeLookup::new(
            NodeId::from([0; 20]),
            vec![(NodeId::from([255; 20]), addr(6881))],
        );
        let mut queries = lookup.start();
        let mut count = 0;
        while let Some(LookupAction::SendQuery { id, .. }) = queries.pop() {
            count += 1;
            assert!(count <= MAX_CANDIDATES);
            let mut bits = [0xff; 20];
            bits[..8].copy_from_slice(&(u64::MAX - count as u64).to_be_bytes());
            let port = 1000 + count as u16 * 3;
            queries.extend(lookup.apply(LookupEvent::Response {
                from_id: id,
                nodes: vec![(NodeId::from(bits), addr(port))],
                peers: vec![addr(port), addr(port + 1), addr(port + 2)],
                token: None,
            }));
        }
        assert!(lookup.is_converged());
        assert_eq!(count, MAX_CANDIDATES);
        assert_eq!(lookup.collected_peers().len(), MAX_PEERS);
    }

    #[test]
    fn start_returns_alpha_queries() {
        let target = NodeId::from([0x00; 20]);
        let nodes: Vec<(NodeId, SocketAddr)> = (0..8)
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
            vec![(far1, addr(1)), (far2, addr(2)), (far3, addr(3))],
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
        let nodes: Vec<(NodeId, SocketAddr)> = (0..3)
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

        let mut lookup = IterativeLookup::new(target, vec![(node1, addr(1)), (node2, addr(2))]);
        lookup.start();

        let peer1 = SocketAddr::new(Ipv4Addr::new(1, 2, 3, 4).into(), 6881);
        let peer2 = SocketAddr::new(Ipv4Addr::new(5, 6, 7, 8).into(), 6882);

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

        assert_eq!(
            lookup.announcements().collect::<Vec<_>>(),
            [(node1, addr(1), b"mytoken".to_vec())]
        );
    }

    #[test]
    fn timeout_doesnt_prevent_convergence() {
        let target = NodeId::from([0x00; 20]);
        let node1 = node_at_distance(&target, 0, 1);
        let node2 = node_at_distance(&target, 0, 2);

        let mut lookup = IterativeLookup::new(target, vec![(node1, addr(1)), (node2, addr(2))]);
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

        let mut lookup = IterativeLookup::new(target, vec![(node1, addr(1)), (node2, addr(2))]);
        lookup.start();

        let response = |from_id| LookupEvent::Response {
            from_id,
            nodes: vec![(common, addr(10))],
            peers: vec![],
            token: None,
        };
        assert_eq!(
            lookup.apply(response(node1)),
            [LookupAction::SendQuery {
                id: common,
                addr: addr(10)
            }]
        );
        assert!(lookup.apply(response(node2)).is_empty());
        assert!(lookup.apply(response(node2)).is_empty());
        assert!(!lookup.is_converged());
        assert!(lookup.apply(response(common)).is_empty());
        assert!(lookup.is_converged());
    }

    #[test]
    fn timeout_uses_next_closest_and_announces_only_to_the_nearest_responders() {
        let target = NodeId::from([0; 20]);
        let contact = |n: u8| (NodeId::from([n; 20]), addr(6881 + u16::from(n)));
        let mut lookup = IterativeLookup::new(target, (2..=10).map(contact).collect());
        let mut queries = lookup.start();
        queries.swap(0, 2); // Force the timeout before the final, closer referral.
        let mut issued = Vec::new();
        while let Some(LookupAction::SendQuery { id, .. }) = queries.pop() {
            let n = id[0];
            assert!(!issued.contains(&n));
            issued.push(n);
            let event = match n {
                2 => LookupEvent::Timeout { node_id: id },
                _ => LookupEvent::Response {
                    from_id: id,
                    nodes: if n == 3 { vec![contact(1)] } else { vec![] },
                    peers: vec![],
                    token: Some(vec![n]),
                },
            };
            queries.extend(lookup.apply(event));
            assert!(queries.len() <= ALPHA);
        }
        assert!(lookup.is_converged());
        assert!(issued.contains(&10));
        let expected: Vec<_> = [1, 3, 4, 5, 6, 7, 8, 9]
            .into_iter()
            .map(|n| (contact(n).0, contact(n).1, vec![n]))
            .collect();
        assert_eq!(lookup.announcements().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn closest_responded_returns_sorted() {
        let target = NodeId::from([0x00; 20]);
        let far = node_at_distance(&target, 0, 1);
        let close = node_at_distance(&target, 100, 1);

        let mut lookup = IterativeLookup::new(target, vec![(far, addr(1)), (close, addr(2))]);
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

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0005_lookup() {
        use serde_json::json;

        // A nonzero target keeps numeric ID order distinct from XOR distance.
        let target = NodeId::from([0xd3; 20]);
        let contact = |rank: u8| {
            (
                NodeId::from([0xd3 ^ rank; 20]),
                addr(6881 + u16::from(rank)),
            )
        };
        let rank = |id: NodeId| id[0] ^ 0xd3;
        for steps in [
            // The first referral repeats a timed-out ID. Late responses cannot resurrect it.
            &[
                ("timeout", 1),
                ("late", 1),
                ("refer", 2),
                ("refer", 3),
                ("late", 2),
                ("reply", 0),
                ("timeout", 4),
                ("reply", 5),
                ("reply", 6),
                ("reply", 7),
                ("reply", 8),
                ("reply", 9),
            ][..],
            // Rank 8 was already queried before the closer referral displaced it.
            &[
                ("reply", 1),
                ("reply", 2),
                ("reply", 3),
                ("reply", 4),
                ("reply", 5),
                ("refer", 6),
                ("reply", 7),
                ("reply", 8),
                ("reply", 0),
            ],
            &[
                ("timeout", 1),
                ("timeout", 2),
                ("timeout", 3),
                ("timeout", 4),
                ("timeout", 5),
                ("timeout", 6),
                ("timeout", 7),
                ("timeout", 8),
            ],
        ] {
            let mut lookup = IterativeLookup::new(target, (1..=8).rev().map(contact).collect());
            let mut issued = 0;
            let mut pending = HashSet::new();
            let mut observe = |lookup: &IterativeLookup,
                               actions: Vec<LookupAction>,
                               completed: Option<u8>| {
                if let Some(n) = completed {
                    pending.remove(&n);
                }
                for LookupAction::SendQuery { id, addr } in actions {
                    assert_eq!(addr, contact(rank(id)).1);
                    issued += 1;
                    pending.insert(rank(id));
                }
                let answered: Vec<_> = lookup
                    .closest_responded(10)
                    .into_iter()
                    .map(|(id, _)| rank(id))
                    .collect();
                let known: Vec<_> = lookup.seen.iter().copied().map(rank).collect();
                json!({"issued":issued,"pending":pending,"answered":answered,"known":known,"done":lookup.is_converged()})
            };
            let start = lookup.start();
            let mut trace = vec![json!({"state":observe(&lookup,start,None)})];
            for &(action, n) in steps {
                let event = if action == "timeout" {
                    LookupEvent::Timeout {
                        node_id: contact(n).0,
                    }
                } else {
                    LookupEvent::Response {
                        from_id: contact(n).0,
                        nodes: if action == "reply" {
                            vec![]
                        } else {
                            [9, 1, 0, 0, 9].map(contact).to_vec()
                        },
                        peers: vec![],
                        token: Some(vec![n]),
                    }
                };
                let actions = lookup.apply(event);
                trace.push(
                    json!({"action":action,"args":[n],"state":observe(&lookup,actions,Some(n))}),
                );
            }
            let announced: Vec<_> = lookup
                .announcements()
                .map(|(id, addr, token)| {
                    assert_eq!(addr, contact(rank(id)).1);
                    assert_eq!(token, [rank(id)]);
                    rank(id)
                })
                .collect();
            trace.last_mut().unwrap()["state"]["announce"] = json!(announced);
            crate::bep::conformance::trace_model("bep_0005_lookup", 5, trace);
        }
    }
}
