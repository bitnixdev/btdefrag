// BEP 5 Kademlia routing table (k-buckets).
//
// 160-bit address space with k=8 nodes per bucket. Uses CQRS pattern:
// queries (closest_nodes, buckets_needing_refresh) for reading state,
// apply(RoutingEvent) for mutations.
//
// Per BEP 5, node statuses:
//   Good — responded to one of our queries within the last 15 minutes, OR
//          has ever responded and has queried us within the last 15 minutes.
//   Questionable — 15+ minutes of inactivity, or single query failure.
//   Bad — failed to respond to multiple queries in a row (fail_count >= 2).
//
// Each bucket maintains a replacement cache. When a new node can't be inserted
// because the bucket is full of good/questionable nodes, the candidate goes into
// the replacement cache. When a node is removed from a bucket (too many failures),
// the most recently seen replacement is promoted.

use crate::bep::bep_0005::{BootstrapNodes, node_id::NodeId};
use rand::Rng;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// Maximum number of nodes per bucket (k in Kademlia).
pub const K: usize = 8;

/// Number of bits in an identifier.
const ID_BITS: usize = 160;

/// A node entry in a k-bucket.
#[derive(Debug, Clone)]
struct NodeEntry {
    id: NodeId,
    addr: SocketAddr,
    last_seen: Instant,
    fail_count: u32,
}

impl NodeEntry {
    pub fn status(&self, now: Instant) -> NodeStatus {
        if self.fail_count >= 2 {
            NodeStatus::Bad
        } else if self.fail_count == 1
            || now.duration_since(self.last_seen) > Duration::from_secs(15 * 60)
        {
            NodeStatus::Questionable
        } else {
            NodeStatus::Good
        }
    }
}

/// Node health status per BEP 5.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeStatus {
    Good,
    Questionable,
    Bad,
}

/// Events that update routing table state.
#[derive(Debug, Clone)]
pub enum RoutingEvent {
    /// A query can refresh an existing, previously verified contact.
    NodeQueried { id: NodeId, addr: SocketAddr },
    /// This endpoint responded to one of our queries.
    NodeResponded { id: NodeId, addr: SocketAddr },
    /// The query timed out at this address, which may be an unverified referral.
    NodeFailed { id: NodeId, addr: SocketAddr },
}

/// Actions the caller should take in response to a routing event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutingAction {
    /// Ping this node to determine if it's still alive (for bucket eviction).
    PingNode { id: NodeId, addr: SocketAddr },
}

/// A single k-bucket with replacement cache.
#[derive(Debug, Clone)]
struct KBucket {
    nodes: Vec<NodeEntry>,
    replacements: Vec<NodeEntry>,
    last_changed: Instant,
}

impl KBucket {
    fn new(now: Instant) -> Self {
        Self {
            nodes: Vec::with_capacity(K),
            replacements: Vec::with_capacity(K),
            last_changed: now,
        }
    }

    fn touch(&mut self, now: Instant) {
        self.last_changed = now;
    }

    fn find_node(&self, id: &NodeId) -> Option<usize> {
        self.nodes.iter().position(|n| n.id == *id)
    }

    fn verified_contact(&self, id: NodeId, addr: SocketAddr) -> Option<usize> {
        self.nodes.iter().position(|n| n.id == id && n.addr == addr)
    }

    fn find_replacement(&self, id: &NodeId) -> Option<usize> {
        self.replacements.iter().position(|n| n.id == *id)
    }

    fn remember(&mut self, candidate: NodeEntry) {
        if self.replacements.len() == K {
            self.replacements.remove(0);
        }
        self.replacements.push(candidate);
    }

    fn probe(&self, now: Instant) -> Vec<RoutingAction> {
        if !self.replacements.is_empty()
            && let Some(node) = self
                .nodes
                .iter()
                .find(|node| node.status(now) == NodeStatus::Questionable)
        {
            return vec![RoutingAction::PingNode {
                id: node.id,
                addr: node.addr,
            }];
        }
        Vec::new()
    }
}

/// The owning actor updates this table. Its other-family partner may
/// only request the nearest verified contacts. Never hold a lock over I/O.
#[derive(Clone)]
pub(super) struct SharedTable(std::sync::Arc<std::sync::RwLock<RoutingTable>>);

impl SharedTable {
    #[cfg(test)]
    pub(super) fn idle_contact(&self, id: NodeId, addr: SocketAddr) {
        self.0.write().expect("DHT table lock").apply_at(
            RoutingEvent::NodeResponded { id, addr },
            Instant::now() - Duration::from_secs(901),
        );
    }

    pub(super) fn new(id: NodeId) -> Self {
        Self(std::sync::Arc::new(std::sync::RwLock::new(
            RoutingTable::new(id),
        )))
    }

    /// Rebucket live contacts without extending their observed lifetimes.
    /// Other-family readers keep the same shared table after the ID changes.
    pub(super) fn recenter(&self, id: NodeId) {
        let mut table = self.0.write().expect("DHT table lock");
        let mut next = RoutingTable::new(id);
        for contact in table.nearest(&id, false) {
            next.apply_at(
                RoutingEvent::NodeResponded {
                    id: contact.id,
                    addr: contact.addr,
                },
                contact.last_seen,
            );
        }
        *table = next;
    }

    pub(super) fn apply(&self, event: RoutingEvent) -> Vec<RoutingAction> {
        self.0.write().expect("DHT table lock").apply(event)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.read().expect("DHT table lock").is_empty()
    }

    pub(super) fn referrals(&self, target: &NodeId) -> Vec<super::rpc::CompactNodeInfo> {
        self.0.read().expect("DHT table lock").referrals(target)
    }

    /// Keep fallback candidates behind the K nearest contacts. BEP 33
    /// permits the closest nodes to decline storage by withholding tokens.
    pub(super) fn storage_candidates(&self, target: &NodeId) -> Vec<(NodeId, SocketAddr)> {
        self.0
            .read()
            .expect("DHT table lock")
            .nearest(target, true)
            .into_iter()
            // Reserve space for referrals in the bounded iterative shortlist.
            .take(2 * K)
            .map(|node| (node.id, node.addr))
            .collect()
    }

    pub(super) fn lookup_seeds(&self, target: &NodeId) -> Vec<(NodeId, SocketAddr)> {
        self.0.read().expect("DHT table lock").lookup_seeds(target)
    }

    pub(super) fn bootstrap_contacts(&self) -> BootstrapNodes {
        self.0.read().expect("DHT table lock").bootstrap_contacts()
    }

    pub(super) fn refresh_targets(&self, threshold: Duration) -> Vec<NodeId> {
        let table = self.0.read().expect("DHT table lock");
        table
            .buckets_needing_refresh(threshold)
            .into_iter()
            .map(|index| table.random_id_in_bucket(index))
            .collect()
    }
}

/// BEP 5 Kademlia routing table.
pub struct RoutingTable {
    distal: usize,
    own_id: NodeId,
    buckets: Vec<KBucket>,
}

impl RoutingTable {
    /// BEP 50 keeps one contact except for our own bucket and its sibling.
    pub(crate) fn for_topic(own_id: NodeId) -> Self {
        Self {
            distal: 1,
            ..Self::new(own_id)
        }
    }

    pub(crate) fn contacts(&self) -> Vec<(NodeId, SocketAddr)> {
        self.nearest(&self.own_id, true)
            .into_iter()
            .map(|n| (n.id, n.addr))
            .collect()
    }

    pub(crate) fn knows(&self, id: NodeId, addr: SocketAddr) -> bool {
        self.buckets[self.bucket_index(&id)]
            .verified_contact(id, addr)
            .is_some()
    }

    pub fn new(own_id: NodeId) -> Self {
        Self::new_with_time(own_id, Instant::now())
    }

    fn new_with_time(own_id: NodeId, now: Instant) -> Self {
        Self {
            own_id,
            buckets: vec![KBucket::new(now)],
            distal: K,
        }
    }

    /// Bucket i shares i prefix bits with this node. The final bucket includes
    /// all longer matches and is the only one that can split.
    fn bucket_index(&self, id: &NodeId) -> usize {
        (self.own_id.distance(id).leading_zeros() as usize).min(self.buckets.len() - 1)
    }

    fn split_last(&mut self, now: Instant) {
        let prefix = self.buckets.len() - 1;
        // The old sibling becomes a distant bucket on this split.
        if prefix > 0 && self.distal < K {
            let uncle = &mut self.buckets[prefix - 1];
            uncle
                .nodes
                .drain(..uncle.nodes.len().saturating_sub(self.distal));
        }
        let bucket = &mut self.buckets[prefix];
        let mut closer = KBucket::new(now);
        for node in std::mem::take(&mut bucket.nodes) {
            if self.own_id.distance(&node.id).leading_zeros() as usize > prefix {
                closer.nodes.push(node);
            } else {
                bucket.nodes.push(node);
            }
        }
        self.buckets.push(closer);
    }

    /// Apply a routing event and return any actions the caller should take.
    pub fn apply(&mut self, event: RoutingEvent) -> Vec<RoutingAction> {
        self.apply_at(event, Instant::now())
    }

    fn apply_at(&mut self, event: RoutingEvent, now: Instant) -> Vec<RoutingAction> {
        match event {
            RoutingEvent::NodeQueried { id, addr } => {
                let idx = self.bucket_index(&id);
                let bucket = &mut self.buckets[idx];
                if let Some(pos) = bucket.verified_contact(id, addr)
                    && bucket.nodes[pos].status(now) != NodeStatus::Bad
                {
                    let mut node = bucket.nodes.remove(pos);
                    node.last_seen = now;
                    bucket.nodes.push(node);
                    bucket.touch(now);
                }
                Vec::new()
            }
            RoutingEvent::NodeResponded { id, addr } => {
                if id == self.own_id || !id.valid_for(addr.ip()) {
                    return Vec::new();
                }
                let fresh = NodeEntry {
                    id,
                    addr,
                    last_seen: now,
                    fail_count: 0,
                };
                loop {
                    let idx = self.bucket_index(&id);
                    let limit = if idx + 2 < self.buckets.len() {
                        self.distal
                    } else {
                        K
                    };
                    let can_split = idx + 1 == self.buckets.len() && self.buckets.len() < ID_BITS;
                    let bucket = &mut self.buckets[idx];
                    if let Some(pos) = bucket.find_replacement(&id) {
                        bucket.replacements.remove(pos);
                    }
                    if let Some(pos) = bucket.find_node(&id) {
                        bucket.nodes.remove(pos);
                    } else if let Some(pos) = bucket
                        .nodes
                        .iter()
                        .position(|entry| entry.status(now) == NodeStatus::Bad)
                    {
                        bucket.nodes.remove(pos);
                    } else if bucket.nodes.len() == limit {
                        if can_split {
                            self.split_last(now);
                            continue;
                        }
                        bucket.remember(fresh);
                        return bucket.probe(now);
                    }
                    bucket.nodes.push(fresh);
                    bucket.touch(now);
                    return bucket.probe(now);
                }
            }
            RoutingEvent::NodeFailed { id, addr } => {
                let idx = self.bucket_index(&id);
                let bucket = &mut self.buckets[idx];
                let Some(pos) = bucket.verified_contact(id, addr) else {
                    return Vec::new();
                };
                let node = &mut bucket.nodes[pos];
                node.fail_count += 1;
                if node.fail_count >= 3
                    || (node.status(now) == NodeStatus::Bad && !bucket.replacements.is_empty())
                {
                    bucket.nodes.remove(pos);
                    if let Some(replacement) = bucket.replacements.pop() {
                        bucket.nodes.push(replacement);
                    }
                    bucket.touch(now);
                }
                bucket.probe(now)
            }
        }
    }

    fn nearest(&self, target: &NodeId, include_questionable: bool) -> Vec<&NodeEntry> {
        let now = Instant::now();
        let mut nodes: Vec<_> = self
            .buckets
            .iter()
            .flat_map(|bucket| bucket.nodes.iter())
            .filter(|node| match node.status(now) {
                NodeStatus::Good => true,
                NodeStatus::Questionable => include_questionable,
                NodeStatus::Bad => false,
            })
            .collect();
        nodes.sort_by_key(|node| node.id.distance(target));
        nodes
    }

    pub fn bootstrap_contacts(&self) -> BootstrapNodes {
        BootstrapNodes(
            self.nearest(&self.own_id, false)
                .into_iter()
                .take(K)
                .map(|node| (node.addr.ip().to_string(), node.addr.port()))
                .collect(),
        )
    }

    /// Only fresh, verified endpoints are eligible to be returned to other nodes.
    fn closest_nodes(&self, target: &NodeId, count: usize) -> Vec<NodeEntry> {
        self.nearest(target, false)
            .into_iter()
            .take(count)
            .cloned()
            .collect()
    }

    pub fn referrals(&self, target: &NodeId) -> Vec<super::rpc::CompactNodeInfo> {
        self.closest_nodes(target, self.distal)
            .into_iter()
            .map(|n| super::rpc::CompactNodeInfo {
                id: n.id,
                addr: n.addr,
            })
            .collect()
    }

    /// Our own refresh lookups can still probe previously verified idle nodes.
    pub fn lookup_seeds(&self, target: &NodeId) -> Vec<(NodeId, SocketAddr)> {
        self.nearest(target, true)
            .into_iter()
            .take(K)
            .map(|n| (n.id, n.addr))
            .collect()
    }

    /// Return bucket indices that haven't been updated within the given threshold.
    pub fn buckets_needing_refresh(&self, threshold: Duration) -> Vec<usize> {
        self.buckets_needing_refresh_at(threshold, Instant::now())
    }

    fn buckets_needing_refresh_at(&self, threshold: Duration, now: Instant) -> Vec<usize> {
        self.buckets
            .iter()
            .enumerate()
            .filter(|(_, b)| now.duration_since(b.last_changed) > threshold)
            .map(|(i, _)| i)
            .collect()
    }

    /// Total number of nodes in the routing table.
    pub fn len(&self) -> usize {
        self.buckets.iter().map(|b| b.nodes.len()).sum()
    }

    /// Whether the routing table is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Generate a random NodeId that falls within the specified bucket's distance range.
    /// Used for bucket refresh: do a find_node with a random target in the stale bucket's range.
    pub fn random_id_in_bucket(&self, bucket_idx: usize) -> NodeId {
        let mut bits = *self.own_id.as_bytes();
        let byte = bucket_idx / 8;
        let mask = 0x80 >> (bucket_idx % 8);
        let mut entropy = [0_u8; 20];
        rand::rng().fill(&mut entropy);
        bits[byte] ^= entropy[byte] & (mask - 1);
        if bucket_idx + 1 < self.buckets.len() {
            bits[byte] ^= mask;
        } else {
            bits[byte] ^= entropy[byte] & mask;
        }
        bits[byte + 1..].copy_from_slice(&entropy[byte + 1..]);
        NodeId::from(bits)
    }

    /// Get all nodes in a specific bucket.
    #[cfg(test)]
    fn bucket_nodes(&self, idx: usize) -> &[NodeEntry] {
        &self.buckets[idx].nodes
    }

    /// Get all replacement entries in a specific bucket.
    #[cfg(test)]
    fn bucket_replacements(&self, idx: usize) -> &[NodeEntry] {
        &self.buckets[idx].replacements
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn make_addr(port: u16) -> SocketAddr {
        SocketAddr::new(Ipv4Addr::new(10, 0, 0, 1).into(), port)
    }

    /// Create a node ID at a known XOR distance from `own_id`.
    /// Sets only the byte at position `byte_idx` to `val`, rest matches own_id XOR'd.
    fn id_at_distance(own_id: &NodeId, leading_zeros: u32) -> NodeId {
        // Create an ID such that XOR distance has exactly `leading_zeros` leading zero bits.
        let mut dist = [0u8; 20];
        if leading_zeros < 160 {
            let byte_idx = (leading_zeros / 8) as usize;
            let bit_idx = 7 - (leading_zeros % 8);
            dist[byte_idx] = 1 << bit_idx;
        }
        // XOR with own_id to get the actual node ID
        let own_bytes = own_id.as_bytes();
        let mut result = [0u8; 20];
        for i in 0..20 {
            result[i] = own_bytes[i] ^ dist[i];
        }
        NodeId::from(result)
    }

    #[test]
    fn insert_into_empty_bucket() {
        let own_id = NodeId::from([0x00; 20]);
        let mut rt = RoutingTable::new(own_id);

        let node_id = id_at_distance(&own_id, 0); // farthest bucket
        let actions = rt.apply(RoutingEvent::NodeResponded {
            id: node_id,
            addr: make_addr(6881),
        });

        assert!(actions.is_empty());
        assert_eq!(rt.len(), 1);
    }

    #[test]
    fn update_existing_node() {
        let own_id = NodeId::from([0x00; 20]);
        let mut rt = RoutingTable::new(own_id);
        let node_id = id_at_distance(&own_id, 0);

        rt.apply(RoutingEvent::NodeResponded {
            id: node_id,
            addr: make_addr(6881),
        });
        rt.apply(RoutingEvent::NodeResponded {
            id: node_id,
            addr: make_addr(6882), // updated address
        });

        assert_eq!(rt.len(), 1);
    }

    #[test]
    fn bucket_fills_to_k() {
        let own_id = NodeId::from([0x00; 20]);
        let now = Instant::now();
        let mut rt = RoutingTable::new_with_time(own_id, now);

        // Insert K nodes into the same bucket (all at distance with 0 leading zeros)
        for i in 0..K {
            let mut dist = [0u8; 20];
            dist[0] = 0x80; // leading_zeros = 0
            dist[19] = i as u8 + 1; // make each unique
            let mut id_bytes = [0u8; 20];
            for j in 0..20 {
                id_bytes[j] = own_id.as_bytes()[j] ^ dist[j];
            }
            rt.apply_at(
                RoutingEvent::NodeResponded {
                    id: NodeId::from(id_bytes),
                    addr: make_addr(6881 + i as u16),
                },
                now,
            );
        }

        assert_eq!(rt.len(), K);
    }

    #[test]
    fn full_bucket_all_good_caches_replacement() {
        let own_id = NodeId::from([0x00; 20]);
        let now = Instant::now();
        let mut rt = RoutingTable::new_with_time(own_id, now);

        // Fill a bucket with good (recently seen) nodes
        for i in 0..K {
            let mut dist = [0u8; 20];
            dist[0] = 0x80;
            dist[19] = i as u8 + 1;
            let mut id_bytes = [0u8; 20];
            for j in 0..20 {
                id_bytes[j] = own_id.as_bytes()[j] ^ dist[j];
            }
            rt.apply_at(
                RoutingEvent::NodeResponded {
                    id: NodeId::from(id_bytes),
                    addr: make_addr(6881 + i as u16),
                },
                now,
            );
        }

        // Try to insert one more into the same bucket
        let mut new_dist = [0u8; 20];
        new_dist[0] = 0x80;
        new_dist[19] = 0xFF;
        let mut new_id_bytes = [0u8; 20];
        for j in 0..20 {
            new_id_bytes[j] = own_id.as_bytes()[j] ^ new_dist[j];
        }
        let new_id = NodeId::from(new_id_bytes);
        let actions = rt.apply_at(
            RoutingEvent::NodeResponded {
                id: new_id,
                addr: make_addr(9999),
            },
            now,
        );

        // All nodes are good — no ping, just cache the replacement
        assert!(actions.is_empty());
        assert_eq!(rt.len(), K);
        // Verify the new node is in the replacement cache
        let bucket_idx = rt.bucket_index(&new_id);
        assert_eq!(rt.bucket_replacements(bucket_idx).len(), 1);
        assert_eq!(rt.bucket_replacements(bucket_idx)[0].id, new_id);
    }

    #[test]
    fn full_bucket_questionable_node_gets_pinged() {
        let own_id = NodeId::from([0x00; 20]);
        let old_time = Instant::now() - Duration::from_secs(20 * 60);
        let mut rt = RoutingTable::new_with_time(own_id, old_time);

        // Fill a bucket — nodes were last seen 20 min ago (questionable)
        let mut first_id = NodeId::from([0; 20]);
        for i in 0..K {
            let mut dist = [0u8; 20];
            dist[0] = 0x80;
            dist[19] = i as u8 + 1;
            let mut id_bytes = [0u8; 20];
            for j in 0..20 {
                id_bytes[j] = own_id.as_bytes()[j] ^ dist[j];
            }
            let id = NodeId::from(id_bytes);
            if i == 0 {
                first_id = id;
            }
            rt.apply_at(
                RoutingEvent::NodeResponded {
                    id,
                    addr: make_addr(6881 + i as u16),
                },
                old_time,
            );
        }

        // Now (20 min later) try to insert — oldest node is questionable
        let now = Instant::now();
        let mut new_dist = [0u8; 20];
        new_dist[0] = 0x80;
        new_dist[19] = 0xFF;
        let mut new_id_bytes = [0u8; 20];
        for j in 0..20 {
            new_id_bytes[j] = own_id.as_bytes()[j] ^ new_dist[j];
        }
        let actions = rt.apply_at(
            RoutingEvent::NodeResponded {
                id: NodeId::from(new_id_bytes),
                addr: make_addr(9999),
            },
            now,
        );

        // Should request ping of the first questionable node
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            RoutingAction::PingNode { id, .. } => {
                assert_eq!(*id, first_id);
            }
        }
        assert_eq!(rt.len(), K);
    }

    #[test]
    fn bad_node_replaced() {
        let own_id = NodeId::from([0x00; 20]);
        let now = Instant::now();
        let mut rt = RoutingTable::new_with_time(own_id, now);

        // Fill a bucket
        for i in 0..K {
            let mut dist = [0u8; 20];
            dist[0] = 0x80;
            dist[19] = i as u8 + 1;
            let mut id_bytes = [0u8; 20];
            for j in 0..20 {
                id_bytes[j] = own_id.as_bytes()[j] ^ dist[j];
            }
            rt.apply_at(
                RoutingEvent::NodeResponded {
                    id: NodeId::from(id_bytes),
                    addr: make_addr(6881 + i as u16),
                },
                now,
            );
        }

        // Mark the first node as bad (fail >= 2 times makes it bad with new thresholds)
        let first_node_id = rt.bucket_nodes(0).first().unwrap().id;
        rt.apply_at(
            RoutingEvent::NodeFailed {
                id: first_node_id,
                addr: make_addr(6881),
            },
            now,
        );
        rt.apply_at(
            RoutingEvent::NodeFailed {
                id: first_node_id,
                addr: make_addr(6881),
            },
            now,
        );

        // Now try to insert a new node — the bad node should be replaced
        let mut new_dist = [0u8; 20];
        new_dist[0] = 0x80;
        new_dist[19] = 0xFF;
        let mut new_id_bytes = [0u8; 20];
        for j in 0..20 {
            new_id_bytes[j] = own_id.as_bytes()[j] ^ new_dist[j];
        }
        let new_id = NodeId::from(new_id_bytes);
        let actions = rt.apply_at(
            RoutingEvent::NodeResponded {
                id: new_id,
                addr: make_addr(9999),
            },
            now,
        );

        assert!(actions.is_empty());
        assert_eq!(rt.len(), K);
        // New node should be in the table
        assert!(rt.bucket_nodes(0).iter().any(|n| n.id == new_id));
    }

    #[test]
    fn node_failure_increments_count() {
        let own_id = NodeId::from([0x00; 20]);
        let mut rt = RoutingTable::new(own_id);
        let node_id = id_at_distance(&own_id, 0);

        rt.apply(RoutingEvent::NodeResponded {
            id: node_id,
            addr: make_addr(6881),
        });

        rt.apply(RoutingEvent::NodeFailed {
            id: node_id,
            addr: make_addr(6881),
        });
        assert_eq!(rt.len(), 1); // Still there after 1 failure

        rt.apply(RoutingEvent::NodeFailed {
            id: node_id,
            addr: make_addr(6881),
        });
        assert_eq!(rt.len(), 1); // Still there after 2 failures

        rt.apply(RoutingEvent::NodeFailed {
            id: node_id,
            addr: make_addr(6881),
        });
        assert_eq!(rt.len(), 0); // Removed after 3 failures
    }

    #[test]
    fn closest_nodes_ordering() {
        let own_id = NodeId::from([0x00; 20]);
        let mut rt = RoutingTable::new(own_id);

        // Insert nodes at different distances
        let near = id_at_distance(&own_id, 155);
        let mid = id_at_distance(&own_id, 100);
        let far = id_at_distance(&own_id, 0);

        rt.apply(RoutingEvent::NodeResponded {
            id: far,
            addr: make_addr(1),
        });
        rt.apply(RoutingEvent::NodeResponded {
            id: near,
            addr: make_addr(2),
        });
        rt.apply(RoutingEvent::NodeResponded {
            id: mid,
            addr: make_addr(3),
        });

        let target = own_id; // closest to self
        let closest = rt.closest_nodes(&target, 3);
        assert_eq!(closest.len(), 3);
        // Verify ordering: near < mid < far (by XOR distance to target=own_id)
        let d0 = closest[0].id.distance(&target);
        let d1 = closest[1].id.distance(&target);
        let d2 = closest[2].id.distance(&target);
        assert!(d0 <= d1);
        assert!(d1 <= d2);
    }

    #[test]
    fn closest_nodes_limits_count() {
        let own_id = NodeId::from([0x00; 20]);
        let mut rt = RoutingTable::new(own_id);

        for i in 0..10u8 {
            let mut bytes = [0u8; 20];
            bytes[0] = 0x80;
            bytes[19] = i + 1;
            rt.apply(RoutingEvent::NodeResponded {
                id: NodeId::from(bytes),
                addr: make_addr(6881 + i as u16),
            });
        }

        let closest = rt.closest_nodes(&own_id, 3);
        assert_eq!(closest.len(), 3);
    }

    #[test]
    fn buckets_needing_refresh() {
        let own_id = NodeId::from([0x00; 20]);
        let old_time = Instant::now() - Duration::from_secs(20 * 60);
        let mut rt = RoutingTable::new_with_time(own_id, old_time);

        // All buckets should need refresh since they were created 20 min ago
        let now = Instant::now();
        let stale = rt.buckets_needing_refresh_at(Duration::from_secs(15 * 60), now);
        assert_eq!(stale, [0]);

        // Touch one bucket by inserting a node
        let node_id = id_at_distance(&own_id, 0);
        rt.apply_at(
            RoutingEvent::NodeResponded {
                id: node_id,
                addr: make_addr(6881),
            },
            now,
        );

        let stale = rt.buckets_needing_refresh_at(Duration::from_secs(15 * 60), now);
        assert!(stale.is_empty());
    }

    #[test]
    fn own_id_ignored() {
        let own_id = NodeId::from([0x42; 20]);
        let mut rt = RoutingTable::new(own_id);

        let actions = rt.apply(RoutingEvent::NodeResponded {
            id: own_id,
            addr: make_addr(6881),
        });

        assert!(actions.is_empty());
        assert_eq!(rt.len(), 0);
    }

    #[test]
    fn empty_table() {
        let rt = RoutingTable::new(NodeId::from([0; 20]));
        assert!(rt.is_empty());
        assert_eq!(rt.len(), 0);
        assert!(rt.closest_nodes(&NodeId::from([0xFF; 20]), K).is_empty());
    }

    #[test]
    fn node_response_resets_fail_count() {
        let own_id = NodeId::from([0x00; 20]);
        let mut rt = RoutingTable::new(own_id);
        let node_id = id_at_distance(&own_id, 0);

        rt.apply(RoutingEvent::NodeResponded {
            id: node_id,
            addr: make_addr(6881),
        });

        // Fail twice
        rt.apply(RoutingEvent::NodeFailed {
            id: node_id,
            addr: make_addr(6881),
        });
        rt.apply(RoutingEvent::NodeFailed {
            id: node_id,
            addr: make_addr(6881),
        });
        assert_eq!(rt.len(), 1);

        // Response resets fail count
        rt.apply(RoutingEvent::NodeResponded {
            id: node_id,
            addr: make_addr(6881),
        });

        // Fail twice more — should still be there since count was reset
        rt.apply(RoutingEvent::NodeFailed {
            id: node_id,
            addr: make_addr(6881),
        });
        rt.apply(RoutingEvent::NodeFailed {
            id: node_id,
            addr: make_addr(6881),
        });
        assert_eq!(rt.len(), 1);
    }

    // -- Replacement cache tests --

    #[test]
    fn replacement_promoted_on_node_removal() {
        let own_id = NodeId::from([0x00; 20]);
        let now = Instant::now();
        let mut rt = RoutingTable::new_with_time(own_id, now);

        // Fill a bucket
        let mut node_ids = Vec::new();
        for i in 0..K {
            let mut dist = [0u8; 20];
            dist[0] = 0x80;
            dist[19] = i as u8 + 1;
            let mut id_bytes = [0u8; 20];
            for j in 0..20 {
                id_bytes[j] = own_id.as_bytes()[j] ^ dist[j];
            }
            let id = NodeId::from(id_bytes);
            node_ids.push(id);
            rt.apply_at(
                RoutingEvent::NodeResponded {
                    id,
                    addr: make_addr(6881 + i as u16),
                },
                now,
            );
        }

        // Add a replacement candidate (bucket is full of good nodes)
        let mut repl_dist = [0u8; 20];
        repl_dist[0] = 0x80;
        repl_dist[19] = 0xFE;
        let mut repl_bytes = [0u8; 20];
        for j in 0..20 {
            repl_bytes[j] = own_id.as_bytes()[j] ^ repl_dist[j];
        }
        let replacement_id = NodeId::from(repl_bytes);
        rt.apply_at(
            RoutingEvent::NodeResponded {
                id: replacement_id,
                addr: make_addr(7777),
            },
            now,
        );

        assert_eq!(rt.len(), K);
        let bucket_idx = rt.bucket_index(&replacement_id);
        assert_eq!(rt.bucket_replacements(bucket_idx).len(), 1);

        // Kill the first node (3 failures)
        for _ in 0..3 {
            rt.apply_at(
                RoutingEvent::NodeFailed {
                    id: node_ids[0],
                    addr: make_addr(6881),
                },
                now,
            );
        }

        // Replacement should have been promoted
        assert_eq!(rt.len(), K); // still K (promoted from cache)
        assert!(
            rt.bucket_nodes(bucket_idx)
                .iter()
                .any(|n| n.id == replacement_id)
        );
        assert_eq!(rt.bucket_replacements(bucket_idx).len(), 0);
    }

    #[test]
    fn replacement_cache_updates_on_response() {
        let own_id = NodeId::from([0x00; 20]);
        let now = Instant::now();
        let mut rt = RoutingTable::new_with_time(own_id, now);

        // Fill a bucket
        for i in 0..K {
            let mut dist = [0u8; 20];
            dist[0] = 0x80;
            dist[19] = i as u8 + 1;
            let mut id_bytes = [0u8; 20];
            for j in 0..20 {
                id_bytes[j] = own_id.as_bytes()[j] ^ dist[j];
            }
            rt.apply_at(
                RoutingEvent::NodeResponded {
                    id: NodeId::from(id_bytes),
                    addr: make_addr(6881 + i as u16),
                },
                now,
            );
        }

        // Add a replacement
        let mut repl_dist = [0u8; 20];
        repl_dist[0] = 0x80;
        repl_dist[19] = 0xFE;
        let mut repl_bytes = [0u8; 20];
        for j in 0..20 {
            repl_bytes[j] = own_id.as_bytes()[j] ^ repl_dist[j];
        }
        let replacement_id = NodeId::from(repl_bytes);
        rt.apply_at(
            RoutingEvent::NodeResponded {
                id: replacement_id,
                addr: make_addr(7777),
            },
            now,
        );

        let bucket_idx = rt.bucket_index(&replacement_id);

        // Update the replacement's address
        let later = now + Duration::from_secs(60);
        rt.apply_at(
            RoutingEvent::NodeResponded {
                id: replacement_id,
                addr: make_addr(8888),
            },
            later,
        );

        // Replacement should be updated
        let repls = rt.bucket_replacements(bucket_idx);
        assert_eq!(repls.len(), 1);
        assert_eq!(repls[0].addr.port(), 8888);
    }

    // -- Node status threshold tests --

    #[test]
    fn node_status_thresholds() {
        let now = Instant::now();

        // Good: recent, no failures
        let good = NodeEntry {
            id: NodeId::from([0x01; 20]),
            addr: make_addr(1),
            last_seen: now,
            fail_count: 0,
        };
        assert_eq!(good.status(now), NodeStatus::Good);

        // Questionable: stale (> 15 min)
        let stale = NodeEntry {
            id: NodeId::from([0x02; 20]),
            addr: make_addr(2),
            last_seen: now - Duration::from_secs(16 * 60),
            fail_count: 0,
        };
        assert_eq!(stale.status(now), NodeStatus::Questionable);

        // Questionable: one failure (try once more)
        let one_fail = NodeEntry {
            id: NodeId::from([0x03; 20]),
            addr: make_addr(3),
            last_seen: now,
            fail_count: 1,
        };
        assert_eq!(one_fail.status(now), NodeStatus::Questionable);

        // Bad: two or more failures
        let two_fail = NodeEntry {
            id: NodeId::from([0x04; 20]),
            addr: make_addr(4),
            last_seen: now,
            fail_count: 2,
        };
        assert_eq!(two_fail.status(now), NodeStatus::Bad);
    }

    // -- random_id_in_bucket tests --

    #[test]
    fn splits_follow_our_prefix_and_refresh_ids_fall_in_their_bucket() {
        let own = NodeId::from([0; 20]);
        let mut rt = RoutingTable::new(own);
        for n in 0..=K {
            let mut bytes = [0; 20];
            bytes[0] = 0b0001_0000;
            bytes[19] = n as u8;
            rt.apply(RoutingEvent::NodeResponded {
                id: NodeId::from(bytes),
                addr: make_addr(6881 + n as u16),
            });
        }
        assert_eq!(rt.buckets.len(), 5);
        assert_eq!(rt.bucket_nodes(3).len(), K);
        assert_eq!(rt.bucket_replacements(3).len(), 1);
        for idx in 0..rt.buckets.len() {
            assert_eq!(rt.bucket_index(&rt.random_id_in_bucket(idx)), idx);
        }
    }

    #[test]
    fn no_referral_without_a_recent_exchange_at_the_verified_endpoint() {
        let own = NodeId::from([0; 20]);
        let id = NodeId::from([0xa5; 20]);
        let addr = make_addr(4040);
        let mut rt = RoutingTable::new(own);
        let then = Instant::now() - Duration::from_secs(16 * 60);
        rt.apply_at(RoutingEvent::NodeResponded { id, addr }, then);
        rt.apply(RoutingEvent::NodeQueried {
            id,
            addr: make_addr(4041),
        });
        assert!(rt.closest_nodes(&id, K).is_empty());
        assert_eq!(rt.lookup_seeds(&id), [(id, addr)]);
        rt.apply(RoutingEvent::NodeQueried { id, addr });
        assert_eq!(rt.closest_nodes(&id, K)[0].addr, addr);
        rt.apply(RoutingEvent::NodeFailed { id, addr });
        rt.apply(RoutingEvent::NodeFailed { id, addr });
        assert!(rt.lookup_seeds(&id).is_empty());
        assert!(rt.closest_nodes(&id, K).is_empty());
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0005_bucket() {
        use serde_json::json;
        let own = NodeId::from([0; 20]);
        let contact = |n: u8| NodeId::from([if n == 0 { 1 } else { 0x80 | n }; 20]);
        let response = |n: u8| RoutingEvent::NodeResponded {
            id: contact(n),
            addr: make_addr(6881 + u16::from(n)),
        };
        let observe = |table: &RoutingTable| {
            let good: Vec<_> = table
                .closest_nodes(&own, 10)
                .into_iter()
                .map(|entry| entry.addr.port() - 6881)
                .collect();
            json!({"split":table.buckets.len() == 2, "spare":!table.bucket_replacements(0).is_empty(),
                "suspect":good.len() < table.len(), "good":good})
        };
        for steps in [
            &[
                "query",
                "challenge",
                "miss",
                "recover",
                "miss",
                "miss",
                "near",
            ][..],
            &["near", "challenge", "miss", "miss"],
        ] {
            let mut table = RoutingTable::new(own);
            for n in 1..=8 {
                table.apply(response(n));
            }
            let mut trace = vec![json!({"state":observe(&table)})];
            for step in steps {
                let event = match *step {
                    "query" => RoutingEvent::NodeQueried {
                        id: contact(9),
                        addr: make_addr(6890),
                    },
                    "near" => response(0),
                    "challenge" => response(9),
                    "miss" => RoutingEvent::NodeFailed {
                        id: contact(1),
                        addr: make_addr(6882),
                    },
                    "recover" => response(1),
                    _ => unreachable!(),
                };
                table.apply(event);
                trace.push(json!({"action":step,"state":observe(&table)}));
            }
            crate::bep::conformance::trace_model("bep_0005_bucket", 5, trace);
        }
    }
}
