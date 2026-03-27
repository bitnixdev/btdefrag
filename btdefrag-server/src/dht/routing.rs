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

use crate::protocol::node_id::NodeId;
use rand::Rng;
use std::net::SocketAddrV4;
use std::time::{Duration, Instant};

/// Maximum number of nodes per bucket (k in Kademlia).
pub const K: usize = 8;

/// Number of buckets (one per bit of the 160-bit address space).
const NUM_BUCKETS: usize = 160;

/// A node entry in a k-bucket.
#[derive(Debug, Clone)]
pub struct NodeEntry {
    pub id: NodeId,
    pub addr: SocketAddrV4,
    pub last_seen: Instant,
    pub fail_count: u32,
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
    /// A node responded to one of our queries (or sent us a query).
    NodeResponded { id: NodeId, addr: SocketAddrV4 },
    /// A query to a node timed out or failed.
    NodeFailed { id: NodeId },
}

/// Actions the caller should take in response to a routing event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutingAction {
    /// Ping this node to determine if it's still alive (for bucket eviction).
    PingNode { id: NodeId, addr: SocketAddrV4 },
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

    fn find_replacement(&self, id: &NodeId) -> Option<usize> {
        self.replacements.iter().position(|n| n.id == *id)
    }

    /// Add or update a node in the replacement cache. Keeps most-recently-seen at the end.
    fn add_replacement(&mut self, id: NodeId, addr: SocketAddrV4, now: Instant) {
        if let Some(pos) = self.find_replacement(&id) {
            self.replacements[pos].last_seen = now;
            self.replacements[pos].addr = addr;
            self.replacements[pos].fail_count = 0;
            let entry = self.replacements.remove(pos);
            self.replacements.push(entry);
        } else {
            if self.replacements.len() >= K {
                self.replacements.remove(0); // evict oldest
            }
            self.replacements.push(NodeEntry {
                id,
                addr,
                last_seen: now,
                fail_count: 0,
            });
        }
    }

    /// Promote the most recently seen replacement into the bucket.
    fn promote_replacement(&mut self, now: Instant) -> bool {
        if let Some(entry) = self.replacements.pop() {
            self.nodes.push(entry);
            self.touch(now);
            true
        } else {
            false
        }
    }
}

/// BEP 5 Kademlia routing table.
pub struct RoutingTable {
    own_id: NodeId,
    buckets: Vec<KBucket>,
}

impl RoutingTable {
    pub fn new(own_id: NodeId) -> Self {
        let now = Instant::now();
        let buckets = (0..NUM_BUCKETS).map(|_| KBucket::new(now)).collect();
        Self { own_id, buckets }
    }

    #[cfg(test)]
    fn new_with_time(own_id: NodeId, now: Instant) -> Self {
        let buckets = (0..NUM_BUCKETS).map(|_| KBucket::new(now)).collect();
        Self { own_id, buckets }
    }

    /// Return our own node ID.
    pub fn own_id(&self) -> &NodeId {
        &self.own_id
    }

    /// Return the bucket index for a given node ID (based on XOR distance).
    fn bucket_index(&self, id: &NodeId) -> usize {
        let dist = self.own_id.distance(id);
        let lz = dist.leading_zeros() as usize;
        // Bucket 0 = farthest (leading_zeros = 0), bucket 159 = closest
        // Clamp: if distance is 0 (self), use bucket 159
        if lz >= NUM_BUCKETS {
            NUM_BUCKETS - 1
        } else {
            NUM_BUCKETS - 1 - lz
        }
    }

    /// Apply a routing event and return any actions the caller should take.
    pub fn apply(&mut self, event: RoutingEvent) -> Vec<RoutingAction> {
        self.apply_at(event, Instant::now())
    }

    fn apply_at(&mut self, event: RoutingEvent, now: Instant) -> Vec<RoutingAction> {
        match event {
            RoutingEvent::NodeResponded { id, addr } => {
                if id == self.own_id {
                    return vec![];
                }
                let idx = self.bucket_index(&id);
                let bucket = &mut self.buckets[idx];
                bucket.touch(now);

                // Also update replacement cache if present there
                if let Some(rpos) = bucket.find_replacement(&id) {
                    bucket.replacements[rpos].last_seen = now;
                    bucket.replacements[rpos].addr = addr;
                    bucket.replacements[rpos].fail_count = 0;
                }

                if let Some(pos) = bucket.find_node(&id) {
                    // Known node: update last_seen, move to end (most recently seen)
                    bucket.nodes[pos].last_seen = now;
                    bucket.nodes[pos].addr = addr;
                    bucket.nodes[pos].fail_count = 0;
                    let node = bucket.nodes.remove(pos);
                    bucket.nodes.push(node);
                    vec![]
                } else if bucket.nodes.len() < K {
                    // Bucket not full: insert
                    bucket.nodes.push(NodeEntry {
                        id,
                        addr,
                        last_seen: now,
                        fail_count: 0,
                    });
                    vec![]
                } else {
                    // Bucket full: find the first bad node to replace
                    let bad_pos = bucket
                        .nodes
                        .iter()
                        .position(|n| n.status(now) == NodeStatus::Bad);

                    if let Some(pos) = bad_pos {
                        // Replace bad node with new good node
                        bucket.nodes.remove(pos);
                        bucket.nodes.push(NodeEntry {
                            id,
                            addr,
                            last_seen: now,
                            fail_count: 0,
                        });
                        vec![]
                    } else {
                        // No bad nodes. Find least-recently-seen questionable node to ping.
                        let questionable_pos = bucket
                            .nodes
                            .iter()
                            .position(|n| n.status(now) == NodeStatus::Questionable);

                        // Store candidate in replacement cache regardless
                        bucket.add_replacement(id, addr, now);

                        if let Some(pos) = questionable_pos {
                            // Ping the questionable node; if it fails, it becomes bad
                            // and will be replaced on the next insertion attempt
                            vec![RoutingAction::PingNode {
                                id: bucket.nodes[pos].id,
                                addr: bucket.nodes[pos].addr,
                            }]
                        } else {
                            // All nodes are good — just keep in replacement cache
                            vec![]
                        }
                    }
                }
            }
            RoutingEvent::NodeFailed { id } => {
                if id == self.own_id {
                    return vec![];
                }
                let idx = self.bucket_index(&id);
                let bucket = &mut self.buckets[idx];
                if let Some(pos) = bucket.find_node(&id) {
                    bucket.nodes[pos].fail_count += 1;
                    // Remove after multiple failures (>= 3 gives "try once more" semantics)
                    if bucket.nodes[pos].fail_count >= 3 {
                        bucket.nodes.remove(pos);
                        // Promote a replacement if available
                        bucket.promote_replacement(now);
                    }
                }
                vec![]
            }
        }
    }

    /// Return the K closest nodes to the target by XOR distance.
    pub fn closest_nodes(&self, target: &NodeId, count: usize) -> Vec<NodeEntry> {
        let mut all_nodes: Vec<&NodeEntry> = self
            .buckets
            .iter()
            .flat_map(|b| b.nodes.iter())
            .collect();

        all_nodes.sort_by_key(|n| n.id.distance(target));
        all_nodes
            .into_iter()
            .take(count)
            .cloned()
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
        // Bucket `i` corresponds to XOR distances with `NUM_BUCKETS - 1 - i` leading zeros.
        let leading_zeros = NUM_BUCKETS - 1 - bucket_idx;

        let mut rng = rand::rng();
        let mut dist = [0u8; 20];

        // Fill with random bytes
        rng.fill(&mut dist);

        if leading_zeros >= 160 {
            // Distance would be 0 — return own ID (shouldn't happen in practice)
            return self.own_id;
        }

        let byte_idx = leading_zeros / 8;
        let bit_idx = 7 - (leading_zeros % 8);

        // Zero out the prefix bytes
        for b in dist.iter_mut().take(byte_idx) {
            *b = 0;
        }

        // Set the target bit and keep only random bits below it
        let lower_mask = if bit_idx == 0 {
            0u8
        } else {
            (1u8 << bit_idx) - 1
        };
        dist[byte_idx] = (1u8 << bit_idx) | (dist[byte_idx] & lower_mask);

        // XOR with own_id to get actual node ID at that distance
        let own = self.own_id.as_bytes();
        let mut result = [0u8; 20];
        for i in 0..20 {
            result[i] = own[i] ^ dist[i];
        }
        NodeId::from(result)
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

    fn make_addr(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), port)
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
        let first_node_id = rt.bucket_nodes(159).first().unwrap().id;
        rt.apply_at(RoutingEvent::NodeFailed { id: first_node_id }, now);
        rt.apply_at(RoutingEvent::NodeFailed { id: first_node_id }, now);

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
        assert!(rt
            .bucket_nodes(159)
            .iter()
            .any(|n| n.id == new_id));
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

        rt.apply(RoutingEvent::NodeFailed { id: node_id });
        assert_eq!(rt.len(), 1); // Still there after 1 failure

        rt.apply(RoutingEvent::NodeFailed { id: node_id });
        assert_eq!(rt.len(), 1); // Still there after 2 failures

        rt.apply(RoutingEvent::NodeFailed { id: node_id });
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
        assert_eq!(stale.len(), NUM_BUCKETS);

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
        assert_eq!(stale.len(), NUM_BUCKETS - 1);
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
        rt.apply(RoutingEvent::NodeFailed { id: node_id });
        rt.apply(RoutingEvent::NodeFailed { id: node_id });
        assert_eq!(rt.len(), 1);

        // Response resets fail count
        rt.apply(RoutingEvent::NodeResponded {
            id: node_id,
            addr: make_addr(6881),
        });

        // Fail twice more — should still be there since count was reset
        rt.apply(RoutingEvent::NodeFailed { id: node_id });
        rt.apply(RoutingEvent::NodeFailed { id: node_id });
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
            rt.apply_at(RoutingEvent::NodeFailed { id: node_ids[0] }, now);
        }

        // Replacement should have been promoted
        assert_eq!(rt.len(), K); // still K (promoted from cache)
        assert!(rt.bucket_nodes(bucket_idx).iter().any(|n| n.id == replacement_id));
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
    fn random_id_in_bucket_lands_in_correct_bucket() {
        let own_id = NodeId::from([0x42; 20]);
        let rt = RoutingTable::new(own_id);

        // Test several bucket indices
        for bucket_idx in [0, 1, 50, 100, 158, 159] {
            let target = rt.random_id_in_bucket(bucket_idx);
            let actual_idx = rt.bucket_index(&target);
            assert_eq!(
                actual_idx, bucket_idx,
                "random_id_in_bucket({}) produced ID in bucket {}",
                bucket_idx, actual_idx
            );
        }
    }

    #[test]
    fn random_id_in_bucket_is_not_deterministic() {
        let own_id = NodeId::from([0x00; 20]);
        let rt = RoutingTable::new(own_id);

        let a = rt.random_id_in_bucket(80);
        let b = rt.random_id_in_bucket(80);
        // Extremely unlikely to be equal with random lower bits
        assert_ne!(a, b);
    }
}
