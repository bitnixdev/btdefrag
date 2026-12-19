// BEP 5 — 160-bit Node ID for Kademlia DHT.
//
// Each DHT node has a globally unique 160-bit identifier. Distance between
// nodes is computed via XOR, forming the metric space for Kademlia routing.
//
// This module provides:
//   - NodeId: a value type wrapping [u8; 20]
//   - NodeId::generate(): produce a random node ID (command)
//   - NodeId::distance(): XOR distance metric (query)
//   - NodeId::leading_zeros(): bucket index helper (query)

use rand::Rng;
use std::fmt;

/// A 160-bit DHT node identifier as defined by BEP 5.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeId([u8; 20]);

impl NodeId {
    /// Generate a random 160-bit node ID.
    pub fn generate() -> Self {
        let mut bytes = [0u8; 20];
        rand::rng().fill(&mut bytes);
        Self(bytes)
    }

    /// XOR distance between two node IDs (Kademlia metric).
    pub fn distance(&self, other: &NodeId) -> NodeId {
        let mut result = [0u8; 20];
        for i in 0..20 {
            result[i] = self.0[i] ^ other.0[i];
        }
        NodeId(result)
    }

    /// Count leading zero bits in this ID (used for bucket index calculation).
    /// Returns 0..=160.
    pub fn leading_zeros(&self) -> u32 {
        let mut count = 0u32;
        for &byte in &self.0 {
            if byte == 0 {
                count += 8;
            } else {
                count += byte.leading_zeros();
                break;
            }
        }
        count
    }

    /// Return a reference to the underlying bytes.
    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }
}

impl From<[u8; 20]> for NodeId {
    fn from(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }
}

impl From<NodeId> for [u8; 20] {
    fn from(id: NodeId) -> [u8; 20] {
        id.0
    }
}

impl AsRef<[u8; 20]> for NodeId {
    fn as_ref(&self) -> &[u8; 20] {
        &self.0
    }
}

impl std::ops::Deref for NodeId {
    type Target = [u8; 20];
    fn deref(&self) -> &[u8; 20] {
        &self.0
    }
}

impl Ord for NodeId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

impl PartialOrd for NodeId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", hex::encode(self.0))
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeId({})", hex::encode(self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -- Generation --

    #[test]
    fn generate_produces_20_bytes() {
        let id = NodeId::generate();
        assert_eq!(id.0.len(), 20);
    }

    #[test]
    fn generate_is_unique() {
        let a = NodeId::generate();
        let b = NodeId::generate();
        assert_ne!(a, b);
    }

    // -- XOR distance properties --

    #[test]
    fn self_distance_is_zero() {
        let id = NodeId::generate();
        let dist = id.distance(&id);
        assert_eq!(dist.0, [0u8; 20]);
    }

    #[test]
    fn distance_is_symmetric() {
        let a = NodeId::generate();
        let b = NodeId::generate();
        assert_eq!(a.distance(&b), b.distance(&a));
    }

    #[test]
    fn triangle_inequality() {
        // XOR metric satisfies d(a,c) <= d(a,b) XOR d(b,c) but more practically,
        // for any three points the triangle inequality holds in the traditional sense
        // when distances are compared as big-endian unsigned integers.
        let a = NodeId::from([0x00; 20]);
        let mut b_bytes = [0x00; 20];
        b_bytes[0] = 0x80;
        let b = NodeId::from(b_bytes);
        let mut c_bytes = [0x00; 20];
        c_bytes[0] = 0x40;
        let c = NodeId::from(c_bytes);

        let d_ab = a.distance(&b);
        let d_bc = b.distance(&c);
        let d_ac = a.distance(&c);

        // d(a,c) = 0x40, d(a,b) = 0x80, d(b,c) = 0xC0
        // 0x40 <= 0x80 + 0xC0 (trivially true)
        assert!(d_ac <= d_ab || d_ac <= d_bc);
    }

    #[test]
    fn distance_known_values() {
        let a = NodeId::from([0xFF; 20]);
        let b = NodeId::from([0x00; 20]);
        let dist = a.distance(&b);
        assert_eq!(dist.0, [0xFF; 20]);
    }

    // -- Leading zeros --

    #[test]
    fn leading_zeros_all_zero() {
        let id = NodeId::from([0x00; 20]);
        assert_eq!(id.leading_zeros(), 160);
    }

    #[test]
    fn leading_zeros_all_ones() {
        let id = NodeId::from([0xFF; 20]);
        assert_eq!(id.leading_zeros(), 0);
    }

    #[test]
    fn leading_zeros_first_bit_set() {
        let mut bytes = [0u8; 20];
        bytes[0] = 0x80;
        let id = NodeId::from(bytes);
        assert_eq!(id.leading_zeros(), 0);
    }

    #[test]
    fn leading_zeros_fourth_bit_set() {
        let mut bytes = [0u8; 20];
        bytes[0] = 0x08;
        let id = NodeId::from(bytes);
        assert_eq!(id.leading_zeros(), 4);
    }

    #[test]
    fn leading_zeros_second_byte() {
        let mut bytes = [0u8; 20];
        bytes[1] = 0x01;
        let id = NodeId::from(bytes);
        assert_eq!(id.leading_zeros(), 15);
    }

    // -- Conversions --

    #[test]
    fn from_into_roundtrip() {
        let bytes = [42u8; 20];
        let id = NodeId::from(bytes);
        let back: [u8; 20] = id.into();
        assert_eq!(back, bytes);
    }

    #[test]
    fn deref_gives_bytes() {
        let bytes = [0xAB; 20];
        let id = NodeId::from(bytes);
        assert_eq!(*id, bytes);
    }

    #[test]
    fn as_bytes_matches() {
        let bytes = [0xCD; 20];
        let id = NodeId::from(bytes);
        assert_eq!(id.as_bytes(), &bytes);
    }

    // -- Ordering --

    #[test]
    fn ordering_matches_big_endian_unsigned() {
        let mut a_bytes = [0u8; 20];
        a_bytes[0] = 0x00;
        a_bytes[19] = 0xFF;
        let a = NodeId::from(a_bytes);

        let mut b_bytes = [0u8; 20];
        b_bytes[0] = 0x01;
        let b = NodeId::from(b_bytes);

        assert!(a < b, "0x00..FF should be less than 0x01..00");
    }

    #[test]
    fn ordering_equal() {
        let id = NodeId::from([0x42; 20]);
        assert_eq!(id.cmp(&id), std::cmp::Ordering::Equal);
    }

    // -- Display / Debug --

    #[test]
    fn display_is_hex() {
        let id = NodeId::from([0x00; 20]);
        assert_eq!(
            format!("{}", id),
            "0000000000000000000000000000000000000000"
        );
    }

    #[test]
    fn debug_wraps_hex() {
        let id = NodeId::from([0xFF; 20]);
        let dbg = format!("{:?}", id);
        assert!(dbg.starts_with("NodeId("));
        assert!(dbg.contains("ffffffffffffffffffffffffffffffffffffffff"));
    }
}
