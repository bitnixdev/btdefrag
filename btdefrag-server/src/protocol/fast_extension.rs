// BEP 6 Allowed Fast Set — deterministic set of piece indices a peer
// may request even while choked.

use sha1::{Digest, Sha1};
use std::net::Ipv4Addr;

pub struct AllowedFastSet {
    pieces: Vec<u32>,
}

impl AllowedFastSet {
    /// Generate the allowed fast set per BEP 6 algorithm.
    ///
    /// - `k`: desired number of pieces in the set
    /// - `num_pieces`: total pieces in the torrent
    /// - `infohash`: 20-byte torrent info hash
    /// - `peer_ip`: peer's IPv4 address
    pub fn generate(k: usize, num_pieces: u32, infohash: &[u8; 20], peer_ip: Ipv4Addr) -> Self {
        if num_pieces == 0 {
            return Self { pieces: Vec::new() };
        }

        let effective_k = k.min(num_pieces as usize);
        let mut pieces = Vec::with_capacity(effective_k);

        // Step 1: x = (ip & 0xFFFFFF00) as 4 big-endian bytes ++ infohash (24 bytes)
        let ip_u32 = u32::from(peer_ip);
        let masked = ip_u32 & 0xFFFFFF00;
        let mut x = Vec::with_capacity(24);
        x.extend_from_slice(&masked.to_be_bytes());
        x.extend_from_slice(infohash);

        // Loop until we have enough unique indices
        while pieces.len() < effective_k {
            // Step 3: x = SHA1(x)
            let mut hasher = Sha1::new();
            hasher.update(&x);
            let hash = hasher.finalize();
            x = hash.to_vec();

            // Steps 4-9: extract up to 5 indices per hash
            for i in 0..5 {
                if pieces.len() >= effective_k {
                    break;
                }
                let j = i * 4;
                let y = u32::from_be_bytes([x[j], x[j + 1], x[j + 2], x[j + 3]]);
                let index = y % num_pieces;
                if !pieces.contains(&index) {
                    pieces.push(index);
                }
            }
        }

        Self { pieces }
    }

    #[cfg(test)]
    pub fn from_pieces(pieces: Vec<u32>) -> Self {
        Self { pieces }
    }

    pub fn pieces(&self) -> &[u32] {
        &self.pieces
    }

    pub fn contains(&self, piece: u32) -> bool {
        self.pieces.contains(&piece)
    }

    pub fn len(&self) -> usize {
        self.pieces.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_test_vector_k7() {
        let infohash = [0xAA; 20];
        let ip = Ipv4Addr::new(80, 4, 4, 200);
        let set = AllowedFastSet::generate(7, 1313, &infohash, ip);
        assert_eq!(set.pieces(), &[1059, 431, 808, 1217, 287, 376, 1188]);
    }

    #[test]
    fn spec_test_vector_k9() {
        let infohash = [0xAA; 20];
        let ip = Ipv4Addr::new(80, 4, 4, 200);
        let set = AllowedFastSet::generate(9, 1313, &infohash, ip);
        assert_eq!(
            set.pieces(),
            &[1059, 431, 808, 1217, 287, 376, 1188, 353, 508]
        );
    }

    #[test]
    fn ip_masking_same_subnet() {
        let infohash = [0xBB; 20];
        let ip1 = Ipv4Addr::new(10, 0, 1, 50);
        let ip2 = Ipv4Addr::new(10, 0, 1, 200);
        let set1 = AllowedFastSet::generate(10, 1000, &infohash, ip1);
        let set2 = AllowedFastSet::generate(10, 1000, &infohash, ip2);
        assert_eq!(set1.pieces(), set2.pieces());
    }

    #[test]
    fn ip_masking_different_subnet() {
        let infohash = [0xBB; 20];
        let ip1 = Ipv4Addr::new(10, 0, 1, 50);
        let ip2 = Ipv4Addr::new(10, 0, 2, 50);
        let set1 = AllowedFastSet::generate(10, 1000, &infohash, ip1);
        let set2 = AllowedFastSet::generate(10, 1000, &infohash, ip2);
        assert_ne!(set1.pieces(), set2.pieces());
    }

    #[test]
    fn single_piece_torrent() {
        let infohash = [0xCC; 20];
        let ip = Ipv4Addr::new(1, 2, 3, 4);
        let set = AllowedFastSet::generate(10, 1, &infohash, ip);
        assert_eq!(set.len(), 1);
        assert_eq!(set.pieces(), &[0]);
    }

    #[test]
    fn contains_query() {
        let set = AllowedFastSet::from_pieces(vec![5, 10, 15]);
        assert!(set.contains(5));
        assert!(set.contains(10));
        assert!(set.contains(15));
        assert!(!set.contains(0));
        assert!(!set.contains(6));
    }

    #[test]
    fn empty_k_zero() {
        let infohash = [0xDD; 20];
        let ip = Ipv4Addr::new(1, 2, 3, 4);
        let set = AllowedFastSet::generate(0, 100, &infohash, ip);
        assert!(set.is_empty());
        assert_eq!(set.len(), 0);
    }

    #[test]
    fn no_duplicates() {
        let infohash = [0xEE; 20];
        let ip = Ipv4Addr::new(192, 168, 1, 1);
        let set = AllowedFastSet::generate(50, 500, &infohash, ip);
        let mut seen = std::collections::HashSet::new();
        for &p in set.pieces() {
            assert!(seen.insert(p), "duplicate piece index {p}");
        }
    }

    #[test]
    fn k_larger_than_pieces() {
        let infohash = [0xFF; 20];
        let ip = Ipv4Addr::new(1, 1, 1, 1);
        let set = AllowedFastSet::generate(20, 5, &infohash, ip);
        assert_eq!(set.len(), 5);
        let mut sorted = set.pieces().to_vec();
        sorted.sort();
        assert_eq!(sorted, vec![0, 1, 2, 3, 4]);
    }
}
