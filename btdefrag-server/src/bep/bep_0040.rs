//! BEP 40. Rank peers inside a torrent using the local listening endpoint
//! visible to that peer. The caller supplies corroborated external addresses.
use crc::{CRC_32_ISCSI, Crc};
use std::cmp::Reverse;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

const CASTAGNOLI: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub struct Rank(u32);

/// The addresses are octets in network order. At least the first differing
/// octet remains visible, so masking cannot reverse their relative order.
struct Pair<const N: usize>([u8; N], [u8; N]);

impl<const N: usize> Pair<N> {
    fn masked(mut self, minimum: usize) -> Self {
        let prefix = self
            .0
            .iter()
            .zip(&self.1)
            .take_while(|(a, b)| a == b)
            .count();
        let visible = minimum.max(prefix + 1);
        for octets in [&mut self.0, &mut self.1] {
            for byte in octets.iter_mut().skip(visible) {
                *byte &= 0x55;
            }
        }
        self
    }

    fn rank(self) -> Rank {
        let mut digest = CASTAGNOLI.digest();
        digest.update(&self.0.min(self.1));
        digest.update(&self.0.max(self.1));
        Rank(digest.finalize())
    }
}

/// A swarm's address observations are independent for IPv4 and IPv6.
/// A lone peer's BEP 10 `yourip` claim is insufficient evidence.
#[derive(Clone, Copy, Debug)]
pub struct PeerPriority {
    listen_port: Option<std::num::NonZeroU16>,
    ipv4: Option<Ipv4Addr>,
    ipv6: Option<Ipv6Addr>,
}

impl PeerPriority {
    pub fn new(listen_port: u16) -> Self {
        Self {
            listen_port: std::num::NonZeroU16::new(listen_port),
            ipv4: None,
            ipv6: None,
        }
    }

    pub fn observed(self, external: IpAddr) -> Self {
        match external.to_canonical() {
            ip if ip.is_unspecified() || ip.is_multicast() => self,
            IpAddr::V4(ip) if ip.is_broadcast() => self,
            IpAddr::V4(ip) => Self {
                ipv4: Some(ip),
                ..self
            },
            IpAddr::V6(ip) => Self {
                ipv6: Some(ip),
                ..self
            },
        }
    }

    /// Port zero means the inbound peer's listening port is still unknown.
    /// Never substitute the ephemeral source port for a missing listening port.
    pub fn rank(&self, peer: SocketAddr) -> Option<Rank> {
        match peer.ip().to_canonical() {
            IpAddr::V4(other) => {
                let us = self.ipv4?;
                if us != other {
                    return Some(Pair(us.octets(), other.octets()).masked(2).rank());
                }
            }
            IpAddr::V6(other) => {
                let us = self.ipv6?;
                if us != other {
                    return Some(Pair(us.octets(), other.octets()).masked(6).rank());
                }
            }
        }
        self.listen_port
            .zip(std::num::NonZeroU16::new(peer.port()))
            .map(|(listen_port, peer_port)| {
                Pair(
                    listen_port.get().to_be_bytes(),
                    peer_port.get().to_be_bytes(),
                )
                .rank()
            })
    }

    /// Prefer larger values. Ties retain discovery order. An address family
    /// with no external observation retains its share of connection attempts.
    pub fn prioritized(&self, candidates: impl IntoIterator<Item = SocketAddr>) -> Vec<SocketAddr> {
        let mut peers: Vec<_> = candidates.into_iter().collect();
        let mut positions = Vec::new();
        let mut known = Vec::new();
        for (i, &peer) in peers.iter().enumerate() {
            if let Some(rank) = self.rank(peer) {
                positions.push(i);
                known.push((Reverse(rank), peer));
            }
        }
        known.sort_by_key(|&(rank, _)| rank);
        for (index, (_, peer)) in positions.into_iter().zip(known) {
            peers[index] = peer;
        }
        peers
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const LOCAL4: &str = "123.213.32.10";
    const LOCAL6: &str = "2001:db8:1234:aabb:ccdd:eeff:abcd:ef01";
    const LISTENER: u16 = 6881;

    fn endpoint(ip: &str, port: u16) -> SocketAddr {
        SocketAddr::new(ip.parse().unwrap(), port)
    }

    fn priorities() -> PeerPriority {
        PeerPriority::new(LISTENER)
            .observed(LOCAL4.parse().unwrap())
            .observed(LOCAL6.parse().unwrap())
    }

    #[test]
    fn published_and_masked_ties_preserve_discovery_order() {
        let local = priorities();
        let distant = endpoint("98.76.54.32", 5555);
        let neighbor = endpoint("123.213.32.234", 23456);
        let masked = endpoint("98.76.156.34", 7684);
        assert_eq!(local.rank(distant), Some(Rank(0xec2d7224)));
        assert_eq!(local.rank(neighbor), Some(Rank(0x99568189)));
        assert_eq!(local.rank(masked), local.rank(distant));
        for (a, b) in [(distant, masked), (masked, distant)] {
            assert_eq!(local.prioritized([neighbor, a, b]), [a, b, neighbor]);
        }
        assert_eq!(
            local.rank(endpoint("::ffff:98.76.54.32", 0)),
            local.rank(distant)
        );
    }

    #[test]
    fn unknown_families_and_missing_same_address_ports_keep_their_slots() {
        let v4 = LOCAL4.parse().unwrap();
        let local = PeerPriority::new(LISTENER).observed(v4);
        let unknown = endpoint(LOCAL6, 51413);
        let pending = endpoint(LOCAL4, 0);
        let high = endpoint("98.76.54.32", 6881);
        let low = endpoint("123.213.32.234", 6881);
        assert_eq!(local.rank(pending), None);
        assert_eq!(local.rank(unknown), None);
        assert_eq!(
            local.prioritized([low, pending, unknown, high]),
            [high, pending, unknown, low]
        );
        assert_eq!(
            PeerPriority::new(0)
                .observed(v4)
                .rank(endpoint(LOCAL4, 51413)),
            None
        );
        for bad in ["0.0.0.0", "255.255.255.255", "::", "224.0.0.1", "ff02::1"] {
            let observed = local.observed(bad.parse().unwrap());
            assert_eq!(observed.rank(high), local.rank(high));
            assert_eq!(observed.rank(unknown), None);
        }
    }

    #[test]
    fn same_address_ports_are_unsigned_network_order_in_either_family() {
        let ports = [1u16, 255, 256, 6881, 32767, 32768, 51413, 65535];
        for ip in [LOCAL4, LOCAL6] {
            for left in ports {
                let local = PeerPriority::new(left).observed(ip.parse().unwrap());
                for right in ports {
                    let mut sorted = [left, right];
                    sorted.sort_unstable();
                    let bytes = sorted.map(u16::to_be_bytes);
                    assert_eq!(
                        local.rank(endpoint(ip, right)),
                        Some(Rank(CASTAGNOLI.checksum(bytes.as_flattened())))
                    );
                }
            }
        }
    }

    #[test]
    fn every_prefix_boundary_keeps_the_first_difference_and_hides_alternating_suffix_bits() {
        fn check<const N: usize>(base: [u8; N], minimum: usize)
        where
            IpAddr: From<[u8; N]>,
        {
            let local = PeerPriority::new(LISTENER).observed(base.into());
            for first in 0..N {
                let mut remote = base;
                remote[first] ^= 2;
                let peer = SocketAddr::new(remote.into(), 9999);
                let control = local.rank(peer).unwrap();
                assert_eq!(
                    PeerPriority::new(9999)
                        .observed(peer.ip())
                        .rank(SocketAddr::new(base.into(), LISTENER)),
                    Some(control)
                );
                for offset in first + 1..N {
                    for bit in 0..8 {
                        let mut changed = remote;
                        changed[offset] ^= 1 << bit;
                        let rank = local.rank(SocketAddr::new(changed.into(), 5555)).unwrap();
                        let hidden = offset >= minimum && bit % 2 == 1;
                        assert_eq!(rank == control, hidden, "{peer} byte {offset} bit {bit}");
                    }
                }
            }
        }
        check(LOCAL4.parse::<Ipv4Addr>().unwrap().octets(), 2);
        check(LOCAL6.parse::<Ipv6Addr>().unwrap().octets(), 6);
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0040() {
        let peers = [
            "98.76.54.32",
            "123.213.32.234",
            "123.213.255.238",
            LOCAL4,
            "2001:db8:1:ffff:ffff:ffff:ffff:ffff",
            "2001:db8:1234:7fff:ffff:ffff:ffff:ffff",
            "2001:db8:1234:aa7f:ffff:ffff:ffff:ffff",
            "2001:db8:1234:aabb:ccdd:eeff:abcd:ef00",
            LOCAL6,
            "98.76.156.34",
        ]
        .map(|ip| endpoint(ip, 51413));
        let observe = |local: PeerPriority, left: SocketAddr, right: SocketAddr| {
            let home = endpoint(if left.is_ipv4() { LOCAL4 } else { LOCAL6 }, LISTENER);
            let remote = PeerPriority::new(left.port());
            let remote = if local.rank(left).is_some() {
                remote.observed(left.ip())
            } else {
                remote
            };
            let score = |rank: Option<Rank>| rank.map_or(-1, |rank| i64::from(rank.0));
            json!({"first":score(local.rank(left)), "reverse":score(remote.rank(home)),
                "second":score(local.rank(right)),"keep_first":local.prioritized([left,right])[0]==left})
        };
        let mut run =
            vec![json!({"state": observe(PeerPriority::new(LISTENER),peers[1],peers[0])})];
        for (i, &a) in peers.iter().enumerate() {
            for (j, &b) in peers.iter().enumerate() {
                run.push(
                    json!({"action":"compare","args":[i,j],"state":observe(priorities(),a,b)}),
                );
            }
        }
        crate::bep::conformance::trace(40, run);
    }
}
