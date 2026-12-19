//! BEP 7 dual-stack tracker announces and compact IPv6 peer lists.
use crate::tracker::AnnounceResponse;
use anyhow::{Context, Result};
use log::warn;
use std::collections::HashSet;
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};

/// One destination per family. A successful lookup always has a destination.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TrackerAddresses {
    Single(SocketAddr),
    Dual { ipv4: SocketAddr, ipv6: SocketAddr },
}

impl TrackerAddresses {
    fn first_per_family(addresses: impl IntoIterator<Item = SocketAddr>) -> Option<Self> {
        let mut addresses = addresses.into_iter();
        let first = addresses.next()?;
        let other = addresses.find(|addr| addr.is_ipv4() != first.is_ipv4());
        Some(match other {
            None => Self::Single(first),
            Some(ipv6) if first.is_ipv4() => Self::Dual { ipv4: first, ipv6 },
            Some(ipv4) => Self::Dual { ipv4, ipv6: first },
        })
    }

    pub(crate) fn http(url: &str) -> Result<Self> {
        use std::net::ToSocketAddrs;
        let url = reqwest::Url::parse(url).context("failed to parse tracker URL")?;
        let host = url.host_str().context("tracker URL has no host")?;
        let port = url.port_or_known_default().unwrap_or(80);
        let addresses = format!("{host}:{port}")
            .to_socket_addrs()
            .context("DNS resolution failed for tracker")?;
        Self::first_per_family(addresses).context("tracker has no resolvable addresses")
    }

    pub(crate) async fn udp(host: &str, port: u16) -> Result<Self> {
        let addresses = tokio::net::lookup_host(format!("{host}:{port}"))
            .await
            .context("DNS resolution failed for UDP tracker")?;
        Self::first_per_family(addresses).context("no addresses resolved for UDP tracker")
    }

    /// Preserve IPv4-first response order. Either family may fail independently.
    /// If both fail, return the last error.
    pub(crate) async fn announce<F: Future<Output = Result<AnnounceResponse>>>(
        self,
        mut send: impl FnMut(SocketAddr) -> F,
    ) -> Result<AnnounceResponse> {
        match self {
            Self::Single(addr) => send(addr).await,
            Self::Dual { ipv4, ipv6 } => {
                let first = send(ipv4)
                    .await
                    .inspect_err(|e| warn!("BEP 7: IPv4 announce failed: {e:#}"));
                let second = send(ipv6)
                    .await
                    .inspect_err(|e| warn!("BEP 7: IPv6 announce failed: {e:#}"));
                match (first, second) {
                    (Ok(a), Ok(b)) => Ok(a.merge(b)),
                    (Ok(a), Err(_)) => Ok(a),
                    (Err(_), b) => b,
                }
            }
        }
    }
}

impl AnnounceResponse {
    /// BEP 7: merge two responses (one per address family).
    /// Peers are deduplicated, interval takes the minimum,
    /// and optional fields take the first non-None value.
    fn merge(self, other: Self) -> Self {
        let mut seen = HashSet::new();
        let mut peers = Vec::with_capacity(self.peers.len() + other.peers.len());
        for peer in self.peers.into_iter().chain(other.peers) {
            if seen.insert(peer) {
                peers.push(peer);
            }
        }
        AnnounceResponse {
            interval: self.interval.min(other.interval),
            peers,
            warning_message: self.warning_message.or(other.warning_message),
            tracker_id: self.tracker_id.or(other.tracker_id),
            external_ip: self.external_ip.or(other.external_ip),
        }
    }
}

/// A borrowed compact IPv6 peer list. Ignore incomplete records and zero ports.
pub(crate) struct CompactPeersV6<'a>(pub(crate) &'a [u8]);

impl CompactPeersV6<'_> {
    const WIDTH: usize = 18;
    /// Encode socket addresses into BEP 7 compact IPv6 format: 18 bytes per peer.
    /// Non-V6 addresses are silently filtered out.
    pub(crate) fn encode(addrs: &[SocketAddr]) -> Vec<u8> {
        let mut out = Vec::with_capacity(addrs.len() * Self::WIDTH);
        for addr in addrs {
            if let SocketAddr::V6(v6) = addr {
                out.extend_from_slice(&v6.ip().octets());
                out.extend_from_slice(&v6.port().to_be_bytes());
            }
        }
        out
    }

    /// BEP 7 compact IPv6 peer format: 18 bytes per peer (16 IP + 2 port).
    pub(crate) fn decode(self) -> Vec<SocketAddr> {
        let mut peers = Vec::new();
        for chunk in self.0.chunks_exact(Self::WIDTH) {
            let mut ip_bytes = [0u8; 16];
            ip_bytes.copy_from_slice(&chunk[0..16]);
            let ip = Ipv6Addr::from(ip_bytes);
            let port = u16::from_be_bytes([chunk[16], chunk[17]]);
            if port > 0 {
                peers.push(SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0)));
            }
        }
        peers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::bep::bep_0023::CompactPeersV4;
    use std::net::{IpAddr, Ipv4Addr, SocketAddrV4};

    #[tokio::test]
    async fn dual_stack_preserves_single_success_and_reports_last_failure() {
        let a = "192.0.2.1:6881".parse().unwrap();
        let b = "[2001:db8::1]:6881".parse().unwrap();
        for addresses in [vec![a], vec![b], vec![a, b]] {
            for &reachable in &addresses {
                let targets =
                    TrackerAddresses::first_per_family(addresses.iter().copied()).unwrap();
                let result = targets
                    .announce(|addr| async move {
                        anyhow::ensure!(addr == reachable, "unreachable");
                        Ok(make_response(900, vec![addr]))
                    })
                    .await
                    .unwrap();
                assert_eq!(result.peers, vec![reachable]);
            }
            let targets = TrackerAddresses::first_per_family(addresses.iter().copied()).unwrap();
            let failure = targets
                .announce(|addr| async move { anyhow::bail!("{addr}") })
                .await
                .unwrap_err();
            assert_eq!(failure.to_string(), addresses.last().unwrap().to_string());
        }
    }

    #[tokio::test]
    async fn dual_stack_prefers_ipv4_fields_and_preserves_peer_order() {
        let a = "192.0.2.1:6881".parse().unwrap();
        let b = "[2001:db8::1]:6881".parse().unwrap();
        let other = "[2001:db8::2]:6881".parse().unwrap();
        let targets = TrackerAddresses::first_per_family([b, other, a]).unwrap();
        let mut sent = vec![];
        let merged = targets
            .announce(|addr| {
                sent.push(addr);
                async move {
                    let mut response =
                        make_response(if addr.is_ipv4() { 1800 } else { 900 }, vec![addr, a]);
                    response.tracker_id = Some(addr.to_string());
                    Ok(response)
                }
            })
            .await
            .unwrap();
        assert_eq!(sent, vec![a, b]);
        assert_eq!(merged.tracker_id, Some(a.to_string()));
        assert_eq!(merged.interval, 900);
        assert_eq!(merged.peers, vec![a, b]);
    }

    #[test]
    fn resolve_tracker_families_localhost() {
        let targets = TrackerAddresses::http("http://127.0.0.1:6969/announce").unwrap();
        assert_eq!(
            targets,
            TrackerAddresses::Single("127.0.0.1:6969".parse().unwrap())
        );
    }

    #[test]
    fn resolve_tracker_families_ipv6_literal() {
        let targets = TrackerAddresses::http("http://[::1]:6969/announce").unwrap();
        assert_eq!(
            targets,
            TrackerAddresses::Single("[::1]:6969".parse().unwrap())
        );
    }

    #[test]
    fn parse_compact_peers_v6_basic() {
        let mut data = Vec::new();
        // [::1]:6881
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&6881u16.to_be_bytes());

        let peers = CompactPeersV6(&data).decode();
        assert_eq!(peers.len(), 1);
        assert_eq!(
            peers[0],
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
        );
    }

    #[test]
    fn parse_compact_peers_v6_zero_port_skipped() {
        let mut data = Vec::new();
        let ip_bytes = [0u8; 16];
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&0u16.to_be_bytes());
        let peers = CompactPeersV6(&data).decode();
        assert!(peers.is_empty());
    }

    #[test]
    fn parse_compact_peers_v6_odd_length() {
        let mut data = Vec::new();
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.push(0xFF); // trailing byte
        let peers = CompactPeersV6(&data).decode();
        assert_eq!(peers.len(), 1);
    }

    #[test]
    fn encode_compact_peers_v6_roundtrip() {
        let addrs = vec![SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::LOCALHOST,
            6881,
            0,
            0,
        ))];
        let encoded = CompactPeersV6::encode(&addrs);
        assert_eq!(encoded.len(), 18);
        let decoded = CompactPeersV6(&encoded).decode();
        assert_eq!(decoded, addrs);
    }

    #[test]
    fn encode_compact_peers_empty() {
        assert!(CompactPeersV4::encode(&[]).is_empty());
        assert!(CompactPeersV6::encode(&[]).is_empty());
    }

    #[test]
    fn encode_compact_peers_filters_address_family() {
        let v4 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881));
        let v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0));
        let mixed = vec![v4, v6];

        let v4_encoded = CompactPeersV4::encode(&mixed);
        assert_eq!(v4_encoded.len(), 6); // only the v4 addr
        let v4_decoded = CompactPeersV4(&v4_encoded).decode();
        assert_eq!(v4_decoded, vec![v4]);

        let v6_encoded = CompactPeersV6::encode(&mixed);
        assert_eq!(v6_encoded.len(), 18); // only the v6 addr
        let v6_decoded = CompactPeersV6(&v6_encoded).decode();
        assert_eq!(v6_decoded, vec![v6]);
    }

    fn make_response(interval: u32, peers: Vec<SocketAddr>) -> AnnounceResponse {
        AnnounceResponse {
            interval,
            peers,
            warning_message: None,
            tracker_id: None,
            external_ip: None,
        }
    }

    #[test]
    fn merge_deduplicates_peers() {
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881));
        let a = make_response(900, vec![peer]);
        let b = make_response(900, vec![peer]);
        let merged = a.merge(b);
        assert_eq!(merged.peers.len(), 1);
        assert_eq!(merged.peers[0], peer);
    }

    #[test]
    fn merge_takes_min_interval() {
        let a = make_response(1800, vec![]);
        let b = make_response(900, vec![]);
        let merged = a.merge(b);
        assert_eq!(merged.interval, 900);
    }

    #[test]
    fn merge_preserves_first_non_none_fields() {
        let a = AnnounceResponse {
            interval: 900,
            peers: vec![],
            warning_message: Some("warn".to_string()),
            tracker_id: None,
            external_ip: None,
        };
        let b = AnnounceResponse {
            interval: 900,
            peers: vec![],
            warning_message: None,
            tracker_id: Some("tid".to_string()),
            external_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        };
        let merged = a.merge(b);
        assert_eq!(merged.warning_message.as_deref(), Some("warn"));
        assert_eq!(merged.tracker_id.as_deref(), Some("tid"));
        assert_eq!(merged.external_ip, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }

    #[test]
    fn merge_combines_disjoint_peers() {
        let v4 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881));
        let v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0));
        let a = make_response(900, vec![v4]);
        let b = make_response(900, vec![v6]);
        let merged = a.merge(b);
        assert_eq!(merged.peers.len(), 2);
        assert!(merged.peers.contains(&v4));
        assert!(merged.peers.contains(&v6));
    }
}
