pub mod announce_list;
pub mod http;
pub mod udp;

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AnnounceEvent {
    Started,
    Stopped,
    Completed,
    None,
    /// BEP 21: partial seed — sent on every announce while peer is upload-only.
    Paused,
}

impl AnnounceEvent {
    pub(crate) fn as_str(&self) -> Option<&'static str> {
        match self {
            Self::Started => Some("started"),
            Self::Stopped => Some("stopped"),
            Self::Completed => Some("completed"),
            Self::None => None,
            Self::Paused => Some("paused"),
        }
    }

    /// BEP 15 UDP event ID: 0=none, 1=completed, 2=started, 3=stopped
    pub(crate) fn to_udp_event_id(&self) -> u32 {
        match self {
            Self::None => 0,
            Self::Completed => 1,
            Self::Started => 2,
            Self::Stopped => 3,
            // BEP 21 doesn't define a UDP event ID for paused; treat as no-event.
            Self::Paused => 0,
        }
    }
}

#[derive(Debug)]
pub struct AnnounceRequest {
    pub tracker_url: String,
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: AnnounceEvent,
    pub compact: bool,
    /// BEP 7: 32-bit key for tracker correlation across address families.
    pub key: u32,
    /// Number of peers desired. `None` omits the parameter (tracker decides).
    pub numwant: Option<u32>,
}

#[derive(Debug)]
pub struct AnnounceResponse {
    pub interval: u32,
    pub peers: Vec<SocketAddr>,
    pub warning_message: Option<String>,
    pub tracker_id: Option<String>,
    pub external_ip: Option<IpAddr>,
}

impl AnnounceResponse {
    /// BEP 7: merge two responses (one per address family).
    /// Peers are deduplicated, interval takes the minimum,
    /// and optional fields take the first non-None value.
    pub fn merge(self, other: Self) -> Self {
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

/// BEP 23 compact peer format: 6 bytes per peer (4 IP + 2 port).
pub(crate) fn parse_compact_peers_v4(data: &[u8]) -> Vec<SocketAddr> {
    let mut peers = Vec::new();
    for chunk in data.chunks_exact(6) {
        let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        if port > 0 {
            peers.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
        }
    }
    peers
}

/// Encode socket addresses into BEP 23 compact IPv4 format: 6 bytes per peer.
/// Non-V4 addresses are silently filtered out.
pub(crate) fn encode_compact_peers_v4(addrs: &[SocketAddr]) -> Vec<u8> {
    let mut out = Vec::with_capacity(addrs.len() * 6);
    for addr in addrs {
        if let SocketAddr::V4(v4) = addr {
            out.extend_from_slice(&v4.ip().octets());
            out.extend_from_slice(&v4.port().to_be_bytes());
        }
    }
    out
}

/// Encode socket addresses into BEP 7 compact IPv6 format: 18 bytes per peer.
/// Non-V6 addresses are silently filtered out.
pub(crate) fn encode_compact_peers_v6(addrs: &[SocketAddr]) -> Vec<u8> {
    let mut out = Vec::with_capacity(addrs.len() * 18);
    for addr in addrs {
        if let SocketAddr::V6(v6) = addr {
            out.extend_from_slice(&v6.ip().octets());
            out.extend_from_slice(&v6.port().to_be_bytes());
        }
    }
    out
}

/// BEP 7 compact IPv6 peer format: 18 bytes per peer (16 IP + 2 port).
pub(crate) fn parse_compact_peers_v6(data: &[u8]) -> Vec<SocketAddr> {
    let mut peers = Vec::new();
    for chunk in data.chunks_exact(18) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paused_event_as_str() {
        assert_eq!(AnnounceEvent::Paused.as_str(), Some("paused"));
    }

    #[test]
    fn paused_event_udp_id() {
        assert_eq!(AnnounceEvent::Paused.to_udp_event_id(), 0);
    }

    #[test]
    fn parse_compact_peers_v4_basic() {
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.extend_from_slice(&[10, 0, 0, 1]);
        data.extend_from_slice(&8080u16.to_be_bytes());

        let peers = parse_compact_peers_v4(&data);
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0], SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881)));
        assert_eq!(peers[1], SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 8080)));
    }

    #[test]
    fn parse_compact_peers_v4_zero_port_skipped() {
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&0u16.to_be_bytes());
        let peers = parse_compact_peers_v4(&data);
        assert!(peers.is_empty());
    }

    #[test]
    fn parse_compact_peers_v4_odd_length() {
        let mut data = vec![192, 168, 1, 1];
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.push(0xFF);
        let peers = parse_compact_peers_v4(&data);
        assert_eq!(peers.len(), 1);
    }

    #[test]
    fn parse_compact_peers_v6_basic() {
        let mut data = Vec::new();
        // [::1]:6881
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&6881u16.to_be_bytes());

        let peers = parse_compact_peers_v6(&data);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0], SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0)));
    }

    #[test]
    fn parse_compact_peers_v6_zero_port_skipped() {
        let mut data = Vec::new();
        let ip_bytes = [0u8; 16];
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&0u16.to_be_bytes());
        let peers = parse_compact_peers_v6(&data);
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
        let peers = parse_compact_peers_v6(&data);
        assert_eq!(peers.len(), 1);
    }

    #[test]
    fn encode_compact_peers_v4_roundtrip() {
        let addrs = vec![
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881)),
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 8080)),
        ];
        let encoded = encode_compact_peers_v4(&addrs);
        assert_eq!(encoded.len(), 12);
        let decoded = parse_compact_peers_v4(&encoded);
        assert_eq!(decoded, addrs);
    }

    #[test]
    fn encode_compact_peers_v6_roundtrip() {
        let addrs = vec![
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0)),
        ];
        let encoded = encode_compact_peers_v6(&addrs);
        assert_eq!(encoded.len(), 18);
        let decoded = parse_compact_peers_v6(&encoded);
        assert_eq!(decoded, addrs);
    }

    #[test]
    fn encode_compact_peers_empty() {
        assert!(encode_compact_peers_v4(&[]).is_empty());
        assert!(encode_compact_peers_v6(&[]).is_empty());
    }

    #[test]
    fn encode_compact_peers_filters_address_family() {
        let v4 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881));
        let v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0));
        let mixed = vec![v4, v6];

        let v4_encoded = encode_compact_peers_v4(&mixed);
        assert_eq!(v4_encoded.len(), 6); // only the v4 addr
        let v4_decoded = parse_compact_peers_v4(&v4_encoded);
        assert_eq!(v4_decoded, vec![v4]);

        let v6_encoded = encode_compact_peers_v6(&mixed);
        assert_eq!(v6_encoded.len(), 18); // only the v6 addr
        let v6_decoded = parse_compact_peers_v6(&v6_encoded);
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
