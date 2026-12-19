//! BEP 23 compact IPv4 peer lists shared by trackers and PEX.
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

/// A borrowed compact IPv4 peer list. Ignore incomplete records and zero ports.
pub(crate) struct CompactPeersV4<'a>(pub(crate) &'a [u8]);

impl CompactPeersV4<'_> {
    const WIDTH: usize = 6;
    /// BEP 23 compact peer format: 6 bytes per peer (4 IP + 2 port).
    pub(crate) fn decode(self) -> Vec<SocketAddr> {
        let mut peers = Vec::new();
        for chunk in self.0.chunks_exact(Self::WIDTH) {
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
    pub(crate) fn encode(addrs: &[SocketAddr]) -> Vec<u8> {
        let mut out = Vec::with_capacity(addrs.len() * Self::WIDTH);
        for addr in addrs {
            if let SocketAddr::V4(v4) = addr {
                out.extend_from_slice(&v4.ip().octets());
                out.extend_from_slice(&v4.port().to_be_bytes());
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_compact_peers_v4_basic() {
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.extend_from_slice(&[10, 0, 0, 1]);
        data.extend_from_slice(&8080u16.to_be_bytes());

        let peers = CompactPeersV4(&data).decode();
        assert_eq!(peers.len(), 2);
        assert_eq!(
            peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881))
        );
        assert_eq!(
            peers[1],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 8080))
        );
    }

    #[test]
    fn parse_compact_peers_v4_zero_port_skipped() {
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&0u16.to_be_bytes());
        let peers = CompactPeersV4(&data).decode();
        assert!(peers.is_empty());
    }

    #[test]
    fn parse_compact_peers_v4_odd_length() {
        let mut data = vec![192, 168, 1, 1];
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.push(0xFF);
        let peers = CompactPeersV4(&data).decode();
        assert_eq!(peers.len(), 1);
    }

    #[test]
    fn encode_compact_peers_v4_roundtrip() {
        let addrs = vec![
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881)),
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 8080)),
        ];
        let encoded = CompactPeersV4::encode(&addrs);
        assert_eq!(encoded.len(), 12);
        let decoded = CompactPeersV4(&encoded).decode();
        assert_eq!(decoded, addrs);
    }
}
