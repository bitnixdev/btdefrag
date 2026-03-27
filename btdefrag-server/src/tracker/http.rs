// BEP 3 HTTP tracker announce + BEP 23 compact peers.

use anyhow::{Context, Result, bail};
use log::{debug, warn};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use super::{AnnounceEvent, AnnounceRequest, AnnounceResponse};
use super::udp::UdpTrackerClient;

pub struct TrackerClient {
    client: reqwest::Client,
    udp_client: tokio::sync::OnceCell<UdpTrackerClient>,
}

impl TrackerClient {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest client");
        Self {
            client,
            udp_client: tokio::sync::OnceCell::new(),
        }
    }

    pub async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
        if req.tracker_url.starts_with("udp://") {
            let udp: &UdpTrackerClient = self
                .udp_client
                .get_or_try_init(|| async { UdpTrackerClient::new() })
                .await?;
            return udp.announce(req).await;
        }
        self.announce_http(req).await
    }

    async fn announce_http(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
        // Build URL manually to avoid double-encoding of binary info_hash/peer_id.
        let url_str = build_announce_url(&req.tracker_url, req)?;

        debug!("tracker announce: {}", url_str);

        let response = self
            .client
            .get(&url_str)
            .send()
            .await
            .context("tracker HTTP request failed")?;

        if !response.status().is_success() {
            bail!("tracker returned HTTP {}", response.status());
        }

        let body = response.bytes().await.context("failed to read tracker response")?;

        parse_announce_response(&body)
    }
}

fn build_announce_url(base: &str, req: &AnnounceRequest) -> Result<String> {
    let mut url = base.to_string();
    let sep = if url.contains('?') { '&' } else { '?' };
    url.push(sep);

    url.push_str("info_hash=");
    url.push_str(&url_encode_bytes(&req.info_hash));
    url.push_str("&peer_id=");
    url.push_str(&url_encode_bytes(&req.peer_id));
    url.push_str(&format!("&port={}", req.port));
    url.push_str(&format!("&uploaded={}", req.uploaded));
    url.push_str(&format!("&downloaded={}", req.downloaded));
    url.push_str(&format!("&left={}", req.left));
    if req.compact {
        url.push_str("&compact=1");
    }
    if let Some(event_str) = req.event.as_str() {
        url.push_str(&format!("&event={event_str}"));
    }

    Ok(url)
}

/// Percent-encode binary bytes for use in URL query strings.
fn url_encode_bytes(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        match b {
            b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' | b'-' | b'_' | b'.' | b'~' => {
                result.push(b as char);
            }
            _ => {
                result.push_str(&format!("%{:02X}", b));
            }
        }
    }
    result
}

fn parse_announce_response(data: &[u8]) -> Result<AnnounceResponse> {
    use serde::Deserialize;

    // Try to parse as bencoded dictionary
    #[derive(Deserialize, Debug)]
    struct TrackerResponse {
        #[serde(default)]
        interval: Option<u64>,
        #[serde(default, rename = "min interval")]
        min_interval: Option<u64>,
        #[serde(default)]
        peers: Option<serde_bencode::value::Value>,
        #[serde(default, rename = "warning message")]
        warning_message: Option<String>,
        #[serde(default, rename = "tracker id")]
        tracker_id: Option<String>,
        #[serde(default, rename = "failure reason")]
        failure_reason: Option<String>,
        #[serde(default, rename = "external ip")]
        external_ip: Option<serde_bencode::value::Value>,
    }

    let resp: TrackerResponse =
        serde_bencode::from_bytes(data).context("failed to parse tracker bencoded response")?;

    if let Some(ref failure) = resp.failure_reason {
        bail!("tracker failure: {failure}");
    }

    let interval = resp.interval.unwrap_or(1800) as u32;

    let peers = match resp.peers {
        Some(serde_bencode::value::Value::Bytes(ref compact)) => {
            parse_compact_peers(compact)
        }
        Some(serde_bencode::value::Value::List(ref list)) => {
            parse_dict_peers(list)
        }
        _ => {
            debug!("no peers in tracker response");
            vec![]
        }
    };

    if let Some(ref warning) = resp.warning_message {
        warn!("tracker warning: {warning}");
    }

    let external_ip = match resp.external_ip {
        Some(serde_bencode::value::Value::Bytes(ref b)) => {
            crate::protocol::external_ip::parse_packed_ip(b)
        }
        _ => None,
    };

    Ok(AnnounceResponse {
        interval,
        peers,
        warning_message: resp.warning_message,
        tracker_id: resp.tracker_id,
        external_ip,
    })
}

/// BEP 23 compact peer format: 6 bytes per peer (4 IP + 2 port).
fn parse_compact_peers(data: &[u8]) -> Vec<SocketAddr> {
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

/// Dictionary peer format (non-compact).
fn parse_dict_peers(list: &[serde_bencode::value::Value]) -> Vec<SocketAddr> {
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct DictPeer {
        ip: String,
        port: u16,
    }

    let mut peers = Vec::new();
    for item in list {
        if let serde_bencode::value::Value::Dict(_d) = item {
            // Re-encode and deserialize the individual dict
            if let Ok(bytes) = serde_bencode::to_bytes(item) {
                if let Ok(peer) = serde_bencode::from_bytes::<DictPeer>(&bytes) {
                    if let Ok(addr) = peer.ip.parse::<Ipv4Addr>() {
                        peers.push(SocketAddr::V4(SocketAddrV4::new(addr, peer.port)));
                    }
                }
            }
        }
    }
    peers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_encode_unreserved_passthrough() {
        let input = b"abcXYZ019-_.~";
        let encoded = url_encode_bytes(input);
        assert_eq!(encoded, "abcXYZ019-_.~");
    }

    #[test]
    fn url_encode_binary_percent() {
        assert_eq!(url_encode_bytes(&[0x00]), "%00");
        assert_eq!(url_encode_bytes(&[0xFF]), "%FF");
        assert_eq!(url_encode_bytes(&[0x20]), "%20");
    }

    #[test]
    fn build_announce_url_all_params() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0xAA; 20],
            peer_id: [0xBB; 20],
            port: 6881,
            uploaded: 100,
            downloaded: 200,
            left: 300,
            event: AnnounceEvent::Started,
            compact: true,
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        assert!(url.contains("info_hash="));
        assert!(url.contains("peer_id="));
        assert!(url.contains("port=6881"));
        assert!(url.contains("uploaded=100"));
        assert!(url.contains("downloaded=200"));
        assert!(url.contains("left=300"));
        assert!(url.contains("compact=1"));
        assert!(url.contains("event=started"));
    }

    #[test]
    fn build_announce_url_no_event() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: false,
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        assert!(!url.contains("event="));
    }

    #[test]
    fn build_announce_url_existing_query() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce?passkey=abc".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: false,
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        // Should use & not ? since base URL already has ?
        assert!(url.contains("passkey=abc&info_hash="));
    }

    #[test]
    fn parse_compact_peers_basic() {
        // 2 peers: 192.168.1.1:6881 and 10.0.0.1:8080
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.extend_from_slice(&[10, 0, 0, 1]);
        data.extend_from_slice(&8080u16.to_be_bytes());

        let peers = parse_compact_peers(&data);
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0], SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881)));
        assert_eq!(peers[1], SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 8080)));
    }

    #[test]
    fn parse_compact_peers_zero_port_skipped() {
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&0u16.to_be_bytes()); // port 0 — should be filtered
        let peers = parse_compact_peers(&data);
        assert!(peers.is_empty());
    }

    #[test]
    fn parse_compact_peers_odd_length() {
        // 7 bytes — only first 6 form a valid peer, trailing byte ignored
        let mut data = vec![192, 168, 1, 1];
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.push(0xFF); // trailing

        let peers = parse_compact_peers(&data);
        assert_eq!(peers.len(), 1);
    }

    #[test]
    fn parse_announce_response_failure() {
        use std::collections::HashMap;
        let mut dict = HashMap::new();
        dict.insert(b"failure reason".to_vec(), serde_bencode::value::Value::Bytes(b"banned".to_vec()));
        let resp = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();

        let result = parse_announce_response(&resp);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("banned"));
    }

    #[test]
    fn parse_announce_response_compact() {
        use std::collections::HashMap;

        let mut data = Vec::new();
        data.extend_from_slice(&[10, 0, 0, 1]);
        data.extend_from_slice(&6881u16.to_be_bytes());

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(data));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(resp.interval, 900);
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(resp.peers[0], SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881)));
    }

    #[test]
    fn parse_announce_response_dict_peers() {
        use std::collections::HashMap;

        let mut peer_dict = HashMap::new();
        peer_dict.insert(b"ip".to_vec(), serde_bencode::value::Value::Bytes(b"192.168.1.1".to_vec()));
        peer_dict.insert(b"port".to_vec(), serde_bencode::value::Value::Int(6881));
        // peer id often present too
        peer_dict.insert(b"peer id".to_vec(), serde_bencode::value::Value::Bytes(vec![0u8; 20]));

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(1800));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::List(vec![
            serde_bencode::value::Value::Dict(peer_dict),
        ]));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(resp.peers[0], SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881)));
    }

    #[test]
    fn parse_announce_response_external_ip_ipv4() {
        use std::collections::HashMap;
        use std::net::IpAddr;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(vec![]));
        // BEP 24: 4-byte packed IPv4
        dict.insert(
            b"external ip".to_vec(),
            serde_bencode::value::Value::Bytes(vec![203, 0, 113, 42]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(
            resp.external_ip,
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)))
        );
    }

    #[test]
    fn parse_announce_response_external_ip_ipv6() {
        use std::collections::HashMap;
        use std::net::{IpAddr, Ipv6Addr};

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(vec![]));
        // BEP 24: 16-byte packed IPv6 (::1)
        let mut ipv6_bytes = [0u8; 16];
        ipv6_bytes[15] = 1;
        dict.insert(
            b"external ip".to_vec(),
            serde_bencode::value::Value::Bytes(ipv6_bytes.to_vec()),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(resp.external_ip, Some(IpAddr::V6(Ipv6Addr::LOCALHOST)));
    }

    #[test]
    fn parse_announce_response_no_external_ip() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(vec![]));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(resp.external_ip, None);
    }
}
