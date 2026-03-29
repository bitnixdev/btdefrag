// BEP 3 HTTP tracker announce + BEP 7 IPv6 tracker extension.

use anyhow::{Context, Result, bail};
use log::{debug, warn};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use super::{AnnounceRequest, AnnounceResponse, parse_compact_peers_v4, parse_compact_peers_v6};
use super::udp::UdpTrackerClient;

pub struct TrackerClient {
    /// BEP 7: HTTP client bound to IPv4 (0.0.0.0).
    client_v4: reqwest::Client,
    /// BEP 7: HTTP client bound to IPv6 (::).
    client_v6: reqwest::Client,
    udp_client: tokio::sync::OnceCell<UdpTrackerClient>,
}

impl TrackerClient {
    pub fn new() -> Self {
        let client_v4 = reqwest::Client::builder()
            .local_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest IPv4 client");
        let client_v6 = reqwest::Client::builder()
            .local_address(IpAddr::V6(Ipv6Addr::UNSPECIFIED))
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest IPv6 client");
        Self {
            client_v4,
            client_v6,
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
        self.announce_http_dual_stack(req).await
    }

    /// BEP 7: announce over HTTP to each address family the tracker resolves to,
    /// then merge results. Tolerates per-family failures.
    async fn announce_http_dual_stack(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
        let (has_v4, has_v6) = resolve_tracker_families(&req.tracker_url)?;

        let mut results: Vec<AnnounceResponse> = Vec::new();
        let mut last_err: Option<anyhow::Error> = None;

        if has_v4 {
            match self.announce_http_with_client(req, &self.client_v4).await {
                Ok(resp) => results.push(resp),
                Err(e) => {
                    if has_v6 {
                        warn!("BEP 7: IPv4 announce failed (non-fatal): {e:#}");
                    }
                    last_err = Some(e);
                }
            }
        }

        if has_v6 {
            match self.announce_http_with_client(req, &self.client_v6).await {
                Ok(resp) => results.push(resp),
                Err(e) => {
                    if has_v4 {
                        warn!("BEP 7: IPv6 announce failed (non-fatal): {e:#}");
                    }
                    last_err = Some(e);
                }
            }
        }

        if results.is_empty() {
            return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("tracker has no resolvable addresses")));
        }

        let mut merged = results.remove(0);
        for resp in results {
            merged = merged.merge(resp);
        }
        Ok(merged)
    }

    async fn announce_http_with_client(
        &self,
        req: &AnnounceRequest,
        client: &reqwest::Client,
    ) -> Result<AnnounceResponse> {
        let url_str = build_announce_url(&req.tracker_url, req)?;

        debug!("tracker announce: {}", url_str);

        let response = client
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

/// BEP 7: resolve which address families a tracker hostname supports.
fn resolve_tracker_families(url: &str) -> Result<(bool, bool)> {
    // Extract host:port from URL
    let url_parsed = reqwest::Url::parse(url)
        .context("failed to parse tracker URL")?;
    let host = url_parsed.host_str()
        .context("tracker URL has no host")?;
    let port = url_parsed.port_or_known_default()
        .unwrap_or(80);
    let addr_str = format!("{}:{}", host, port);

    // Use std::net for synchronous resolution (we're in an async context but
    // DNS resolution for tracker URLs is acceptable to block briefly on).
    let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(&addr_str.as_str())
        .context("DNS resolution failed for tracker")?
        .collect();

    let has_v4 = addrs.iter().any(|a| a.is_ipv4());
    let has_v6 = addrs.iter().any(|a| a.is_ipv6());

    Ok((has_v4, has_v6))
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
    // BEP 7: tracker correlation key
    url.push_str(&format!("&key={:08x}", req.key));
    if let Some(n) = req.numwant {
        url.push_str(&format!("&numwant={n}"));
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
        /// BEP 7: compact IPv6 peers (18 bytes each: 16-byte IP + 2-byte port).
        #[serde(default)]
        peers6: Option<serde_bencode::value::Value>,
    }

    let resp: TrackerResponse =
        serde_bencode::from_bytes(data).context("failed to parse tracker bencoded response")?;

    if let Some(ref failure) = resp.failure_reason {
        bail!("tracker failure: {failure}");
    }

    let interval = resp.interval.unwrap_or(1800) as u32;

    let mut peers = match resp.peers {
        Some(serde_bencode::value::Value::Bytes(ref compact)) => {
            parse_compact_peers_v4(compact)
        }
        Some(serde_bencode::value::Value::List(ref list)) => {
            parse_dict_peers(list)
        }
        _ => {
            debug!("no peers in tracker response");
            vec![]
        }
    };

    // BEP 7: parse compact IPv6 peers
    if let Some(serde_bencode::value::Value::Bytes(ref compact6)) = resp.peers6 {
        peers.extend(parse_compact_peers_v6(compact6));
    }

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
                    if let Ok(addr) = peer.ip.parse::<IpAddr>() {
                        peers.push(SocketAddr::new(addr, peer.port));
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
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
    use crate::tracker::AnnounceEvent;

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
            key: 0,
            numwant: Some(200),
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
        assert!(url.contains("&key=00000000"));
        assert!(url.contains("&numwant=200"));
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
            key: 0,
            numwant: None,
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        assert!(!url.contains("event="));
        assert!(!url.contains("numwant="));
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
            key: 0,
            numwant: None,
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        // Should use & not ? since base URL already has ?
        assert!(url.contains("passkey=abc&info_hash="));
    }

    #[test]
    fn build_announce_url_includes_key() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: true,
            key: 0xDEADBEEF,
            numwant: None,
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        assert!(url.contains("&key=deadbeef"));
    }

    #[test]
    fn build_announce_url_includes_numwant() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: Some(200),
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        assert!(url.contains("&numwant=200"), "numwant must appear in HTTP announce URL: {url}");
    }

    #[test]
    fn build_announce_url_omits_numwant_when_none() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: None,
        };
        let url = build_announce_url(&req.tracker_url, &req).unwrap();
        assert!(!url.contains("numwant"), "numwant must be absent when None: {url}");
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
    fn parse_dict_peers_ipv6() {
        use std::collections::HashMap;

        let mut peer_dict = HashMap::new();
        peer_dict.insert(b"ip".to_vec(), serde_bencode::value::Value::Bytes(b"::1".to_vec()));
        peer_dict.insert(b"port".to_vec(), serde_bencode::value::Value::Int(6881));

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(1800));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::List(vec![
            serde_bencode::value::Value::Dict(peer_dict),
        ]));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(resp.peers.len(), 1);
        assert_eq!(resp.peers[0], SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 6881));
    }

    #[test]
    fn parse_announce_response_peers6() {
        use std::collections::HashMap;

        // IPv4 peer
        let mut v4_data = Vec::new();
        v4_data.extend_from_slice(&[10, 0, 0, 1]);
        v4_data.extend_from_slice(&6881u16.to_be_bytes());

        // IPv6 peer: [::1]:8080
        let mut v6_data = Vec::new();
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        v6_data.extend_from_slice(&ip_bytes);
        v6_data.extend_from_slice(&8080u16.to_be_bytes());

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(v4_data));
        dict.insert(b"peers6".to_vec(), serde_bencode::value::Value::Bytes(v6_data));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(resp.peers.len(), 2);
        assert_eq!(resp.peers[0], SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881)));
        assert_eq!(resp.peers[1], SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0)));
    }

    #[test]
    fn parse_announce_response_peers6_only() {
        use std::collections::HashMap;

        let mut v6_data = Vec::new();
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        v6_data.extend_from_slice(&ip_bytes);
        v6_data.extend_from_slice(&6881u16.to_be_bytes());

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers6".to_vec(), serde_bencode::value::Value::Bytes(v6_data));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert_eq!(resp.peers.len(), 1);
        assert_eq!(resp.peers[0], SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0)));
    }

    #[test]
    fn parse_announce_response_peers6_empty() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(vec![]));
        dict.insert(b"peers6".to_vec(), serde_bencode::value::Value::Bytes(vec![]));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = parse_announce_response(&encoded).unwrap();

        assert!(resp.peers.is_empty());
    }

    #[test]
    fn parse_announce_response_external_ip_ipv4() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(vec![]));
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

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(vec![]));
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

    #[test]
    fn resolve_tracker_families_localhost() {
        let (has_v4, has_v6) = resolve_tracker_families("http://127.0.0.1:6969/announce").unwrap();
        assert!(has_v4);
        assert!(!has_v6);
    }

    #[test]
    fn resolve_tracker_families_ipv6_literal() {
        let (has_v4, has_v6) = resolve_tracker_families("http://[::1]:6969/announce").unwrap();
        assert!(!has_v4);
        assert!(has_v6);
    }
}
