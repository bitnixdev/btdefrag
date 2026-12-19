//! BEP 3 HTTP tracker announce + BEP 7 IPv6 tracker extension.

use anyhow::{Context, Result, bail};
use log::{debug, warn};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use crate::bep::bep_0007::{CompactPeersV6, TrackerAddresses};
use crate::bep::bep_0023::CompactPeersV4;
use crate::tracker::{AnnounceEvent, AnnounceRequest, AnnounceResponse};

impl AnnounceEvent {
    fn as_str(&self) -> Option<&'static str> {
        match self {
            Self::Started => Some("started"),
            Self::Stopped => Some("stopped"),
            Self::Completed => Some("completed"),
            Self::None => None,
            Self::Paused => Some("paused"),
        }
    }
}

pub(crate) struct HttpTrackerClient {
    /// BEP 7: HTTP client bound to IPv4 (0.0.0.0).
    client_v4: reqwest::Client,
    /// BEP 7: HTTP client bound to IPv6 (::).
    client_v6: reqwest::Client,
}

impl HttpTrackerClient {
    pub fn new() -> Self {
        Self::with_policy(reqwest::redirect::Policy::default)
    }

    /// BEP 27 limits the tracker to a URL supplied by the metainfo.
    pub(crate) fn private() -> Self {
        Self::with_policy(reqwest::redirect::Policy::none)
    }

    fn with_policy(policy: impl Fn() -> reqwest::redirect::Policy) -> Self {
        let client_v4 = reqwest::Client::builder()
            .redirect(policy())
            .local_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest IPv4 client");
        let client_v6 = reqwest::Client::builder()
            .redirect(policy())
            .local_address(IpAddr::V6(Ipv6Addr::UNSPECIFIED))
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest IPv6 client");
        Self {
            client_v4,
            client_v6,
        }
    }

    /// BEP 7: announce over HTTP to each address family the tracker resolves to,
    /// then merge results. Tolerates per-family failures.
    pub async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
        TrackerAddresses::http(&req.tracker_url)?
            .announce(|addr| {
                // Keep the hostname in the request for TLS and HTTP virtual hosting.
                let client = if addr.is_ipv4() {
                    &self.client_v4
                } else {
                    &self.client_v6
                };
                Self::announce_with(req, client)
            })
            .await
    }

    async fn announce_with(
        req: &AnnounceRequest,
        client: &reqwest::Client,
    ) -> Result<AnnounceResponse> {
        let url_str = req.http_url();

        let response = client
            .get(&url_str)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("tracker HTTP request failed")?;

        if !response.status().is_success() {
            bail!("tracker returned HTTP {}", response.status());
        }

        let body = response
            .bytes()
            .await
            .map_err(reqwest::Error::without_url)
            .context("failed to read tracker response")?;

        AnnounceResponse::from_http(&body)
    }
}

impl AnnounceRequest {
    fn http_url(&self) -> String {
        let mut url = self.tracker_url.clone();
        let sep = if url.contains('?') { '&' } else { '?' };
        url.push(sep);

        url.push_str("info_hash=");
        url.push_str(&url_encode_bytes(&self.info_hash));
        url.push_str("&peer_id=");
        url.push_str(&url_encode_bytes(&self.peer_id));
        url.push_str(&format!("&port={}", self.port));
        url.push_str(&format!("&uploaded={}", self.uploaded));
        url.push_str(&format!("&downloaded={}", self.downloaded));
        url.push_str(&format!("&left={}", self.left));
        if self.compact {
            url.push_str("&compact=1");
        }
        if let Some(event_str) = self.event.as_str() {
            url.push_str(&format!("&event={event_str}"));
        }
        // BEP 7: tracker correlation key
        url.push_str(&format!("&key={:08x}", self.key));
        if let Some(n) = self.numwant {
            url.push_str(&format!("&numwant={n}"));
        }

        url
    }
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

impl AnnounceResponse {
    fn from_http(data: &[u8]) -> Result<Self> {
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
                CompactPeersV4(compact).decode()
            }
            Some(serde_bencode::value::Value::List(ref list)) => parse_dict_peers(list),
            _ => {
                debug!("no peers in tracker response");
                vec![]
            }
        };

        // BEP 7: parse compact IPv6 peers
        if let Some(serde_bencode::value::Value::Bytes(ref compact6)) = resp.peers6 {
            peers.extend(CompactPeersV6(compact6).decode());
        }

        if resp.warning_message.is_some() {
            warn!("tracker returned an announce warning");
        }

        let external_ip = match resp.external_ip {
            Some(serde_bencode::value::Value::Bytes(ref b)) => {
                crate::bep::bep_0024::parse_packed_ip(b)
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
    #[test]
    fn paused_event_as_str() {
        assert_eq!(AnnounceEvent::Paused.as_str(), Some("paused"));
    }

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
        let url = req.http_url();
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
        let url = req.http_url();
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
        let url = req.http_url();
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
        let url = req.http_url();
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
        let url = req.http_url();
        assert!(
            url.contains("&numwant=200"),
            "numwant must appear in HTTP announce URL: {url}"
        );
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
        let url = req.http_url();
        assert!(
            !url.contains("numwant"),
            "numwant must be absent when None: {url}"
        );
    }

    #[test]
    fn parse_announce_response_failure() {
        use std::collections::HashMap;
        let mut dict = HashMap::new();
        dict.insert(
            b"failure reason".to_vec(),
            serde_bencode::value::Value::Bytes(b"banned".to_vec()),
        );
        let resp = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();

        let result = AnnounceResponse::from_http(&resp);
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
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert_eq!(resp.interval, 900);
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881))
        );
    }

    #[test]
    fn parse_announce_response_dict_peers() {
        use std::collections::HashMap;

        let mut peer_dict = HashMap::new();
        peer_dict.insert(
            b"ip".to_vec(),
            serde_bencode::value::Value::Bytes(b"192.168.1.1".to_vec()),
        );
        peer_dict.insert(b"port".to_vec(), serde_bencode::value::Value::Int(6881));
        peer_dict.insert(
            b"peer id".to_vec(),
            serde_bencode::value::Value::Bytes(vec![0u8; 20]),
        );

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(1800));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::List(vec![serde_bencode::value::Value::Dict(peer_dict)]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881))
        );
    }

    #[test]
    fn parse_dict_peers_ipv6() {
        use std::collections::HashMap;

        let mut peer_dict = HashMap::new();
        peer_dict.insert(
            b"ip".to_vec(),
            serde_bencode::value::Value::Bytes(b"::1".to_vec()),
        );
        peer_dict.insert(b"port".to_vec(), serde_bencode::value::Value::Int(6881));

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(1800));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::List(vec![serde_bencode::value::Value::Dict(peer_dict)]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 6881)
        );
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
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(v4_data),
        );
        dict.insert(
            b"peers6".to_vec(),
            serde_bencode::value::Value::Bytes(v6_data),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert_eq!(resp.peers.len(), 2);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881))
        );
        assert_eq!(
            resp.peers[1],
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0))
        );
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
        dict.insert(
            b"peers6".to_vec(),
            serde_bencode::value::Value::Bytes(v6_data),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
        );
    }

    #[test]
    fn parse_announce_response_peers6_empty() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );
        dict.insert(
            b"peers6".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert!(resp.peers.is_empty());
    }

    #[test]
    fn parse_announce_response_external_ip_ipv4() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );
        dict.insert(
            b"external ip".to_vec(),
            serde_bencode::value::Value::Bytes(vec![203, 0, 113, 42]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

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
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );
        let mut ipv6_bytes = [0u8; 16];
        ipv6_bytes[15] = 1;
        dict.insert(
            b"external ip".to_vec(),
            serde_bencode::value::Value::Bytes(ipv6_bytes.to_vec()),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert_eq!(resp.external_ip, Some(IpAddr::V6(Ipv6Addr::LOCALHOST)));
    }

    #[test]
    fn parse_announce_response_no_external_ip() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).unwrap();

        assert_eq!(resp.external_ip, None);
    }
}
