// BEP 3 HTTP tracker announce + BEP 23 compact peers.

use anyhow::{Context, Result, bail};
use log::{debug, warn};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AnnounceEvent {
    Started,
    Stopped,
    Completed,
    None,
}

impl AnnounceEvent {
    fn as_str(&self) -> Option<&'static str> {
        match self {
            Self::Started => Some("started"),
            Self::Stopped => Some("stopped"),
            Self::Completed => Some("completed"),
            Self::None => None,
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
}

#[derive(Debug)]
pub struct AnnounceResponse {
    pub interval: u32,
    pub peers: Vec<SocketAddr>,
    pub warning_message: Option<String>,
    pub tracker_id: Option<String>,
}

pub struct TrackerClient {
    client: reqwest::Client,
}

impl TrackerClient {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest client");
        Self { client }
    }

    pub async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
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

    Ok(AnnounceResponse {
        interval,
        peers,
        warning_message: resp.warning_message,
        tracker_id: resp.tracker_id,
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
