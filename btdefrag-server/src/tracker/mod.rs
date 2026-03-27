pub mod announce_list;
pub mod http;
pub mod udp;

use std::net::{IpAddr, SocketAddr};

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
}

#[derive(Debug)]
pub struct AnnounceResponse {
    pub interval: u32,
    pub peers: Vec<SocketAddr>,
    pub warning_message: Option<String>,
    pub tracker_id: Option<String>,
    pub external_ip: Option<IpAddr>,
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
}
