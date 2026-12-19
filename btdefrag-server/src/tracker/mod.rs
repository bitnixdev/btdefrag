//! Shared announce data and transport selection.
use crate::bep::bep_0003::http::HttpTrackerClient;
use crate::bep::bep_0012::{AnnounceList, AnnounceOutcome};
use crate::bep::bep_0015::UdpTrackerClient;
use anyhow::Result;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AnnounceEvent {
    Started,
    Stopped,
    Completed,
    None,
    /// BEP 21: partial seed — sent on every announce while peer is upload-only.
    Paused,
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

/// One torrent's tracker identity and tier order, shared across announce rounds.
pub struct TrackerSession {
    client: Arc<TrackerClient>,
    list: AnnounceList,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    port: u16,
    left: u64,
    /// BEP 7 correlation key, stable across rounds and address families.
    key: u32,
}

impl TrackerSession {
    pub fn new(
        client: Arc<TrackerClient>,
        list: AnnounceList,
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        port: u16,
        left: u64,
    ) -> Self {
        Self {
            client,
            list,
            info_hash,
            peer_id,
            port,
            left,
            key: rand::random(),
        }
    }

    pub fn url_count(&self) -> usize {
        self.list.url_count()
    }

    /// Apply each response to the swarm before contacting the next tracker.
    pub fn announce(
        &mut self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
    ) -> impl futures::Stream<Item = (usize, String, AnnounceResponse)> + '_ {
        async_stream::stream! {
            for (tier, tracker_url) in self.list.round() {
                let request = AnnounceRequest {
                    tracker_url,
                    info_hash: self.info_hash,
                    peer_id: self.peer_id,
                    port: self.port,
                    uploaded,
                    downloaded,
                    left: self.left,
                    event,
                    compact: true,
                    key: self.key,
                    numwant: Some(200),
                };
                match self.client.announce(&request).await {
                    Ok(response) => {
                        self.list.apply(AnnounceOutcome::Success {
                            url: request.tracker_url.clone(),
                        });
                        yield (tier, request.tracker_url, response);
                    }
                    Err(e) => {
                        log::warn!(
                            "tracker announce to {} (tier {}) failed: {e}",
                            request.tracker_url,
                            tier
                        );
                        self.list.apply(AnnounceOutcome::Failure {
                            url: request.tracker_url,
                        });
                    }
                }
            }
        }
    }
}

pub struct TrackerClient {
    http: HttpTrackerClient,
    udp_client: tokio::sync::OnceCell<UdpTrackerClient>,
}

impl TrackerClient {
    pub fn new() -> Self {
        Self {
            http: HttpTrackerClient::new(),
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
        self.http.announce(req).await
    }
}
