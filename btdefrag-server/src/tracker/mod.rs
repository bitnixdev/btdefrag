//! Shared announce data and transport selection.
use crate::bep::bep_0003::http::HttpTrackerClient;
use crate::bep::bep_0012::{AnnounceList, AnnounceOutcome};
use crate::bep::bep_0015::UdpTrackerClient;
use crate::bep::bep_0027::{PeerScope, TrackerAccess};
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

/// A private change is delivered before the new tracker is contacted.
pub enum Announcement {
    TrackerChanged,
    Response {
        tier: usize,
        response: AnnounceResponse,
    },
}

/// One torrent's tracker identity and tier order, shared across announce rounds.
pub struct TrackerSession {
    client: Arc<TrackerClient>,
    list: AnnounceList,
    access: TrackerAccess,
    peers: PeerScope,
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
        access: TrackerAccess,
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        port: u16,
        left: u64,
    ) -> Self {
        Self {
            client,
            list,
            access,
            peers: PeerScope::default(),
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

    pub fn peer_task<F: Future>(
        &self,
        task: F,
    ) -> impl Future<Output = Option<F::Output>> + use<F> {
        let peers = self.peers.clone();
        async move { peers.run(task).await }
    }

    pub async fn tracker_changed(&self) {
        self.peers.changed().await;
    }

    /// Apply each response to the swarm before contacting the next tracker.
    pub fn announce(
        &mut self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
    ) -> impl futures::Stream<Item = Announcement> + '_ {
        self.announce_with_left(event, uploaded, downloaded, self.left)
    }

    /// A seeding layout may change between rounds without replacing the session.
    pub fn announce_with_left(
        &mut self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
    ) -> impl futures::Stream<Item = Announcement> + '_ {
        async_stream::stream! {
            let mut round = self.access.begin().await;
            let changed_elsewhere = round.participate(&mut self.peers);
            if changed_elsewhere {
                yield Announcement::TrackerChanged;
            }
            // A concurrent seed or download just exhausted its candidates.
            // Avoid a cycle of immediate cross-swarm failovers if all are down.
            let current_only = changed_elsewhere || event == AnnounceEvent::Stopped;
            for (tier, tracker_url) in round.candidates(self.list.round(), current_only) {
                round.select(&tracker_url).await;
                if round.participate(&mut self.peers) {
                    yield Announcement::TrackerChanged;
                }
                let request = AnnounceRequest {
                    tracker_url,
                    info_hash: self.info_hash,
                    peer_id: self.peer_id,
                    port: self.port,
                    uploaded,
                    downloaded,
                    left,
                    event,
                    compact: true,
                    key: self.key,
                    numwant: Some(200),
                };
                match self.client.announce(&request, round.is_private()).await {
                    Ok(response) => {
                        self.list.apply(AnnounceOutcome::Success {
                            url: request.tracker_url.clone(),
                        });
                        yield Announcement::Response { tier, response };
                        if round.is_private() {
                            break;
                        }
                    }
                    Err(_) => {
                        // Tracker URLs often contain an account passkey. Never log them.
                        log::warn!("tracker announce (tier {tier}) failed");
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
    private_http: std::sync::OnceLock<HttpTrackerClient>,
    udp_client: tokio::sync::OnceCell<UdpTrackerClient>,
}

impl TrackerClient {
    pub fn new() -> Self {
        Self {
            http: HttpTrackerClient::new(),
            private_http: std::sync::OnceLock::new(),
            udp_client: tokio::sync::OnceCell::new(),
        }
    }

    async fn announce(&self, req: &AnnounceRequest, private: bool) -> Result<AnnounceResponse> {
        if req.tracker_url.starts_with("udp://") {
            let udp: &UdpTrackerClient = self
                .udp_client
                .get_or_try_init(|| async { UdpTrackerClient::new() })
                .await?;
            return udp.announce(req).await;
        }
        let http = if private {
            self.private_http.get_or_init(HttpTrackerClient::private)
        } else {
            &self.http
        };
        http.announce(req).await
    }
}
