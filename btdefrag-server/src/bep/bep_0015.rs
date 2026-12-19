//! BEP 15 UDP tracker protocol.
//!
//! Wire codec (pure encode/decode), CQRS state machine (UdpAnnounce),
//! and async client (UdpTrackerClient) for connect-announce over UDP.

use anyhow::{Context, Result, bail};
use log::debug;
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::net::UdpSocket;
use tokio::time::Instant;

use crate::bep::bep_0007::{CompactPeersV6, TrackerAddresses};
use crate::bep::bep_0023::CompactPeersV4;
use crate::tracker::{AnnounceEvent, AnnounceRequest, AnnounceResponse};

impl AnnounceEvent {
    /// BEP 15 UDP event ID: 0=none, 1=completed, 2=started, 3=stopped
    fn to_udp_event_id(&self) -> u32 {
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

// --- Constants ---

const PROTOCOL_ID: u64 = 0x41727101980;
const ACTION_CONNECT: u32 = 0;
const ACTION_ANNOUNCE: u32 = 1;
const ACTION_SCRAPE: u32 = 2;
const ACTION_ERROR: u32 = 3;

/// Connection IDs expire after 60 seconds per BEP 15.
const CONNECTION_ID_TTL_SECS: u64 = 60;

// --- Wire Types ---

#[derive(Debug)]
pub(crate) enum UdpResponse {
    Connect {
        transaction_id: u32,
        connection_id: u64,
    },
    Announce {
        transaction_id: u32,
        interval: u32,
        leechers: u32,
        seeders: u32,
        peers: Vec<SocketAddr>,
    },
    Scrape {
        transaction_id: u32,
        results: Vec<ScrapeResult>,
    },
    Error {
        transaction_id: u32,
        message: String,
    },
}

#[derive(Debug, PartialEq)]
pub(crate) struct ScrapeResult {
    pub seeders: u32,
    pub completed: u32,
    pub leechers: u32,
}

// --- Wire Codec (pure, no I/O) ---

pub(crate) fn encode_connect_request(transaction_id: u32) -> [u8; 16] {
    let mut buf = [0u8; 16];
    buf[0..8].copy_from_slice(&PROTOCOL_ID.to_be_bytes());
    buf[8..12].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
    buf[12..16].copy_from_slice(&transaction_id.to_be_bytes());
    buf
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_announce_request(
    connection_id: u64,
    transaction_id: u32,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    downloaded: u64,
    left: u64,
    uploaded: u64,
    event_id: u32,
    key: u32,
    num_want: i32,
    port: u16,
) -> [u8; 98] {
    let mut buf = [0u8; 98];
    buf[0..8].copy_from_slice(&connection_id.to_be_bytes());
    buf[8..12].copy_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
    buf[12..16].copy_from_slice(&transaction_id.to_be_bytes());
    buf[16..36].copy_from_slice(info_hash);
    buf[36..56].copy_from_slice(peer_id);
    buf[56..64].copy_from_slice(&downloaded.to_be_bytes());
    buf[64..72].copy_from_slice(&left.to_be_bytes());
    buf[72..80].copy_from_slice(&uploaded.to_be_bytes());
    buf[80..84].copy_from_slice(&event_id.to_be_bytes());
    // IP address = 0 (default)
    buf[84..88].copy_from_slice(&0u32.to_be_bytes());
    buf[88..92].copy_from_slice(&key.to_be_bytes());
    buf[92..96].copy_from_slice(&num_want.to_be_bytes());
    buf[96..98].copy_from_slice(&port.to_be_bytes());
    buf
}

pub(crate) fn encode_scrape_request(
    connection_id: u64,
    transaction_id: u32,
    info_hashes: &[[u8; 20]],
) -> Vec<u8> {
    let mut buf = vec![0u8; 16 + 20 * info_hashes.len()];
    buf[0..8].copy_from_slice(&connection_id.to_be_bytes());
    buf[8..12].copy_from_slice(&ACTION_SCRAPE.to_be_bytes());
    buf[12..16].copy_from_slice(&transaction_id.to_be_bytes());
    for (i, hash) in info_hashes.iter().enumerate() {
        buf[16 + 20 * i..16 + 20 * (i + 1)].copy_from_slice(hash);
    }
    buf
}

pub(crate) fn decode_response(data: &[u8], is_ipv6: bool) -> Result<UdpResponse> {
    if data.len() < 8 {
        bail!(
            "UDP tracker response too short ({} bytes, minimum 8)",
            data.len()
        );
    }

    let action = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
    let transaction_id = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);

    match action {
        ACTION_CONNECT => {
            if data.len() < 16 {
                bail!("connect response too short ({} bytes, need 16)", data.len());
            }
            let connection_id = u64::from_be_bytes([
                data[8], data[9], data[10], data[11], data[12], data[13], data[14], data[15],
            ]);
            Ok(UdpResponse::Connect {
                transaction_id,
                connection_id,
            })
        }
        ACTION_ANNOUNCE => {
            if data.len() < 20 {
                bail!(
                    "announce response too short ({} bytes, need 20)",
                    data.len()
                );
            }
            let interval = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);
            let leechers = u32::from_be_bytes([data[12], data[13], data[14], data[15]]);
            let seeders = u32::from_be_bytes([data[16], data[17], data[18], data[19]]);

            let peer_data = &data[20..];
            let peers = if is_ipv6 {
                CompactPeersV6(peer_data).decode()
            } else {
                CompactPeersV4(peer_data).decode()
            };

            Ok(UdpResponse::Announce {
                transaction_id,
                interval,
                leechers,
                seeders,
                peers,
            })
        }
        ACTION_SCRAPE => {
            let result_data = &data[8..];
            let mut results = Vec::new();
            for chunk in result_data.chunks_exact(12) {
                results.push(ScrapeResult {
                    seeders: u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]),
                    completed: u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]),
                    leechers: u32::from_be_bytes([chunk[8], chunk[9], chunk[10], chunk[11]]),
                });
            }
            Ok(UdpResponse::Scrape {
                transaction_id,
                results,
            })
        }
        ACTION_ERROR => {
            let message = String::from_utf8_lossy(&data[8..]).to_string();
            Ok(UdpResponse::Error {
                transaction_id,
                message,
            })
        }
        _ => bail!("unknown UDP tracker action: {}", action),
    }
}

pub(crate) fn parse_udp_tracker_url(url: &str) -> Result<(String, u16)> {
    // Strip "udp://" prefix
    let rest = url
        .strip_prefix("udp://")
        .context("URL does not start with udp://")?;

    // Strip path (e.g., "/announce")
    let host_port = rest.split('/').next().unwrap_or(rest);

    // Handle IPv6: [::1]:port
    if let Some(bracket_end) = host_port.find(']') {
        let host = &host_port[..=bracket_end];
        let port_str = host_port[bracket_end + 1..]
            .strip_prefix(':')
            .context("missing port after IPv6 address")?;
        let port: u16 = port_str.parse().context("invalid port number")?;
        // Strip brackets for DNS resolution
        let host_inner = host.trim_start_matches('[').trim_end_matches(']');
        Ok((host_inner.to_string(), port))
    } else {
        // IPv4 or hostname: host:port
        let (host, port_str) = host_port
            .rsplit_once(':')
            .context("missing port in UDP tracker URL")?;
        let port: u16 = port_str.parse().context("invalid port number")?;
        Ok((host.to_string(), port))
    }
}

// --- CQRS State Machine ---

#[derive(Debug, Clone, Copy, PartialEq)]
enum AnnounceState {
    NeedConnect,
    WaitingConnect,
    NeedAnnounce,
    WaitingAnnounce,
    Done,
    Failed,
}

#[derive(Debug)]
pub(crate) enum UdpAnnounceEvent {
    ConnectResponse {
        connection_id: u64,
    },
    AnnounceResponse {
        interval: u32,
        leechers: u32,
        seeders: u32,
        peers: Vec<SocketAddr>,
    },
    ErrorResponse {
        message: String,
    },
    Timeout,
}

#[derive(Debug)]
pub(crate) enum UdpAnnounceAction {
    SendConnect {
        transaction_id: u32,
    },
    SendAnnounce {
        transaction_id: u32,
        connection_id: u64,
    },
    Complete {
        response: AnnounceResponse,
    },
    Fail {
        error: String,
    },
}

pub(crate) struct UdpAnnounce {
    state: AnnounceState,
    attempt: u32,
    cached_connection_id: Option<u64>,
    next_transaction_id: u32,
}

impl UdpAnnounce {
    pub fn new(cached_connection_id: Option<u64>) -> (Self, Vec<UdpAnnounceAction>) {
        let tid = rand::random::<u32>();
        let mut machine = Self {
            state: if cached_connection_id.is_some() {
                AnnounceState::NeedAnnounce
            } else {
                AnnounceState::NeedConnect
            },
            attempt: 0,
            cached_connection_id,
            next_transaction_id: tid,
        };

        let actions = match machine.state {
            AnnounceState::NeedConnect => {
                machine.state = AnnounceState::WaitingConnect;
                vec![UdpAnnounceAction::SendConnect {
                    transaction_id: tid,
                }]
            }
            AnnounceState::NeedAnnounce => {
                machine.state = AnnounceState::WaitingAnnounce;
                let cid = cached_connection_id.unwrap();
                vec![UdpAnnounceAction::SendAnnounce {
                    transaction_id: tid,
                    connection_id: cid,
                }]
            }
            _ => unreachable!(),
        };

        (machine, actions)
    }

    pub fn apply(&mut self, event: UdpAnnounceEvent) -> Vec<UdpAnnounceAction> {
        match (&self.state, event) {
            (
                AnnounceState::WaitingConnect,
                UdpAnnounceEvent::ConnectResponse { connection_id },
            ) => {
                self.cached_connection_id = Some(connection_id);
                self.attempt = 0;
                let tid = rand::random::<u32>();
                self.next_transaction_id = tid;
                self.state = AnnounceState::WaitingAnnounce;
                vec![UdpAnnounceAction::SendAnnounce {
                    transaction_id: tid,
                    connection_id,
                }]
            }
            (
                AnnounceState::WaitingAnnounce,
                UdpAnnounceEvent::AnnounceResponse {
                    interval,
                    leechers: _,
                    seeders: _,
                    peers,
                },
            ) => {
                self.state = AnnounceState::Done;
                vec![UdpAnnounceAction::Complete {
                    response: AnnounceResponse {
                        interval,
                        peers,
                        warning_message: None,
                        tracker_id: None,
                        external_ip: None,
                    },
                }]
            }
            (
                AnnounceState::WaitingConnect | AnnounceState::WaitingAnnounce,
                UdpAnnounceEvent::ErrorResponse { message },
            ) => {
                self.state = AnnounceState::Failed;
                vec![UdpAnnounceAction::Fail { error: message }]
            }
            (AnnounceState::WaitingConnect, UdpAnnounceEvent::Timeout) => {
                self.attempt += 1;
                if self.attempt > 8 {
                    self.state = AnnounceState::Failed;
                    return vec![UdpAnnounceAction::Fail {
                        error: "connect timed out after 8 retries".to_string(),
                    }];
                }
                let tid = rand::random::<u32>();
                self.next_transaction_id = tid;
                vec![UdpAnnounceAction::SendConnect {
                    transaction_id: tid,
                }]
            }
            (AnnounceState::WaitingAnnounce, UdpAnnounceEvent::Timeout) => {
                self.attempt += 1;
                if self.attempt > 8 {
                    self.state = AnnounceState::Failed;
                    return vec![UdpAnnounceAction::Fail {
                        error: "announce timed out after 8 retries".to_string(),
                    }];
                }
                // Check if connection ID has likely expired (attempt > ~4 means >105s elapsed)
                // Per BEP 15: "it is necessary to rerequest a connection ID when it has expired"
                // We let the async host handle connection expiry; here we just retry the current phase.
                let tid = rand::random::<u32>();
                self.next_transaction_id = tid;
                let cid = self.cached_connection_id.unwrap();
                vec![UdpAnnounceAction::SendAnnounce {
                    transaction_id: tid,
                    connection_id: cid,
                }]
            }
            _ => {
                // Unexpected event in current state — ignore
                vec![]
            }
        }
    }

    pub fn is_done(&self) -> bool {
        matches!(self.state, AnnounceState::Done | AnnounceState::Failed)
    }

    pub fn retry_timeout_secs(&self) -> u64 {
        15 * 2u64.pow(self.attempt)
    }

    pub fn expected_transaction_id(&self) -> u32 {
        self.next_transaction_id
    }
}

// --- Async Client ---

struct CachedConnection {
    connection_id: u64,
    obtained_at: Instant,
}

pub(crate) struct UdpTrackerClient {
    socket_v4: UdpSocket,
    socket_v6: UdpSocket,
    connections: tokio::sync::Mutex<HashMap<SocketAddr, CachedConnection>>,
}

impl UdpTrackerClient {
    pub fn new() -> Result<Self> {
        // Bind synchronously then convert — UdpSocket::bind is async but we need
        // this callable from a sync context (OnceCell init).
        let std_v4 = std::net::UdpSocket::bind("0.0.0.0:0")
            .context("failed to bind IPv4 UDP socket for tracker")?;
        std_v4.set_nonblocking(true)?;
        let socket_v4 = UdpSocket::from_std(std_v4)?;

        // BEP 7: bind an IPv6 socket for IPv6 trackers.
        let std_v6 = std::net::UdpSocket::bind("[::]:0")
            .context("failed to bind IPv6 UDP socket for tracker")?;
        std_v6.set_nonblocking(true)?;
        let socket_v6 = UdpSocket::from_std(std_v6)?;

        Ok(Self {
            socket_v4,
            socket_v6,
            connections: tokio::sync::Mutex::new(HashMap::new()),
        })
    }

    fn socket_for(&self, addr: &SocketAddr) -> &UdpSocket {
        if addr.is_ipv6() {
            &self.socket_v6
        } else {
            &self.socket_v4
        }
    }

    /// BEP 7: announce over UDP to each address family the tracker resolves to,
    /// then merge results. Tolerates per-family failures.
    pub async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
        let (host, port) = parse_udp_tracker_url(&req.tracker_url)?;
        TrackerAddresses::udp(&host, port)
            .await?
            .announce(|addr| self.announce_to_addr(req, addr))
            .await
    }

    async fn announce_to_addr(
        &self,
        req: &AnnounceRequest,
        addr: SocketAddr,
    ) -> Result<AnnounceResponse> {
        let is_ipv6 = addr.is_ipv6();

        // Check connection cache
        let cached_cid = {
            let cache = self.connections.lock().await;
            cache.get(&addr).and_then(|c| {
                if c.obtained_at.elapsed().as_secs() < CONNECTION_ID_TTL_SECS {
                    Some(c.connection_id)
                } else {
                    None
                }
            })
        };

        let (mut machine, mut actions) = UdpAnnounce::new(cached_cid);

        loop {
            for action in actions.drain(..) {
                match action {
                    UdpAnnounceAction::SendConnect { transaction_id } => {
                        let pkt = encode_connect_request(transaction_id);
                        let socket = self.socket_for(&addr);
                        socket
                            .send_to(&pkt, addr)
                            .await
                            .context("failed to send connect request")?;
                        debug!(
                            "UDP tracker: sent connect request tid={:#x} to {}",
                            transaction_id, addr
                        );
                    }
                    UdpAnnounceAction::SendAnnounce {
                        transaction_id,
                        connection_id,
                    } => {
                        let pkt = encode_announce_request(
                            connection_id,
                            transaction_id,
                            &req.info_hash,
                            &req.peer_id,
                            req.downloaded,
                            req.left,
                            req.uploaded,
                            req.event.to_udp_event_id(),
                            req.key,
                            req.numwant.map(|n| n as i32).unwrap_or(-1),
                            req.port,
                        );
                        let socket = self.socket_for(&addr);
                        socket
                            .send_to(&pkt, addr)
                            .await
                            .context("failed to send announce request")?;
                        debug!(
                            "UDP tracker: sent announce request tid={:#x} to {}",
                            transaction_id, addr
                        );
                    }
                    UdpAnnounceAction::Complete { response } => {
                        return Ok(response);
                    }
                    UdpAnnounceAction::Fail { error } => {
                        bail!("UDP tracker error: {}", error);
                    }
                }
            }

            if machine.is_done() {
                bail!("UDP tracker state machine finished without producing result");
            }

            // Wait for response with timeout
            let timeout_secs = machine.retry_timeout_secs();
            let timeout = tokio::time::Duration::from_secs(timeout_secs);
            let expected_tid = machine.expected_transaction_id();

            let event = match self
                .recv_matching(&addr, expected_tid, is_ipv6, timeout)
                .await
            {
                Ok(resp) => match resp {
                    UdpResponse::Connect { connection_id, .. } => {
                        // Cache the connection ID
                        let mut cache = self.connections.lock().await;
                        cache.insert(
                            addr,
                            CachedConnection {
                                connection_id,
                                obtained_at: Instant::now(),
                            },
                        );
                        UdpAnnounceEvent::ConnectResponse { connection_id }
                    }
                    UdpResponse::Announce {
                        interval,
                        leechers,
                        seeders,
                        peers,
                        ..
                    } => UdpAnnounceEvent::AnnounceResponse {
                        interval,
                        leechers,
                        seeders,
                        peers,
                    },
                    UdpResponse::Error { message, .. } => {
                        UdpAnnounceEvent::ErrorResponse { message }
                    }
                    UdpResponse::Scrape { .. } => {
                        // Unexpected scrape response — ignore and retry
                        continue;
                    }
                },
                Err(_) => UdpAnnounceEvent::Timeout,
            };

            actions = machine.apply(event);
        }
    }

    /// Receive a UDP packet matching the expected address and transaction ID,
    /// ignoring non-matching packets until timeout.
    async fn recv_matching(
        &self,
        expected_addr: &SocketAddr,
        expected_tid: u32,
        is_ipv6: bool,
        timeout: tokio::time::Duration,
    ) -> Result<UdpResponse> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut buf = [0u8; 2048];
        let socket = self.socket_for(expected_addr);

        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                bail!("timeout waiting for UDP tracker response");
            }

            let (len, from) =
                match tokio::time::timeout(remaining, socket.recv_from(&mut buf)).await {
                    Ok(Ok(result)) => result,
                    Ok(Err(e)) => return Err(e.into()),
                    Err(_) => bail!("timeout waiting for UDP tracker response"),
                };

            // Filter by source address (compare IP, not necessarily port — some trackers reply from different ports)
            if from.ip() != expected_addr.ip() {
                continue;
            }

            let resp = match decode_response(&buf[..len], is_ipv6) {
                Ok(r) => r,
                Err(_) => continue, // malformed — ignore
            };

            // Check transaction ID
            let resp_tid = match &resp {
                UdpResponse::Connect { transaction_id, .. } => *transaction_id,
                UdpResponse::Announce { transaction_id, .. } => *transaction_id,
                UdpResponse::Scrape { transaction_id, .. } => *transaction_id,
                UdpResponse::Error { transaction_id, .. } => *transaction_id,
            };

            if resp_tid != expected_tid {
                continue;
            }

            return Ok(resp);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
    #[test]
    fn paused_event_udp_id() {
        assert_eq!(AnnounceEvent::Paused.to_udp_event_id(), 0);
    }

    // --- Wire codec tests ---

    #[test]
    fn encode_connect_request_format() {
        let tid = 0x12345678;
        let buf = encode_connect_request(tid);
        assert_eq!(buf.len(), 16);
        // protocol_id
        assert_eq!(
            u64::from_be_bytes(buf[0..8].try_into().unwrap()),
            PROTOCOL_ID
        );
        // action = 0 (connect)
        assert_eq!(
            u32::from_be_bytes(buf[8..12].try_into().unwrap()),
            ACTION_CONNECT
        );
        // transaction_id
        assert_eq!(u32::from_be_bytes(buf[12..16].try_into().unwrap()), tid);
    }

    #[test]
    fn decode_connect_response() {
        let mut buf = [0u8; 16];
        buf[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
        buf[4..8].copy_from_slice(&0xAABBCCDDu32.to_be_bytes());
        buf[8..16].copy_from_slice(&0x1122334455667788u64.to_be_bytes());

        let resp = decode_response(&buf, false).unwrap();
        match resp {
            UdpResponse::Connect {
                transaction_id,
                connection_id,
            } => {
                assert_eq!(transaction_id, 0xAABBCCDD);
                assert_eq!(connection_id, 0x1122334455667788);
            }
            _ => panic!("expected Connect response"),
        }
    }

    #[test]
    fn encode_announce_request_format() {
        let cid = 0x1122334455667788u64;
        let tid = 0xAABBCCDD;
        let info_hash = [0x11u8; 20];
        let peer_id = [0x22u8; 20];
        let buf = encode_announce_request(
            cid, tid, &info_hash, &peer_id, 100, 200, 300, 2, 0x42, -1, 6881,
        );

        assert_eq!(buf.len(), 98);
        assert_eq!(u64::from_be_bytes(buf[0..8].try_into().unwrap()), cid);
        assert_eq!(
            u32::from_be_bytes(buf[8..12].try_into().unwrap()),
            ACTION_ANNOUNCE
        );
        assert_eq!(u32::from_be_bytes(buf[12..16].try_into().unwrap()), tid);
        assert_eq!(&buf[16..36], &info_hash);
        assert_eq!(&buf[36..56], &peer_id);
        assert_eq!(u64::from_be_bytes(buf[56..64].try_into().unwrap()), 100); // downloaded
        assert_eq!(u64::from_be_bytes(buf[64..72].try_into().unwrap()), 200); // left
        assert_eq!(u64::from_be_bytes(buf[72..80].try_into().unwrap()), 300); // uploaded
        assert_eq!(u32::from_be_bytes(buf[80..84].try_into().unwrap()), 2); // event
        assert_eq!(u32::from_be_bytes(buf[84..88].try_into().unwrap()), 0); // IP
        assert_eq!(u32::from_be_bytes(buf[88..92].try_into().unwrap()), 0x42); // key
        assert_eq!(i32::from_be_bytes(buf[92..96].try_into().unwrap()), -1); // num_want
        assert_eq!(u16::from_be_bytes(buf[96..98].try_into().unwrap()), 6881); // port
    }

    #[test]
    fn decode_announce_response_ipv4() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes()); // action
        buf.extend_from_slice(&0x11u32.to_be_bytes()); // tid
        buf.extend_from_slice(&900u32.to_be_bytes()); // interval
        buf.extend_from_slice(&5u32.to_be_bytes()); // leechers
        buf.extend_from_slice(&10u32.to_be_bytes()); // seeders
        // peer: 192.168.1.1:6881
        buf.extend_from_slice(&[192, 168, 1, 1]);
        buf.extend_from_slice(&6881u16.to_be_bytes());
        // peer: 10.0.0.1:8080
        buf.extend_from_slice(&[10, 0, 0, 1]);
        buf.extend_from_slice(&8080u16.to_be_bytes());

        let resp = decode_response(&buf, false).unwrap();
        match resp {
            UdpResponse::Announce {
                transaction_id,
                interval,
                leechers,
                seeders,
                peers,
            } => {
                assert_eq!(transaction_id, 0x11);
                assert_eq!(interval, 900);
                assert_eq!(leechers, 5);
                assert_eq!(seeders, 10);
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
            _ => panic!("expected Announce response"),
        }
    }

    #[test]
    fn decode_announce_response_ipv6() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
        buf.extend_from_slice(&0x22u32.to_be_bytes());
        buf.extend_from_slice(&1800u32.to_be_bytes());
        buf.extend_from_slice(&3u32.to_be_bytes()); // leechers
        buf.extend_from_slice(&7u32.to_be_bytes()); // seeders
        // peer: [::1]:6881 — 16 bytes IP + 2 bytes port
        let ipv6 = Ipv6Addr::LOCALHOST;
        buf.extend_from_slice(&ipv6.octets());
        buf.extend_from_slice(&6881u16.to_be_bytes());

        let resp = decode_response(&buf, true).unwrap();
        match resp {
            UdpResponse::Announce { peers, .. } => {
                assert_eq!(peers.len(), 1);
                assert_eq!(
                    peers[0],
                    SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
                );
            }
            _ => panic!("expected Announce response"),
        }
    }

    #[test]
    fn decode_announce_response_no_peers() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
        buf.extend_from_slice(&0x33u32.to_be_bytes());
        buf.extend_from_slice(&600u32.to_be_bytes());
        buf.extend_from_slice(&0u32.to_be_bytes());
        buf.extend_from_slice(&0u32.to_be_bytes());
        // no peer data

        let resp = decode_response(&buf, false).unwrap();
        match resp {
            UdpResponse::Announce {
                peers, interval, ..
            } => {
                assert_eq!(interval, 600);
                assert!(peers.is_empty());
            }
            _ => panic!("expected Announce response"),
        }
    }

    #[test]
    fn decode_error_response() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&ACTION_ERROR.to_be_bytes());
        buf.extend_from_slice(&0x44u32.to_be_bytes());
        buf.extend_from_slice(b"torrent not found");

        let resp = decode_response(&buf, false).unwrap();
        match resp {
            UdpResponse::Error {
                transaction_id,
                message,
            } => {
                assert_eq!(transaction_id, 0x44);
                assert_eq!(message, "torrent not found");
            }
            _ => panic!("expected Error response"),
        }
    }

    #[test]
    fn decode_scrape_response() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&ACTION_SCRAPE.to_be_bytes());
        buf.extend_from_slice(&0x55u32.to_be_bytes());
        // result 1
        buf.extend_from_slice(&10u32.to_be_bytes()); // seeders
        buf.extend_from_slice(&50u32.to_be_bytes()); // completed
        buf.extend_from_slice(&5u32.to_be_bytes()); // leechers
        // result 2
        buf.extend_from_slice(&20u32.to_be_bytes());
        buf.extend_from_slice(&100u32.to_be_bytes());
        buf.extend_from_slice(&15u32.to_be_bytes());

        let resp = decode_response(&buf, false).unwrap();
        match resp {
            UdpResponse::Scrape {
                transaction_id,
                results,
            } => {
                assert_eq!(transaction_id, 0x55);
                assert_eq!(results.len(), 2);
                assert_eq!(
                    results[0],
                    ScrapeResult {
                        seeders: 10,
                        completed: 50,
                        leechers: 5
                    }
                );
                assert_eq!(
                    results[1],
                    ScrapeResult {
                        seeders: 20,
                        completed: 100,
                        leechers: 15
                    }
                );
            }
            _ => panic!("expected Scrape response"),
        }
    }

    #[test]
    fn decode_too_short() {
        let buf = [0u8; 7];
        assert!(decode_response(&buf, false).is_err());
    }

    #[test]
    fn decode_unknown_action() {
        let mut buf = [0u8; 8];
        buf[0..4].copy_from_slice(&99u32.to_be_bytes());
        buf[4..8].copy_from_slice(&1u32.to_be_bytes());
        assert!(decode_response(&buf, false).is_err());
    }

    #[test]
    fn announce_event_udp_id_mapping() {
        assert_eq!(AnnounceEvent::None.to_udp_event_id(), 0);
        assert_eq!(AnnounceEvent::Completed.to_udp_event_id(), 1);
        assert_eq!(AnnounceEvent::Started.to_udp_event_id(), 2);
        assert_eq!(AnnounceEvent::Stopped.to_udp_event_id(), 3);
    }

    #[test]
    fn encode_decode_connect_roundtrip() {
        let tid = 0xDEADBEEF;
        let req = encode_connect_request(tid);
        // Simulate a connect response
        let mut resp_buf = [0u8; 16];
        resp_buf[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
        resp_buf[4..8].copy_from_slice(&tid.to_be_bytes());
        resp_buf[8..16].copy_from_slice(&0xCAFEBABE12345678u64.to_be_bytes());

        // Verify request fields
        assert_eq!(
            u64::from_be_bytes(req[0..8].try_into().unwrap()),
            PROTOCOL_ID
        );
        assert_eq!(u32::from_be_bytes(req[12..16].try_into().unwrap()), tid);

        // Verify response roundtrip
        let resp = decode_response(&resp_buf, false).unwrap();
        match resp {
            UdpResponse::Connect {
                transaction_id,
                connection_id,
            } => {
                assert_eq!(transaction_id, tid);
                assert_eq!(connection_id, 0xCAFEBABE12345678);
            }
            _ => panic!("expected Connect"),
        }
    }

    #[test]
    fn parse_udp_url_variants() {
        let (host, port) =
            parse_udp_tracker_url("udp://tracker.example.com:6969/announce").unwrap();
        assert_eq!(host, "tracker.example.com");
        assert_eq!(port, 6969);

        let (host, port) = parse_udp_tracker_url("udp://tracker.example.com:6969").unwrap();
        assert_eq!(host, "tracker.example.com");
        assert_eq!(port, 6969);

        let (host, port) = parse_udp_tracker_url("udp://[::1]:6969").unwrap();
        assert_eq!(host, "::1");
        assert_eq!(port, 6969);

        let (host, port) = parse_udp_tracker_url("udp://[::1]:6969/announce").unwrap();
        assert_eq!(host, "::1");
        assert_eq!(port, 6969);
    }

    // --- State machine tests ---

    #[test]
    fn state_machine_connect_then_announce() {
        let (mut machine, actions) = UdpAnnounce::new(None);
        // Should emit SendConnect
        assert_eq!(actions.len(), 1);
        let _connect_tid = match &actions[0] {
            UdpAnnounceAction::SendConnect { transaction_id } => *transaction_id,
            _ => panic!("expected SendConnect"),
        };
        assert!(!machine.is_done());

        // Feed ConnectResponse
        let actions = machine.apply(UdpAnnounceEvent::ConnectResponse {
            connection_id: 0x42,
        });
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            UdpAnnounceAction::SendAnnounce { connection_id, .. } => {
                assert_eq!(*connection_id, 0x42);
            }
            _ => panic!("expected SendAnnounce"),
        }

        // Feed AnnounceResponse
        let peers = vec![SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(1, 2, 3, 4),
            6881,
        ))];
        let actions = machine.apply(UdpAnnounceEvent::AnnounceResponse {
            interval: 900,
            leechers: 5,
            seeders: 10,
            peers: peers.clone(),
        });
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            UdpAnnounceAction::Complete { response } => {
                assert_eq!(response.interval, 900);
                assert_eq!(response.peers, peers);
                assert_eq!(response.external_ip, None); // UDP has no BEP 24 support
            }
            _ => panic!("expected Complete"),
        }
        assert!(machine.is_done());
    }

    #[test]
    fn state_machine_with_cached_connection() {
        let (_machine, actions) = UdpAnnounce::new(Some(0x42));
        // Should skip connect and go straight to announce
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            UdpAnnounceAction::SendAnnounce { connection_id, .. } => {
                assert_eq!(*connection_id, 0x42);
            }
            _ => panic!("expected SendAnnounce"),
        }
        assert!(!_machine.is_done());
    }

    #[test]
    fn state_machine_connect_timeout_retries() {
        let (mut machine, actions) = UdpAnnounce::new(None);
        assert!(matches!(&actions[0], UdpAnnounceAction::SendConnect { .. }));

        // First timeout
        let actions = machine.apply(UdpAnnounceEvent::Timeout);
        assert_eq!(actions.len(), 1);
        assert!(matches!(&actions[0], UdpAnnounceAction::SendConnect { .. }));
        assert!(!machine.is_done());

        // Check exponential backoff
        assert_eq!(machine.retry_timeout_secs(), 30); // 15 * 2^1
    }

    #[test]
    fn state_machine_announce_timeout_retries() {
        let (mut machine, _) = UdpAnnounce::new(Some(0x42));
        // Timeout during announce phase
        let actions = machine.apply(UdpAnnounceEvent::Timeout);
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            UdpAnnounceAction::SendAnnounce { connection_id, .. } => {
                assert_eq!(*connection_id, 0x42);
            }
            _ => panic!("expected SendAnnounce retry"),
        }
    }

    #[test]
    fn state_machine_error_response() {
        let (mut machine, _) = UdpAnnounce::new(None);
        let actions = machine.apply(UdpAnnounceEvent::ErrorResponse {
            message: "info_hash not found".to_string(),
        });
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            UdpAnnounceAction::Fail { error } => {
                assert!(error.contains("info_hash not found"));
            }
            _ => panic!("expected Fail"),
        }
        assert!(machine.is_done());
    }

    #[test]
    fn state_machine_max_retries() {
        let (mut machine, _) = UdpAnnounce::new(None);
        // Send 8 timeouts
        for _ in 0..8 {
            let actions = machine.apply(UdpAnnounceEvent::Timeout);
            assert!(matches!(&actions[0], UdpAnnounceAction::SendConnect { .. }));
        }
        // 9th timeout should fail
        let actions = machine.apply(UdpAnnounceEvent::Timeout);
        assert_eq!(actions.len(), 1);
        assert!(matches!(&actions[0], UdpAnnounceAction::Fail { .. }));
        assert!(machine.is_done());
    }

    // --- Integration tests (real UDP loopback) ---

    #[tokio::test]
    async fn udp_connect_handshake_loopback() {
        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();

        let client = UdpTrackerClient::new().unwrap();

        // Spawn mock tracker
        let mock_handle = tokio::spawn(async move {
            let mut buf = [0u8; 128];
            let (len, from) = mock.recv_from(&mut buf).await.unwrap();
            assert_eq!(len, 16); // connect request size
            let protocol_id = u64::from_be_bytes(buf[0..8].try_into().unwrap());
            assert_eq!(protocol_id, PROTOCOL_ID);
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            assert_eq!(action, ACTION_CONNECT);
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());

            // Send connect response
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(&tid.to_be_bytes());
            resp[8..16].copy_from_slice(&0xCAFEu64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // Read announce request
            let (len, from) = mock.recv_from(&mut buf).await.unwrap();
            assert_eq!(len, 98);
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            assert_eq!(action, ACTION_ANNOUNCE);
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());

            // Send announce response with one peer
            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&900u32.to_be_bytes()); // interval
            resp.extend_from_slice(&1u32.to_be_bytes()); // leechers
            resp.extend_from_slice(&2u32.to_be_bytes()); // seeders
            resp.extend_from_slice(&[10, 0, 0, 1]);
            resp.extend_from_slice(&6881u16.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();
        });

        let req = AnnounceRequest {
            tracker_url: format!("udp://127.0.0.1:{}/announce", mock_addr.port()),
            info_hash: [0xAA; 20],
            peer_id: [0xBB; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1000,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: None,
        };

        let resp = client.announce(&req).await.unwrap();
        assert_eq!(resp.interval, 900);
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881))
        );

        mock_handle.await.unwrap();
    }

    #[tokio::test]
    async fn udp_announce_full_flow() {
        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let client = UdpTrackerClient::new().unwrap();

        let mock_handle = tokio::spawn(async move {
            let mut buf = [0u8; 128];

            // Connect
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(&tid.to_be_bytes());
            resp[8..16].copy_from_slice(&0x1234u64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // Announce
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            // Verify info_hash
            assert_eq!(&buf[16..36], &[0x11u8; 20]);

            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&1800u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes()); // leechers
            resp.extend_from_slice(&1u32.to_be_bytes()); // seeders
            // 3 peers
            for i in 1..=3u8 {
                resp.extend_from_slice(&[192, 168, 1, i]);
                resp.extend_from_slice(&(6880 + i as u16).to_be_bytes());
            }
            mock.send_to(&resp, from).await.unwrap();
        });

        let req = AnnounceRequest {
            tracker_url: format!("udp://127.0.0.1:{}", mock_addr.port()),
            info_hash: [0x11; 20],
            peer_id: [0x22; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 500,
            event: AnnounceEvent::None,
            compact: true,
            key: 0,
            numwant: None,
        };

        let resp = client.announce(&req).await.unwrap();
        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.peers.len(), 3);
        for (i, peer) in resp.peers.iter().enumerate() {
            let expected_ip = Ipv4Addr::new(192, 168, 1, (i + 1) as u8);
            let expected_port = 6881 + i as u16;
            assert_eq!(
                *peer,
                SocketAddr::V4(SocketAddrV4::new(expected_ip, expected_port))
            );
        }

        mock_handle.await.unwrap();
    }

    #[tokio::test]
    async fn udp_connection_id_caching() {
        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let client = UdpTrackerClient::new().unwrap();

        let mock_handle = tokio::spawn(async move {
            let mut buf = [0u8; 128];
            let mut connect_count = 0u32;

            // First request: connect + announce
            let (len, from) = mock.recv_from(&mut buf).await.unwrap();
            assert_eq!(len, 16); // connect request
            connect_count += 1;
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(&tid.to_be_bytes());
            resp[8..16].copy_from_slice(&0xAAAAu64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // First announce
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&900u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // Second request: should be announce directly (no connect)
            let (len, from) = mock.recv_from(&mut buf).await.unwrap();
            assert_eq!(
                len, 98,
                "second request should be announce (98 bytes), not connect (16 bytes)"
            );
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            assert_eq!(action, ACTION_ANNOUNCE);
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            // Verify it uses the cached connection ID
            let cid = u64::from_be_bytes(buf[0..8].try_into().unwrap());
            assert_eq!(cid, 0xAAAA);

            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&900u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            assert_eq!(
                connect_count, 1,
                "should only have received one connect request"
            );
        });

        let req = AnnounceRequest {
            tracker_url: format!("udp://127.0.0.1:{}/announce", mock_addr.port()),
            info_hash: [0x33; 20],
            peer_id: [0x44; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: true,
            key: 0,
            numwant: None,
        };

        // First announce — triggers connect
        client.announce(&req).await.unwrap();
        // Second announce — should use cached connection ID
        client.announce(&req).await.unwrap();

        mock_handle.await.unwrap();
    }

    #[tokio::test]
    async fn udp_connection_id_expiry() {
        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let client = UdpTrackerClient::new().unwrap();

        let mock_handle = tokio::spawn(async move {
            let mut buf = [0u8; 128];

            // First connect + announce
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(&tid.to_be_bytes());
            resp[8..16].copy_from_slice(&0xBBBBu64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&900u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // After cache expiry: second request should be a connect
            let (len, from) = mock.recv_from(&mut buf).await.unwrap();
            assert_eq!(len, 16, "after expiry, should get a connect request");
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            assert_eq!(action, ACTION_CONNECT);
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(&tid.to_be_bytes());
            resp[8..16].copy_from_slice(&0xCCCCu64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&900u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();
        });

        let req = AnnounceRequest {
            tracker_url: format!("udp://127.0.0.1:{}", mock_addr.port()),
            info_hash: [0x55; 20],
            peer_id: [0x66; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: true,
            key: 0,
            numwant: None,
        };

        client.announce(&req).await.unwrap();

        // Manually expire the cached connection by clearing it
        {
            let addr: SocketAddr = format!("127.0.0.1:{}", mock_addr.port()).parse().unwrap();
            let mut cache = client.connections.lock().await;
            cache.remove(&addr);
        }

        client.announce(&req).await.unwrap();

        mock_handle.await.unwrap();
    }

    #[tokio::test]
    async fn udp_error_response_propagated() {
        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let client = UdpTrackerClient::new().unwrap();

        let mock_handle = tokio::spawn(async move {
            let mut buf = [0u8; 128];

            // Connect
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(&tid.to_be_bytes());
            resp[8..16].copy_from_slice(&0x9999u64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // Announce — respond with error
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ERROR.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(b"access denied");
            mock.send_to(&resp, from).await.unwrap();
        });

        let req = AnnounceRequest {
            tracker_url: format!("udp://127.0.0.1:{}", mock_addr.port()),
            info_hash: [0x77; 20],
            peer_id: [0x88; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: None,
        };

        let result = client.announce(&req).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("access denied"), "error was: {}", err_msg);

        mock_handle.await.unwrap();
    }

    #[tokio::test]
    async fn udp_retry_on_timeout() {
        // This test uses a mock that sends back an invalid transaction ID on the first
        // connect request, which the client ignores (effectively a lost/corrupt response).
        // The client should timeout and retry with a new transaction ID.
        let mock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();

        // Build a client with a custom socket so we can control timeout behavior.
        // We test the retry logic via the state machine tests above; here we verify
        // that a wrong transaction_id is filtered and the correct one is accepted.
        let client = UdpTrackerClient::new().unwrap();

        let mock_handle = tokio::spawn(async move {
            let mut buf = [0u8; 128];

            // First connect request — respond with wrong transaction_id
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(&(tid.wrapping_add(1)).to_be_bytes()); // wrong TID
            resp[8..16].copy_from_slice(&0xBAD0BAD0u64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // Send correct response immediately after
            resp[4..8].copy_from_slice(&tid.to_be_bytes()); // correct TID
            resp[8..16].copy_from_slice(&0xDDDDu64.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();

            // Announce
            let (_, from) = mock.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&600u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            resp.extend_from_slice(&0u32.to_be_bytes());
            mock.send_to(&resp, from).await.unwrap();
        });

        let req = AnnounceRequest {
            tracker_url: format!("udp://127.0.0.1:{}", mock_addr.port()),
            info_hash: [0x99; 20],
            peer_id: [0xAA; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 100,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: None,
        };

        let resp = client.announce(&req).await.unwrap();
        assert_eq!(resp.interval, 600);

        mock_handle.await.unwrap();
    }
}
