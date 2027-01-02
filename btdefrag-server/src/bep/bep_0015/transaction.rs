//! A transaction owns exactly one timed request. The tracker-assigned
//! connection ID belongs to the socket that received it and expires in 60 s.
//! Reconnecting mid-request does not replenish the retry budget.
use super::{AnnounceRequest, AnnounceResponse, ScrapeResult};
use crate::bep::{bep_0007::CompactPeersV6, bep_0023::CompactPeersV4};
use crate::tracker::AnnounceEvent;
use anyhow::{Result, ensure};
use bytes::{Buf, BufMut};
use tokio::time::{Duration, Instant};

const PROTOCOL_ID: u64 = 0x41727101980;
const CONNECT: u32 = 0;
const ANNOUNCE: u32 = 1;
const SCRAPE: u32 = 2;
const ERROR: u32 = 3;

impl From<AnnounceEvent> for u32 {
    fn from(event: AnnounceEvent) -> u32 {
        match event {
            // BEP 21 defines no UDP event for a partial seed.
            AnnounceEvent::None | AnnounceEvent::Paused => 0,
            AnnounceEvent::Completed => 1,
            AnnounceEvent::Started => 2,
            AnnounceEvent::Stopped => 3,
        }
    }
}

impl AnnounceRequest {
    /// The 32-bit IP field is zero for both families. The UDP packet's
    /// address family, not this field, determines the response stride.
    fn append_udp(&self, packet: &mut Vec<u8>) -> Result<()> {
        packet.extend_from_slice(&self.info_hash);
        packet.extend_from_slice(&self.peer_id);
        packet.put_u64(self.downloaded);
        packet.put_u64(self.left);
        packet.put_u64(self.uploaded);
        packet.put_u32(self.event.into());
        packet.put_u32(0);
        packet.put_u32(self.key);
        packet.put_i32(self.numwant.map(i32::try_from).transpose()?.unwrap_or(-1));
        packet.put_u16(self.port);
        self.append_udp_options(packet)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Operation<'a> {
    Announce(&'a AnnounceRequest),
    Scrape(&'a [[u8; 20]]),
}

impl Operation<'_> {
    pub(super) const BATCH_SIZE: usize = 74;

    fn action(self) -> u32 {
        match self {
            Self::Announce(_) => ANNOUNCE,
            Self::Scrape(_) => SCRAPE,
        }
    }

    fn append(self, packet: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Announce(request) => request.append_udp(packet),
            Self::Scrape(hashes) => {
                ensure!(
                    (1..=Self::BATCH_SIZE).contains(&hashes.len()),
                    "invalid UDP scrape batch"
                );
                packet.extend_from_slice(hashes.as_flattened());
                Ok(())
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Lease {
    id: u64,
    received: Instant,
}

impl Lease {
    pub(super) fn fresh(self, now: Instant) -> bool {
        now.duration_since(self.received) < Duration::from_secs(60)
    }
}

pub(super) struct Transaction<'a> {
    request: Operation<'a>,
    transaction_id: u32,
    lease: Option<Lease>,
    attempt: u8,
}

pub(super) enum Transition<'a> {
    Send(Transaction<'a>),
    Complete(Lease, Reply),
    Error(String),
}

#[derive(Debug)]
pub(super) enum Reply {
    Announced(AnnounceResponse),
    Scraped(Vec<ScrapeResult>),
}

impl<'a> Transaction<'a> {
    pub(super) fn begin(request: Operation<'a>, cached: Option<Lease>, now: Instant) -> Self {
        Self {
            request,
            transaction_id: rand::random(),
            lease: cached.filter(|lease| lease.fresh(now)),
            attempt: 0,
        }
    }

    pub(super) fn delay(&self) -> Duration {
        Duration::from_secs(15 << self.attempt)
    }

    pub(super) fn sent(&self, registration: &super::Registration) {
        if self.action() == ANNOUNCE {
            registration.submitted();
        }
    }

    pub(super) fn retry(self, now: Instant) -> Result<Self> {
        ensure!(self.attempt < 8, super::TrackerProblem::Timeout);
        Ok(Self {
            attempt: self.attempt + 1,
            ..Self::begin(self.request, self.lease, now)
        })
    }

    fn action(&self) -> u32 {
        if self.lease.is_some() {
            self.request.action()
        } else {
            CONNECT
        }
    }

    pub(super) fn packet(&self) -> Result<Vec<u8>> {
        let mut packet = Vec::with_capacity(98);
        packet.put_u64(self.lease.map_or(PROTOCOL_ID, |lease| lease.id));
        packet.put_u32(self.action());
        packet.put_u32(self.transaction_id);
        if self.lease.is_some() {
            self.request.append(&mut packet)?;
        }
        Ok(packet)
    }

    /// Ignore responses for other transactions or actions, and truncated
    /// datagrams. Only a matched CONNECT can issue a lease. Unknown trailing
    /// bytes are allowed by BEP 15's extension rules.
    pub(super) fn receive(
        &self,
        mut packet: &[u8],
        v6: bool,
        now: Instant,
    ) -> Option<Transition<'a>> {
        if packet.len() < 8 {
            return None;
        }
        let action = packet.get_u32();
        if packet.get_u32() != self.transaction_id {
            return None;
        }
        if action == ERROR {
            return Some(Transition::Error(
                String::from_utf8_lossy(packet).into_owned(),
            ));
        }
        if action != self.action() {
            return None;
        }
        if action == CONNECT {
            if packet.len() < 8 {
                return None;
            }
            return Some(Transition::Send(Self {
                lease: Some(Lease {
                    id: packet.get_u64(),
                    received: now,
                }),
                transaction_id: rand::random(),
                ..*self
            }));
        }
        let lease = self.lease?;
        let reply = match self.request {
            Operation::Announce(_) => {
                if packet.len() < 12 {
                    return None;
                }
                let interval = std::num::NonZeroU32::new(packet.get_u32());
                let leechers = packet.get_u32();
                let seeders = packet.get_u32();
                log::debug!("UDP tracker reports {leechers} leechers and {seeders} seeds");
                let peers = if v6 {
                    CompactPeersV6(packet).decode()
                } else {
                    CompactPeersV4(packet).decode()
                };
                Reply::Announced(AnnounceResponse {
                    population: Some(crate::tracker::Population { seeders, leechers }),
                    identities: Default::default(),
                    interval,
                    peers,
                    warning_message: None,
                    tracker_id: None,
                    external_ip: None,
                })
            }
            Operation::Scrape(hashes) => {
                if packet.len() < 12 * hashes.len() {
                    return None;
                }
                Reply::Scraped(
                    hashes
                        .iter()
                        .map(|_| ScrapeResult {
                            seeders: packet.get_u32(),
                            completed: packet.get_u32(),
                            leechers: packet.get_u32(),
                        })
                        .collect(),
                )
            }
        };
        Some(Transition::Complete(lease, reply))
    }
}

#[cfg(test)]
mod tests;
