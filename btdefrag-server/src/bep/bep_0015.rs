//! BEP 15 UDP tracker transport. Each in-flight exchange exclusively owns
//! a connected socket. Concurrent torrents cannot consume each other's
//! replies, and the kernel checks the tracker's address and source port.
mod transaction;

use crate::bep::bep_0007::{AnnounceSources, TrackerAddresses};
use crate::tracker::{AnnounceRequest, AnnounceResponse, Registration, TrackerProblem};
use anyhow::{Context, Result, bail, ensure};
use futures::{StreamExt, stream::FuturesUnordered};
use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::{
    net::UdpSocket,
    sync::Mutex,
    time::{Instant, timeout_at},
};
use transaction::{Lease, Operation, Reply, Transaction, Transition};
use url::Url;

#[derive(Debug, PartialEq, Eq)]
pub struct ScrapeResult {
    seeders: u32,
    completed: u32,
    leechers: u32,
}

/// Counts in the packet's original order. UDP does not report the optional
/// BEP 21 subset of incomplete peers who are downloading.
impl From<ScrapeResult> for (u32, u32, u32) {
    fn from(row: ScrapeResult) -> Self {
        (row.seeders, row.completed, row.leechers)
    }
}

struct Tracker(Url);

impl TryFrom<&str> for Tracker {
    type Error = anyhow::Error;
    fn try_from(value: &str) -> Result<Self> {
        let url = Url::parse(value).context("invalid UDP tracker URL")?;
        ensure!(
            url.scheme() == "udp" && url.has_host() && url.port().is_some_and(|p| p != 0),
            "expected udp://host:port"
        );
        Ok(Self(url))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Route {
    source: IpAddr,
    tracker: SocketAddr,
}

impl Route {
    async fn open(self) -> Result<UdpSocket> {
        let socket = UdpSocket::bind((self.source, 0))
            .await
            .context("bind UDP tracker source")?;
        socket
            .connect(self.tracker)
            .await
            .context("connect UDP tracker socket")?;
        Ok(socket)
    }
}

struct Idle {
    route: Route,
    socket: UdpSocket,
    lease: Lease,
}

/// Reuse both the exact socket and its unexpired lease. Keep only idle
/// sockets in the pool: dropping a caller also drops its active exchange.
#[derive(Default)]
struct Connections(Mutex<VecDeque<Idle>>);

impl Connections {
    const CAPACITY: usize = 64;

    async fn acquire(&self, route: Route) -> Result<(UdpSocket, Option<Lease>)> {
        {
            let mut pool = self.0.lock().await;
            let now = Instant::now();
            pool.retain(|idle| idle.lease.fresh(now));
            if let Some(index) = pool.iter().position(|idle| idle.route == route)
                && let Some(idle) = pool.remove(index)
            {
                return Ok((idle.socket, Some(idle.lease)));
            }
        }
        Ok((route.open().await?, None))
    }

    async fn release(&self, idle: Idle) {
        let mut pool = self.0.lock().await;
        if pool.len() == Self::CAPACITY {
            pool.pop_front();
        }
        pool.push_back(idle);
    }

    async fn exchange(
        &self,
        route: Route,
        request: Operation<'_>,
        succeeded: &AtomicBool,
        registration: &Registration,
    ) -> Result<Reply> {
        let (socket, cached) = self.acquire(route).await?;
        let mut pending = Transaction::begin(request, cached, Instant::now());
        // Receive the whole datagram, including large IPv6 peer sets.
        let mut bytes = vec![0; 65536];
        'send: loop {
            socket
                .send(&pending.packet()?)
                .await
                .context("send UDP tracker request")?;
            pending.sent(registration);
            let deadline = Instant::now() + pending.delay();
            loop {
                if Instant::now() >= deadline {
                    break;
                }
                let Ok(received) = timeout_at(deadline, socket.recv(&mut bytes)).await else {
                    break;
                };
                let datagram = &bytes[..received.context("receive UDP tracker reply")?];
                match pending.receive(datagram, route.tracker.is_ipv6(), Instant::now()) {
                    None => continue,
                    Some(Transition::Send(next)) => {
                        pending = next;
                        continue 'send;
                    }
                    Some(Transition::Complete(lease, reply)) => {
                        succeeded.store(true, Ordering::Relaxed);
                        self.release(Idle {
                            route,
                            socket,
                            lease,
                        })
                        .await;
                        return Ok(reply);
                    }
                    Some(Transition::Error(reason)) => {
                        return Err(TrackerProblem::Rejected)
                            .context(format!("UDP tracker error: {reason}"));
                    }
                }
            }
            // A sibling source succeeded. This source had the full native
            // response window, so skip its optional retransmissions.
            ensure!(
                !succeeded.load(Ordering::Relaxed),
                "alternate UDP tracker source timed out"
            );
            pending = pending.retry(Instant::now())?;
        }
    }
}

pub(crate) struct UdpTrackerClient {
    sources: AnnounceSources,
    connections: Connections,
    #[cfg(test)]
    loopback: Option<fn(u16) -> TrackerAddresses>,
}

impl UdpTrackerClient {
    pub(crate) fn from_sources(sources: AnnounceSources) -> Result<Self> {
        ensure!(
            (&sources).into_iter().next().is_some(),
            "no UDP tracker source"
        );
        Ok(Self {
            sources,
            connections: Connections::default(),
            #[cfg(test)]
            loopback: None,
        })
    }

    async fn destinations(&self, tracker: &Tracker) -> Result<TrackerAddresses> {
        let host = tracker.0.host_str().context("missing tracker host")?;
        let port = tracker.0.port().context("missing tracker port")?;
        #[cfg(test)]
        if host == "localhost"
            && let Some(resolve) = self.loopback
        {
            return Ok(resolve(port));
        }
        TrackerAddresses::udp(host, port).await
    }

    #[cfg(test)]
    pub(crate) async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
        self.announce_with(req, &Registration::default()).await
    }

    pub(crate) async fn announce_with(
        &self,
        req: &AnnounceRequest,
        registration: &Registration,
    ) -> Result<AnnounceResponse> {
        let tracker = Tracker::try_from(req.tracker_url.as_str())?;
        let succeeded = AtomicBool::new(false);
        let answered = &succeeded;
        self.destinations(&tracker)
            .await?
            .announce(&self.sources, |source, tracker| {
                registration.route(async move {
                    let route = Route { source, tracker };
                    match self
                        .connections
                        .exchange(route, Operation::Announce(req), answered, registration)
                        .await?
                    {
                        Reply::Announced(result) => Ok(result),
                        Reply::Scraped(_) => bail!("unexpected UDP scrape response"),
                    }
                })
            })
            .await
    }

    /// Send nonempty batches of at most 74 infohashes. A scrape does not
    /// announce the client, so only one successful route is needed per batch.
    pub(crate) async fn scrape(
        &self,
        url: &str,
        hashes: &[[u8; 20]],
    ) -> Result<Vec<([u8; 20], ScrapeResult)>> {
        ensure!(
            !hashes.is_empty(),
            "UDP trackers do not support a full scrape"
        );
        let addresses = self.destinations(&Tracker::try_from(url)?).await?;
        let mut rows = Vec::with_capacity(hashes.len());
        for batch in hashes.chunks(Operation::BATCH_SIZE) {
            let answered = AtomicBool::new(false);
            let registration = Registration::default();
            let mut requests = addresses
                .routes(&self.sources)
                .map(|(source, tracker)| {
                    self.connections.exchange(
                        Route { source, tracker },
                        Operation::Scrape(batch),
                        &answered,
                        &registration,
                    )
                })
                .collect::<FuturesUnordered<_>>();
            let mut last = anyhow::anyhow!("no UDP scrape route");
            let counts = loop {
                match requests.next().await {
                    Some(Ok(Reply::Scraped(rows))) => break rows,
                    Some(Ok(Reply::Announced(_))) => bail!("unexpected UDP announce response"),
                    Some(Err(e)) => last = e,
                    None => return Err(last),
                }
            };
            rows.extend(batch.iter().copied().zip(counts));
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests;
