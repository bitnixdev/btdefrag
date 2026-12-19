//! BEP 14 local discovery. A single publisher paces all public swarms,
//! including the two wire identities of a hybrid torrent.
use anyhow::{Result, ensure};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

mod multicast;
use multicast::Link;

type Hash = [u8; 20];
type Source = mpsc::Sender<(SocketAddr, Hash)>;

const V4: Ipv4Addr = Ipv4Addr::new(239, 192, 152, 143);
const V6: Ipv6Addr = Ipv6Addr::new(0xff15, 0, 0, 0, 0, 0, 0xefc0, 0x988f);
const PORT: u16 = 6771;
const MINUTE: Duration = Duration::from_secs(60);
const REFRESH: Duration = Duration::from_secs(300);
// Even with a five-digit port, IPv6 Host and a 128-bit cookie this
// leaves enough room for the complete trailer within 1400 bytes.
const BATCH: usize = 24;
const RECEIVE_LIMIT: usize = 4096;

struct Announcement<'a> {
    port: u16,
    hashes: Vec<Hash>,
    cookie: Option<&'a [u8]>,
}

impl<'a> Announcement<'a> {
    fn parse(data: &'a [u8], group: SocketAddr) -> Option<Self> {
        if data.len() > RECEIVE_LIMIT {
            return None;
        }
        let mut headers = [httparse::EMPTY_HEADER; 96];
        let mut request = httparse::Request::new(&mut headers);
        let httparse::Status::Complete(end) = request.parse(data).ok()? else {
            return None;
        };
        if request.method != Some("BT-SEARCH")
            || request.path != Some("*")
            || request.version != Some(1)
            || !matches!(&data[end..], b"" | b"\r\n")
        {
            return None;
        }
        let mut host = None;
        let mut port = None;
        let mut hashes = Vec::new();
        let mut cookie = None;
        for field in request.headers.iter() {
            if field.name.eq_ignore_ascii_case("host") {
                let addr: SocketAddr = std::str::from_utf8(field.value).ok()?.parse().ok()?;
                if host.replace(addr).is_some() {
                    return None;
                }
            } else if field.name.eq_ignore_ascii_case("port") {
                if !field.value.iter().all(u8::is_ascii_digit) {
                    return None;
                }
                let value: u16 = std::str::from_utf8(field.value).ok()?.parse().ok()?;
                if value == 0 || port.replace(value).is_some() {
                    return None;
                }
            } else if field.name.eq_ignore_ascii_case("infohash") {
                let mut hash = [0; 20];
                hex::decode_to_slice(field.value, &mut hash).ok()?;
                if !hashes.contains(&hash) {
                    hashes.push(hash);
                }
            } else if field.name.eq_ignore_ascii_case("cookie")
                && cookie.replace(field.value).is_some()
            {
                return None;
            }
        }
        if host != Some(group) || hashes.is_empty() {
            return None;
        }
        Some(Self {
            port: port?,
            hashes,
            cookie,
        })
    }
}

struct Participant {
    peers: Source,
    cancel: CancellationToken,
    recent: HashMap<SocketAddr, Instant>,
}

impl Participant {
    fn active(&self) -> bool {
        !self.cancel.is_cancelled() && !self.peers.is_closed()
    }

    fn learn(&mut self, endpoint: SocketAddr, hash: Hash, now: Instant) {
        if !self.active() {
            return;
        }
        // A datagram may be heard on several interfaces. Do not let an
        // arbitrary sender grow history without bound or block a receiver.
        self.recent.retain(|_, expires| *expires > now);
        if self.recent.len() < 128
            && !self.recent.contains_key(&endpoint)
            && self.peers.try_send((endpoint, hash)).is_ok()
        {
            self.recent.insert(endpoint, now + MINUTE);
        }
    }
}

struct Swarm {
    next: Instant,
    participants: Vec<Participant>,
}

#[derive(Default)]
struct Schedule {
    swarms: HashMap<Hash, Swarm>,
    earliest: Option<Instant>,
}

impl Schedule {
    fn announcements(&mut self, now: Instant) -> Result<Vec<Hash>, Instant> {
        self.swarms.retain(|_, swarm| {
            swarm.participants.retain(Participant::active);
            !swarm.participants.is_empty()
        });
        if let Some(deadline) = self.earliest
            && deadline > now
        {
            return Err(deadline);
        }
        // The oldest deadline wins, even when more than five packets
        // are needed. New joins cannot displace an overdue swarm.
        let mut due: Vec<_> = self
            .swarms
            .iter()
            .filter_map(|(&hash, swarm)| (swarm.next <= now).then_some((swarm.next, hash)))
            .collect();
        if due.is_empty() {
            return Err(self
                .swarms
                .values()
                .map(|s| s.next)
                .min()
                .unwrap_or(now + REFRESH));
        }
        due.sort_unstable();
        self.earliest = Some(now + MINUTE);
        Ok(due
            .into_iter()
            .take(BATCH)
            .map(|(_, hash)| {
                self.swarms.get_mut(&hash).expect("active swarm").next = now + REFRESH;
                hash
            })
            .collect())
    }
}

#[derive(Default)]
struct Memberships {
    schedule: Mutex<Schedule>,
    joined: Notify,
}

/// Shared by the seeding and downloading actors. Each membership is
/// revoked by the same token as its peer discovery task.
#[derive(Clone)]
pub struct LocalDiscovery(Arc<Memberships>);

impl LocalDiscovery {
    pub fn start(listener: &TcpListener, cancel: CancellationToken) -> Result<Self> {
        let (links, addresses) = Link::join(listener)?;
        ensure!(
            !links.is_empty(),
            "no multicast interfaces covered by the peer listener"
        );
        let service = Arc::new(Service {
            port: listener.local_addr()?.port(),
            addresses,
            cookie: hex::encode(rand::random::<[u8; 16]>()),
            subscriptions: Self(Arc::default()),
        });
        let subscriptions = service.subscriptions.clone();
        let mut outputs = Vec::new();
        for link in links {
            let own = service.clone();
            let stop = cancel.clone();
            let link = Arc::new(link);
            outputs.push(link.clone());
            tokio::spawn(async move {
                tokio::select! {
                    _=stop.cancelled()=>{},
                    Err(error)=link.listen(&own)=>log::warn!("local discovery receive error: {error}"),
                }
            });
        }
        tokio::spawn(async move {
            tokio::select! {
                _=cancel.cancelled()=>{},
                _=service.publish(&outputs)=>{},
            }
        });
        Ok(subscriptions)
    }

    pub(crate) fn participate(
        &self,
        topics: impl Iterator<Item = Hash>,
        peers: &Source,
        cancel: &CancellationToken,
    ) {
        let mut schedule = self.0.schedule.lock().expect("local discovery lock");
        let now = Instant::now();
        for hash in topics {
            let swarm = schedule.swarms.entry(hash).or_insert_with(|| Swarm {
                next: now,
                participants: vec![],
            });
            swarm.participants.push(Participant {
                peers: peers.clone(),
                cancel: cancel.clone(),
                recent: HashMap::new(),
            });
        }
        self.0.joined.notify_one();
    }
}

struct Service {
    port: u16,
    cookie: String,
    addresses: HashSet<IpAddr>,
    subscriptions: LocalDiscovery,
}

impl Service {
    fn message(&self, group: SocketAddr, topics: &[Hash]) -> String {
        let mut message = format!(
            "BT-SEARCH * HTTP/1.1\r\nHost: {group}\r\nPort: {}\r\n",
            self.port
        );
        for hash in topics {
            message.push_str(&format!("Infohash: {}\r\n", hex::encode(hash)));
        }
        message.push_str(&format!("cookie: {}\r\n\r\n\r\n", self.cookie));
        message
    }

    fn receive(&self, group: SocketAddr, mut source: SocketAddr, data: &[u8]) {
        if source.is_ipv4() != group.is_ipv4()
            || source.ip().is_multicast()
            || source.ip().is_unspecified()
            || matches!(source.ip(),IpAddr::V4(ip) if ip.is_broadcast())
        {
            return;
        }
        let Some(announce) = Announcement::parse(data, group) else {
            return;
        };
        if announce.cookie == Some(self.cookie.as_bytes())
            || (self.port == announce.port && self.addresses.contains(&source.ip()))
        {
            return;
        }
        // Keep the actual UDP sender, including the scope ID of a link-local
        // IPv6 address. A Host or extension header is never a dial target.
        source.set_port(announce.port);
        let now = Instant::now();
        let mut schedule = self
            .subscriptions
            .0
            .schedule
            .lock()
            .expect("local discovery lock");
        for hash in announce.hashes {
            if let Some(swarm) = schedule.swarms.get_mut(&hash) {
                for participant in &mut swarm.participants {
                    participant.learn(source, hash, now);
                }
            }
        }
    }

    async fn announce(&self, links: &[Arc<Link>]) -> Instant {
        let batch = self
            .subscriptions
            .0
            .schedule
            .lock()
            .expect("local discovery lock")
            .announcements(Instant::now());
        let topics = match batch {
            Ok(topics) => topics,
            Err(deadline) => return deadline,
        };
        for link in links {
            if let Err(error) = link.send(self, &topics).await {
                log::warn!("local discovery send error: {error}");
            }
        }
        Instant::now() + MINUTE
    }

    async fn publish(&self, links: &[Arc<Link>]) {
        loop {
            let next = self.announce(links).await;
            tokio::select! {
                _=self.subscriptions.0.joined.notified()=>{},
                _=sleep_until(next)=>{},
            }
        }
    }
}
#[cfg(test)]
mod observations;
