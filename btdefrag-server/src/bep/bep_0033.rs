//! BEP 33. A scrape unions filters across responders before estimating
//! population. Ports identify the current service, never the person counted.
mod grpc;
use super::bep_0005::rpc::CompactPeerInfo;
use anyhow::{Context, Result, bail, ensure};
pub(crate) use grpc::SwarmScrape;
use serde_bencode::value::Value;
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use tokio::time::{Duration, Instant};

type Fields = HashMap<Vec<u8>, Value>;
type Topic = [u8; 20];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerQuery {
    scrape: bool,
    noseed: bool,
}

impl From<&Fields> for PeerQuery {
    fn from(args: &Fields) -> Self {
        Self {
            scrape: matches!(args.get(b"scrape".as_slice()), Some(Value::Int(1))),
            noseed: matches!(args.get(b"noseed".as_slice()), Some(Value::Int(1))),
        }
    }
}

impl PeerQuery {
    pub(crate) const SCRAPE: Self = Self {
        scrape: true,
        noseed: false,
    };
    pub(crate) fn discovery(seeding: bool) -> Self {
        Self {
            noseed: seeding,
            ..Self::default()
        }
    }
    pub(crate) fn includes(self, seed: bool) -> bool {
        !self.noseed || !seed
    }
    pub(crate) fn insert(self, args: &mut Fields) {
        if self.scrape {
            args.insert(b"scrape".to_vec(), Value::Int(1));
        }
        if self.noseed {
            args.insert(b"noseed".to_vec(), Value::Int(1));
        }
    }
    pub(crate) fn timeout(self, regular: Duration) -> Duration {
        if self.scrape {
            Duration::from_secs(10)
        } else {
            regular
        }
    }
    /// The values budget and noseed preference do not limit the filters.
    pub(crate) fn answer(
        self,
        via: SocketAddr,
        entries: impl Iterator<Item = (SocketAddr, bool)>,
        limit: usize,
    ) -> (Vec<CompactPeerInfo>, Option<Box<Filters>>) {
        let mut values = Vec::new();
        let mut filters = None;
        for (addr, seed) in entries {
            if self.scrape {
                filters
                    .get_or_insert_with(Box::<Filters>::default)
                    .record(addr.ip(), seed);
            }
            if values.len() < limit && self.includes(seed) && via.is_ipv6() == addr.is_ipv6() {
                values.push(CompactPeerInfo { addr });
            }
        }
        (values, filters)
    }
}

const WIDTH: usize = 256;
const BITS: usize = WIDTH * 8;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Bloom([u8; WIDTH]);

impl Default for Bloom {
    fn default() -> Self {
        Self([0; WIDTH])
    }
}

impl Bloom {
    fn positions(ip: IpAddr) -> [usize; 2] {
        let digest = match ip.to_canonical() {
            IpAddr::V4(ip) => Sha1::digest(ip.octets()),
            IpAddr::V6(ip) => Sha1::digest(ip.octets()),
        };
        [0, 2].map(|i| usize::from(u16::from_le_bytes([digest[i], digest[i + 1]])) % BITS)
    }

    fn include(&mut self, ip: IpAddr) {
        for index in Self::positions(ip) {
            self.0[index / 8] |= 1 << (index % 8);
        }
    }
    fn contains(&self, ip: IpAddr) -> bool {
        Self::positions(ip)
            .into_iter()
            .all(|i| self.0[i / 8] & (1 << (i % 8)) != 0)
    }
    fn combine(&mut self, other: &Self) {
        for (a, b) in self.0.iter_mut().zip(&other.0) {
            *a |= *b;
        }
    }

    // An empty filter is known exactly. A saturated union must not be
    // exposed as a finite measurement, even when each input was usable.
    fn estimate(&self) -> Option<f64> {
        let zeros = self.0.iter().map(|b| b.count_zeros()).sum::<u32>();
        let m = BITS as f64;
        match zeros {
            0 => None,
            n if n as usize == BITS => Some(0.0),
            n => Some((f64::from(n) / m).ln() / (2.0 * (-1.0 / m).ln_1p())),
        }
    }
}

impl TryFrom<&Value> for Bloom {
    type Error = anyhow::Error;
    fn try_from(value: &Value) -> Result<Self> {
        let Value::Bytes(data) = value else {
            bail!("expected scrape bytes")
        };
        let filter = Self(
            data.as_slice()
                .try_into()
                .context("expected a 256-byte filter")?,
        );
        ensure!(filter.estimate().is_some(), "saturated DHT filter");
        Ok(filter)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filters {
    seeds: Bloom,
    peers: Bloom,
}
impl Filters {
    pub(crate) fn parse(data: &Fields) -> Result<Option<Box<Self>>> {
        match (data.get(b"BFsd".as_slice()), data.get(b"BFpe".as_slice())) {
            (None, None) => Ok(None),
            (Some(sd), Some(pe)) => Ok(Some(Box::new(Self {
                seeds: sd.try_into()?,
                peers: pe.try_into()?,
            }))),
            _ => bail!("incomplete DHT filter pair"),
        }
    }
    pub(crate) fn insert(&self, reply: &mut Fields) {
        reply.insert(b"BFsd".to_vec(), Value::Bytes(self.seeds.0.to_vec()));
        reply.insert(b"BFpe".to_vec(), Value::Bytes(self.peers.0.to_vec()));
    }
    fn record(&mut self, ip: IpAddr, seed: bool) {
        if seed {
            self.seeds.include(ip)
        } else {
            self.peers.include(ip)
        }
    }
    fn combine(&mut self, other: &Self) {
        self.seeds.combine(&other.seeds);
        self.peers.combine(&other.peers);
    }
}

/// Legacy values have no seed flag. Defer classifying them until all nodes
/// and both address families have had a chance to contribute seed filters.
#[derive(Default)]
pub(crate) struct Census {
    filters: Filters,
    legacy: HashSet<IpAddr>,
    local_entries: bool,
    remote_reply: bool,
}

impl Census {
    pub(crate) fn needs_network(&self) -> bool {
        !self.remote_reply
    }

    pub(crate) fn local(&mut self, entries: impl Iterator<Item = (SocketAddr, bool)>) {
        for (addr, seed) in entries {
            self.local_entries = true;
            self.filters.record(addr.ip(), seed);
        }
    }
    pub(crate) fn observe(&mut self, filters: Option<&Filters>, values: &[CompactPeerInfo]) {
        self.remote_reply = true;
        if let Some(pair) = filters {
            self.filters.combine(pair);
        } else {
            for value in values {
                if self.legacy.len() >= 6000 {
                    break;
                }
                self.legacy.insert(value.addr.ip());
            }
        }
    }

    pub(crate) fn combine(&mut self, other: Self) {
        self.local_entries |= other.local_entries;
        self.remote_reply |= other.remote_reply;
        self.filters.combine(&other.filters);
        self.legacy.extend(other.legacy);
    }

    pub(crate) fn estimate(&self) -> Result<Estimate> {
        ensure!(
            self.local_entries || self.remote_reply,
            "no DHT scrape answers"
        );
        let mut peers = self.filters.peers.clone();
        for &ip in &self.legacy {
            if !self.filters.seeds.contains(ip) {
                peers.include(ip);
            }
        }
        Ok(Estimate {
            seeds: self
                .filters
                .seeds
                .estimate()
                .context("saturated seed filter")?,
            peers: peers.estimate().context("saturated peer filter")?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Estimate {
    seeds: f64,
    peers: f64,
}

/// Serialize explicit, low-priority requests per DHT. Reuse recent answers
/// with jitter to avoid querying the same torrent on each UI refresh.
#[derive(Default)]
pub(crate) struct RecentScrapes(HashMap<Topic, (Instant, Estimate)>);

impl RecentScrapes {
    pub(crate) fn recent(&mut self, topic: &Topic) -> Option<Estimate> {
        let now = Instant::now();
        self.0.retain(|_, (until, _)| *until > now);
        self.0.get(topic).map(|(_, estimate)| *estimate)
    }
    pub(crate) fn remember(&mut self, topic: Topic, estimate: Estimate) {
        if self.0.len() < 1024 {
            let until = Instant::now() + Duration::from_secs(rand::random_range(270..=330));
            self.0.insert(topic, (until, estimate));
        }
    }
}

#[cfg(test)]
mod tests;
