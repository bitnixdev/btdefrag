//! BEP 51 samples only live BEP 5 peer-store keys. A target chooses routing
//! referrals, never the population of hashes. No local file catalog is exposed.
mod grpc;
pub(crate) use grpc::SampleRequest;
#[cfg(test)]
mod tests;

use crate::bep::{
    bep_0005::node_id::NodeId,
    bep_0032::{MAX_PAYLOAD, Referrals},
};
use anyhow::{Result, anyhow, bail, ensure};
use rand::seq::{IteratorRandom, SliceRandom};
use serde_bencode::value::Value;
use std::{collections::HashMap, net::SocketAddr};
use tokio::{
    sync::oneshot,
    time::{Duration, Instant},
};

type Hash = [u8; 20];
type Body = HashMap<Vec<u8>, Value>;

/// One valid response. The reported population and the number of packed
/// hashes differ whenever the sender had to sample a larger store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeSample {
    sender: NodeId,
    nodes: Referrals,
    interval: u32,
    total: u64,
    hashes: Vec<Hash>,
}

impl AsRef<NodeId> for NodeSample {
    fn as_ref(&self) -> &NodeId {
        &self.sender
    }
}

impl NodeSample {
    pub(crate) fn draw(sender: NodeId, nodes: Referrals, keys: impl Iterator<Item = Hash>) -> Self {
        // Bound reservoir memory independently of the number of stored keys.
        // The final packet budget can only shorten this random permutation.
        let mut total = 0;
        let mut rng = rand::rng();
        let mut hashes = keys
            .inspect(|_| total += 1)
            .choose_multiple(&mut rng, MAX_PAYLOAD / 20);
        hashes.shuffle(&mut rng);
        Self {
            sender,
            nodes,
            interval: 0,
            total,
            hashes,
        }
    }

    pub(crate) fn decode(sender: NodeId, nodes: Referrals, body: &Body) -> Result<Self> {
        let Some(Value::Bytes(packed)) = body.get(b"samples".as_slice()) else {
            bail!("samples must be a byte string")
        };
        let (keys, tail) = packed.as_chunks::<20>();
        ensure!(tail.is_empty(), "partial infohash in samples");
        let Some(Value::Int(interval @ 0..=21600)) = body.get(b"interval".as_slice()) else {
            bail!("invalid sample interval")
        };
        let Some(Value::Int(total)) = body.get(b"num".as_slice()) else {
            bail!("missing sample population")
        };
        ensure!(
            *total >= keys.len() as i64,
            "population smaller than sample"
        );
        Ok(Self {
            sender,
            nodes,
            interval: *interval as u32,
            total: *total as u64,
            hashes: keys.to_vec(),
        })
    }

    pub(crate) fn insert(&self, body: &mut Body) {
        self.nodes.insert(body);
        body.insert(b"interval".to_vec(), Value::Int(self.interval.into()));
        body.insert(b"num".to_vec(), Value::Int(self.total as i64));
        body.insert(
            b"samples".to_vec(),
            Value::Bytes(self.hashes.as_flattened().to_vec()),
        );
    }
}

/// Fit a packed string to the actual envelope, including transaction ID,
/// referrals and BEP 42's ip. A shorter decimal prefix can release a byte.
pub(crate) struct PackedSamples<'a>(&'a mut Vec<u8>);

impl<'a> From<&'a mut Vec<u8>> for PackedSamples<'a> {
    fn from(bytes: &'a mut Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl PackedSamples<'_> {
    pub(crate) fn fit(self, packet_size: usize) -> Result<()> {
        let room = MAX_PAYLOAD + self.0.len() + self.0.len().to_string().len();
        let Some(len) = (0..=self.0.len() / 20)
            .rev()
            .map(|n| 20 * n)
            .find(|len| packet_size + len + len.to_string().len() <= room)
        else {
            bail!("sample envelope exceeds BEP 32 limit")
        };
        self.0.truncate(len);
        Ok(())
    }
}

pub(crate) type Reply = oneshot::Sender<Result<NodeSample>>;

/// The DHT actor owns outstanding samples and retry deadlines. Different
/// targets on one remote node still share that node's advertised interval.
#[derive(Default)]
pub(crate) struct Sampling {
    pending: HashMap<SocketAddr, Reply>,
    retry: HashMap<SocketAddr, Instant>,
}

impl Sampling {
    const MAX_PENDING: usize = 64;
    const MAX_TRACKED: usize = 2048;

    pub(crate) fn begin(&mut self, addr: SocketAddr, reply: Reply) -> bool {
        let now = Instant::now();
        self.retry.retain(|_, until| *until > now);
        let error = if self.pending.contains_key(&addr) {
            anyhow!("sample request already outstanding")
        } else if let Some(until) = self.retry.get(&addr) {
            let wait = until.duration_since(now);
            anyhow!(
                "sampling deferred for {} seconds",
                wait.as_secs() + u64::from(wait.subsec_nanos() != 0)
            )
        } else if self.pending.len() >= Self::MAX_PENDING
            || self.pending.len() + self.retry.len() >= Self::MAX_TRACKED
        {
            anyhow!("sampling capacity reached")
        } else {
            self.pending.insert(addr, reply);
            return true;
        };
        let _ = reply.send(Err(error));
        false
    }

    pub(crate) fn resolve(&mut self, addr: SocketAddr, result: Result<NodeSample>) {
        if let Some(reply) = self.pending.remove(&addr) {
            if let Ok(sample) = &result
                && sample.interval > 0
            {
                self.retry.insert(
                    addr,
                    Instant::now() + Duration::from_secs(sample.interval.into()),
                );
            }
            // Even a cancelled caller must honor an interval received on the wire.
            let _ = reply.send(result);
        }
    }
}
