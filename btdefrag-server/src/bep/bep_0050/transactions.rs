//! Per-overlay transaction ownership. Bootstrap referrals are candidates.
//! Forward only to known contacts, obtaining a fresh write token from
//! each destination first. Neither a received token nor its tid is reused.
use super::{
    Topic,
    wire::{Body, Datagram, Fields, Header},
};
use crate::bep::{
    bep_0005::{
        node_id::NodeId,
        routing::{RoutingAction, RoutingEvent, RoutingTable},
    },
    bep_0024::PublicAddress,
    bep_0032::Referrals,
};
use anyhow::{Result, ensure};
use serde_bencode::value::Value;
use std::net::SocketAddr;
use tokio::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_TRANSACTIONS: usize = 384;
const MAX_REFERRALS: u8 = 12;

#[derive(Clone, Copy)]
enum Method {
    Get { depth: u8 },
    Put,
}

pub(super) struct Request {
    peer: SocketAddr,
    expected: Option<NodeId>,
    method: Method,
    sent: Instant,
}
impl Request {
    fn live(&self, peer: SocketAddr) -> bool {
        peer == self.peer && self.sent.elapsed() < TIMEOUT
    }
}

impl Topic {
    pub(super) fn recenter(&mut self, id: NodeId) {
        self.id = id;
        self.pending.clear();
        let prior = std::mem::replace(&mut self.routes, RoutingTable::for_topic(id));
        for (id, addr) in prior.contacts() {
            self.routes.apply(RoutingEvent::NodeResponded { id, addr });
        }
    }

    pub(super) fn expire(&mut self) {
        self.pending.retain(|_, request| {
            if request.sent.elapsed() < TIMEOUT {
                return true;
            }
            if let Some(id) = request.expected {
                self.routes.apply(RoutingEvent::NodeFailed {
                    id,
                    addr: request.peer,
                });
            }
            false
        });
    }

    fn request(
        &mut self,
        addr: SocketAddr,
        expected: Option<NodeId>,
        method: Method,
        name: &[u8],
        fields: Fields,
    ) -> Option<Datagram> {
        if self.pending.len() >= MAX_TRANSACTIONS {
            return None;
        }
        let transaction = loop {
            let tid = rand::random::<[u8; 4]>();
            if !self.pending.contains_key(&tid) {
                break tid;
            }
        };
        let packet = Header {
            topic: self.target,
            transaction: &transaction,
            local: self.id,
            remote: addr,
        }
        .query(name, fields)
        .ok()?;
        self.pending.insert(
            transaction,
            Request {
                peer: addr,
                expected,
                method,
                sent: Instant::now(),
            },
        );
        Some(packet)
    }

    pub(super) fn probe(
        &mut self,
        addr: SocketAddr,
        expected: Option<NodeId>,
        depth: u8,
    ) -> Option<Datagram> {
        // No non-public reflection from public bootstrap responses. A
        // loopback-bound DHT can still exchange messages in isolation.
        let local = self.local;
        if addr.port() == 0
            || addr == local
            || addr.is_ipv6() != local.is_ipv6()
            || (PublicAddress::try_from(addr.ip()).is_err()
                && !(local.ip().is_loopback() && addr.ip().is_loopback()))
            || expected.is_some_and(|id| id == self.id || !id.valid_for(addr.ip()))
            || self
                .pending
                .values()
                .any(|request| request.live(addr) && matches!(request.method, Method::Get { .. }))
        {
            return None;
        }
        let mut fields = Fields::from([(b"target".to_vec(), Value::Bytes(self.target.to_vec()))]);
        if let Some(item) = &self.latest {
            fields.insert(b"seq".to_vec(), Value::Int(item.sequence()));
        }
        self.request(addr, expected, Method::Get { depth }, b"get", fields)
    }

    pub(super) fn forward(&mut self) -> Vec<Datagram> {
        self.routes
            .contacts()
            .into_iter()
            .filter_map(|(id, addr)| self.probe(addr, Some(id), 0))
            .collect()
    }

    pub(super) fn failed(&mut self, transaction: &[u8], addr: SocketAddr) {
        if let Ok(tid) = <&[u8; 4]>::try_from(transaction)
            && self.pending.get(tid).is_some_and(|r| r.live(addr))
        {
            self.pending.remove(tid);
        }
    }

    pub(super) fn response(
        &mut self,
        transaction: &[u8],
        addr: SocketAddr,
        body: Body<'_>,
    ) -> Result<Vec<Datagram>> {
        let tid = <&[u8; 4]>::try_from(transaction)?;
        let Some(request) = self.pending.get(tid).filter(|r| r.live(addr)) else {
            return Ok(Vec::new());
        };
        let id = NodeId::from(body.hash(b"id")?);
        ensure!(
            id != self.id
                && id.valid_for(addr.ip())
                && request.expected.is_none_or(|peer| peer == id),
            "wrong topic node"
        );
        let mut packets = Vec::new();
        // Disallow peer discovery, scrape and sampling data on a topic,
        // even if a response happens to match the outstanding GET token shape.
        let fields = body.fields()?;
        ensure!(
            [b"values".as_slice(), b"samples", b"BFpe", b"BFsd"]
                .iter()
                .all(|key| !fields.contains_key(*key)),
            "wrong topic reply"
        );
        match request.method {
            Method::Get { depth } => {
                let token = body.bytes(b"token")?;
                ensure!(!token.is_empty(), "empty write token");
                let nodes = Referrals::try_from(&fields)?;
                let seq = body.number(b"seq")?;
                let item = self.owner.from_reply(body.0)?;
                if let Some(value) = item
                    && self
                        .latest
                        .as_ref()
                        .is_none_or(|prev| prev.sequence() < value.sequence())
                {
                    self.install(value, None)?;
                }
                self.pending.remove(tid);
                // An unsigned sequence is only a hint about this peer. It
                // never replaces our authenticated revision.
                if let Some(latest) = &self.latest
                    && seq.is_none_or(|s| s < latest.sequence())
                    && let Some(write) = self.request(
                        addr,
                        Some(id),
                        Method::Put,
                        b"put",
                        latest.put_fields(token, None)?,
                    )
                {
                    packets.push(write);
                }
                if depth < MAX_REFERRALS
                    && let Some(candidate) = nodes.contacts(addr.is_ipv6()).first()
                    && candidate.id != id
                    && candidate.addr != addr
                    && !self.routes.knows(candidate.id, candidate.addr)
                    && let Some(query) = self.probe(candidate.addr, Some(candidate.id), depth + 1)
                {
                    packets.push(query);
                }
            }
            Method::Put => {
                ensure!(
                    [
                        b"token".as_slice(),
                        b"nodes",
                        b"nodes6",
                        b"k",
                        b"sig",
                        b"v",
                        b"seq"
                    ]
                    .iter()
                    .all(|key| !fields.contains_key(*key)),
                    "wrong topic acknowledgement"
                );
                self.pending.remove(tid);
            }
        }
        for RoutingAction::PingNode { id, addr } in
            self.routes.apply(RoutingEvent::NodeResponded { id, addr })
        {
            if let Some(get) = self.probe(addr, Some(id), 0) {
                packets.push(get)
            }
        }
        Ok(packets)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::{bep_0044::MutableTarget, bep_0050::Message};

    #[tokio::test(start_paused = true)]
    async fn probes_are_distinct_bounded_and_expire() -> Result<()> {
        let own = "127.0.0.1:5000".parse()?;
        let id = NodeId::from([1; 20]);
        let mut topic = Topic::new(MutableTarget::salted([2; 32], b"news")?, own, id);
        assert!(topic.probe(own, None, 0).is_none());
        for address in [
            "127.0.0.1:0",
            "[::1]:8000",
            "10.0.1.1:4400",
            "224.0.0.1:4600",
        ] {
            assert!(topic.probe(address.parse()?, None, 0).is_none());
        }
        let member = "127.0.0.1:7000".parse()?;
        let query = topic.probe(member, None, 0).unwrap();
        let (_, Message::Query { arguments, .. }) = Message::parse(&query.payload)? else {
            panic!("expected query")
        };
        assert!(arguments.number(b"seq")?.is_none());
        assert!(topic.probe(member, None, 0).is_none());
        for number in 1..MAX_TRANSACTIONS {
            assert!(
                topic
                    .probe(([127, 0, 0, 1], 7000 + number as u16).into(), None, 0)
                    .is_some()
            );
        }
        let other = "127.0.0.1:8000".parse()?;
        assert!(topic.probe(other, None, 0).is_none());
        tokio::time::advance(TIMEOUT).await;
        topic.expire();
        assert!(topic.probe(other, None, 0).is_some());
        Ok(())
    }
}
