//! A binding shares its UDP socket and node ID, never a topic's contacts,
//! pending requests, write tokens or subscription lifespan.
use super::{Target, Topic, wire::Datagram};
use crate::bep::{
    bep_0003::bencode::Bencoded,
    bep_0005::node_id::NodeId,
    bep_0044::{MutableItem, MutableTarget, Rejection},
};
use anyhow::{Result, ensure};
use std::{collections::HashMap, net::SocketAddr};
use tokio::{
    sync::watch,
    time::{Duration, Instant},
};

const MAX_TOPICS: usize = 64;
const MAX_OBSERVERS: usize = 32;
const PUBLICATION_WINDOW: Duration = Duration::from_secs(30 * 60);

#[derive(Clone)]
pub(crate) enum Subscription {
    Follow {
        owner: MutableTarget,
        updates: watch::Sender<Option<MutableItem>>,
    },
    Publish(MutableItem),
}

impl Subscription {
    fn owner(&self) -> Result<MutableTarget> {
        match self {
            Self::Follow { owner, .. } => Ok(owner.clone()),
            Self::Publish(item) => MutableTarget::salted(item.public_key(), item.salt()),
        }
    }
}

#[derive(Default)]
pub(crate) struct Overlays(HashMap<Target, Topic>);

impl Overlays {
    pub(crate) fn join(
        &mut self,
        request: Subscription,
        local: SocketAddr,
        id: NodeId,
    ) -> Result<Vec<Datagram>> {
        let owner = request.owner()?;
        let hash = owner.target();
        self.0.retain(|_, topic| topic.active());
        ensure!(
            self.0.contains_key(&hash) || self.0.len() < MAX_TOPICS,
            Rejection::Busy
        );
        let topic = self
            .0
            .entry(hash)
            .or_insert_with(|| Topic::new(owner.clone(), local, id));
        ensure!(topic.owner == owner, Rejection::Invalid);
        match request {
            Subscription::Follow { updates, .. } => {
                topic.observers.retain(|tx| !tx.is_closed());
                ensure!(topic.observers.len() < MAX_OBSERVERS, Rejection::Busy);
                topic.observers.push(updates);
                topic.notify();
                Ok(Vec::new())
            }
            Subscription::Publish(item) => {
                if topic.latest.as_ref() != Some(&item) {
                    topic.install(item, None)?;
                    topic.published = Some(Instant::now());
                    Ok(topic.forward())
                } else {
                    topic.published = Some(Instant::now());
                    Ok(Vec::new())
                }
            }
        }
    }

    /// No tagged packet, including one with a malformed or unknown topic,
    /// may reach ordinary KRPC or satisfy its pending transaction.
    pub(crate) fn receive(
        &mut self,
        data: &[u8],
        remote: SocketAddr,
    ) -> Result<Option<Vec<Datagram>>> {
        let Some(encoded) = Bencoded::new(data).dictionary_value(b"c")? else {
            return Ok(None);
        };
        let target: Target = Bencoded::new(encoded).byte_string()?.try_into()?;
        let Some(topic) = self.0.get_mut(&target).filter(|topic| topic.active()) else {
            return Ok(Some(Vec::new()));
        };
        Ok(Some(topic.receive(data, remote)?))
    }

    pub(crate) fn active(&self, target: &Target) -> bool {
        self.0.get(target).is_some_and(Topic::active)
    }

    pub(crate) fn discovered(&mut self, target: &Target, peers: &[SocketAddr]) -> Vec<Datagram> {
        let Some(topic) = self.0.get_mut(target).filter(|topic| topic.active()) else {
            return Vec::new();
        };
        // A public DHT referral is only an address. Contact it using GET,
        // and add it to the topic table only after a correlated reply.
        peers
            .iter()
            .copied()
            .take(64)
            .filter_map(|addr| topic.probe(addr, None, 0))
            .collect()
    }

    /// Return the targets that need ordinary DHT get_peers/announce_peer
    /// bootstrap, separately from topic-only KRPC transmissions.
    pub(crate) fn service(&mut self, id: NodeId) -> (Vec<Target>, Vec<Datagram>) {
        self.0.retain(|_, topic| topic.active());
        let mut bootstrap = Vec::new();
        let mut packets = Vec::new();
        for (target, topic) in &mut self.0 {
            topic.tick(id, &mut packets);
            if Instant::now() >= topic.renew_at {
                bootstrap.push(*target);
                let delay = if topic.routes.is_empty() { 60 } else { 15 * 60 };
                topic.renew_at = Instant::now() + Duration::from_secs(delay);
                packets.extend(topic.forward());
            }
        }
        (bootstrap, packets)
    }
}

impl Topic {
    pub(super) fn active(&self) -> bool {
        self.published
            .is_some_and(|last| last.elapsed() < PUBLICATION_WINDOW)
            || self.observers.iter().any(|observer| !observer.is_closed())
    }

    pub(super) fn notify(&self) {
        let Some(item) = &self.latest else { return };
        for observer in &self.observers {
            observer.send_if_modified(|current| {
                if current
                    .as_ref()
                    .is_none_or(|prior| prior.sequence() < item.sequence())
                {
                    *current = Some(item.clone());
                    true
                } else {
                    false
                }
            });
        }
    }

    /// Other local socket addresses may have learned a newer authenticated
    /// revision. Share only the signed item, never routes or write tokens.
    fn tick(&mut self, id: NodeId, packets: &mut Vec<Datagram>) {
        if self.id != id {
            self.recenter(id);
            self.renew_at = Instant::now();
        }
        self.expire();
        self.observers.retain(|observer| !observer.is_closed());
        if let Some(item) = self
            .observers
            .iter()
            .filter_map(|observer| observer.borrow().clone())
            .max_by_key(MutableItem::sequence)
            && self
                .latest
                .as_ref()
                .is_none_or(|prior| prior.sequence() < item.sequence())
            && self.install(item, None).is_ok()
        {
            packets.extend(self.forward());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::{
        bep_0050::wire::{Body, Fields, Header},
        conformance,
    };
    use serde_bencode::value::Value;
    use serde_json::json;

    #[tokio::test(start_paused = true)]
    async fn releasing_receivers_and_expiring_publishers_reclaims_capacity() -> Result<()> {
        let local = "127.0.0.1:7700".parse()?;
        let id = NodeId::from([7; 20]);
        let owner = MutableTarget::salted([3; 32], b"watch")?;
        let mut topics = Overlays::default();
        let mut leases = Vec::new();
        for _ in 0..MAX_OBSERVERS {
            let (updates, rx) = watch::channel(None);
            topics.join(
                Subscription::Follow {
                    owner: owner.clone(),
                    updates,
                },
                local,
                id,
            )?;
            leases.push(rx);
        }
        let (updates, rx) = watch::channel(None);
        let extra = Subscription::Follow {
            owner: owner.clone(),
            updates,
        };
        assert!(topics.join(extra.clone(), local, id).is_err());
        leases.pop();
        topics.join(extra, local, id)?;
        drop(leases);
        assert!(topics.active(&owner.target()));
        drop(rx);
        assert!(!topics.active(&owner.target()));
        assert!(topics.service(id).0.is_empty());
        for i in 0..MAX_TOPICS {
            let item = MutableItem::sign(&[3; 32], &(i as u64).to_be_bytes(), 0, b"1:a")?;
            topics.join(Subscription::Publish(item), local, id)?;
        }
        let extra = Subscription::Publish(MutableItem::sign(&[3; 32], b"extra", 0, b"1:a")?);
        assert!(topics.join(extra.clone(), local, id).is_err());
        assert_eq!(topics.service(id).0.len(), MAX_TOPICS);
        tokio::time::advance(PUBLICATION_WINDOW).await;
        topics.join(extra, local, id)?;
        assert_eq!(topics.service(id).0.len(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[ignore = "requires spock"]
    async fn spock_bep_0050_transaction() -> Result<()> {
        let item = MutableItem::sign(&[4; 32], b"job", 1, b"1:x")?;
        let owner = MutableTarget::salted(item.public_key(), item.salt())?;
        let target = owner.target();
        let own = NodeId::from([42; 20]);
        let peer = NodeId::from([43; 20]);
        let local = "127.0.0.1:4901".parse()?;
        let addr = "127.0.0.1:4902".parse()?;
        for finish in [0, 6, 7] {
            let mut overlays = Overlays::default();
            let (updates, watch) = watch::channel(None);
            overlays.join(
                Subscription::Follow {
                    owner: owner.clone(),
                    updates,
                },
                local,
                own,
            )?;
            let (bootstrap, packets) = overlays.service(own);
            assert_eq!(bootstrap, [target]);
            assert!(packets.is_empty());
            let probe = overlays
                .0
                .get_mut(&target)
                .unwrap()
                .probe(addr, Some(peer), 0)
                .unwrap();
            let tid = Body(&probe.payload).bytes(b"t")?;
            let other = [tid[0] ^ 1, tid[1], tid[2], tid[3]];
            let observe = |overlays: &Overlays| {
                let topic = &overlays.0[&target];
                json!({"pending": !topic.pending.is_empty(), "verified": topic.routes.knows(peer,addr),"retained":watch.borrow().as_ref().map_or(-1,MutableItem::sequence)})
            };
            let mut trace = vec![json!({"state":observe(&overlays)})];
            for kind in [1, 2, 3, 4, 5, 8, 9, 10, finish, 0, 6, 7] {
                let header = Header {
                    topic: if kind == 1 { [1; 20] } else { target },
                    local: if kind == 3 { [55; 20].into() } else { peer },
                    remote: local,
                    transaction: if kind == 4 { &other } else { tid },
                };
                let mut fields = match kind {
                    8 => Fields::from([(
                        b"values".to_vec(),
                        Value::List(vec![Value::Bytes(vec![1; 6])]),
                    )]),
                    10 => MutableItem::sign(&[7; 32], b"job", 1, b"1:x")?.reply_fields(None)?,
                    _ => item.reply_fields(None)?,
                };
                if kind == 9 {
                    fields.insert(b"sig".to_vec(), Value::Bytes(vec![0; 64]));
                }
                if kind != 5 {
                    fields.insert(b"token".to_vec(), Value::Bytes(vec![1]));
                }
                let packet = if kind == 6 {
                    header.error(203, "bad")?
                } else {
                    header.reply(fields)?
                };
                if kind == 7 {
                    tokio::time::advance(Duration::from_secs(5)).await;
                    overlays.service(own);
                }
                let via = if kind == 2 {
                    "127.0.0.1:4903".parse()?
                } else {
                    addr
                };
                if let Ok(result) = overlays.receive(&packet.payload, via) {
                    assert!(result.is_some_and(|packets| packets.is_empty()));
                }
                trace.push(json!({"action":"receive","args":[kind],"state":observe(&overlays)}));
            }
            conformance::trace_model("bep_0050_transaction", 50, trace);
        }
        Ok(())
    }
}
