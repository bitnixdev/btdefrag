//! Coordinate BEP 50 through the existing socket-owning BEP 5 actor.
use super::{ActiveLookupKind, DhtCommand, DhtHandle, DhtNode, IterativeLookup};
use crate::bep::{
    bep_0044::{MutableItem, MutableTarget},
    bep_0050::{Subscription, TopicDatagram},
};
use anyhow::{Result, ensure};
use tokio::sync::{oneshot, watch};

impl DhtHandle {
    /// Drop the receiver to leave a topic when no other local subscription
    /// or recent publication still needs the overlay.
    pub async fn subscribe(
        &self,
        key: [u8; 32],
        salt: &[u8],
    ) -> Result<watch::Receiver<Option<MutableItem>>> {
        let owner = MutableTarget::salted(key, salt)?;
        let (updates, watch) = watch::channel(None);
        self.subscribe_to(Subscription::Follow { owner, updates })
            .await?;
        Ok(watch)
    }

    /// Publishers also join, to stay reachable while readers discover the
    /// topic on the ordinary DHT. Delivery never scans all subscribers.
    pub async fn publish(&self, item: &MutableItem) -> Result<()> {
        self.subscribe_to(Subscription::Publish(item.clone())).await
    }

    async fn subscribe_to(&self, request: Subscription) -> Result<()> {
        ensure!(
            self.serves_queries(),
            "BEP 50 requires a listening DHT node"
        );
        let mut joined = false;
        let mut failure = None;
        for (position, route) in self
            .nodes
            .iter()
            .filter(|node| !node.tx.is_closed())
            .enumerate()
        {
            super::StartDelay::from(usize::from(position > 0))
                .wait()
                .await;
            let (reply, result) = oneshot::channel();
            let command = DhtCommand::Topic {
                request: request.clone(),
                reply,
            };
            let status = async {
                route.dispatch(command).await?;
                result.await?
            }
            .await;
            match status {
                Ok(()) => joined = true,
                Err(e) => failure = Some(e),
            }
        }
        if !joined && let Some(error) = failure {
            return Err(error);
        }
        ensure!(joined, "no DHT socket for topic");
        Ok(())
    }
}

impl DhtNode {
    pub(super) async fn subscribe_to(&mut self, request: Subscription) -> Result<()> {
        let packets = self
            .topics
            .join(request, self.socket.local_addr(), self.own_id)?;
        self.send_topic_packets(packets).await;
        self.service_topics().await;
        Ok(())
    }

    pub(super) async fn service_topics(&mut self) {
        let (queries, packets) = self.topics.service(self.own_id);
        self.send_topic_packets(packets).await;
        for info_hash in queries {
            let running = self.active_lookups.values().any(|lookup| {
                matches!(lookup.kind, ActiveLookupKind::Topic { info_hash: target } if target == info_hash)
            });
            if !running {
                self.start_lookup(ActiveLookupKind::Topic { info_hash })
                    .await;
            }
        }
    }

    pub(super) async fn topic_bootstrapped(
        &mut self,
        info_hash: [u8; 20],
        lookup: IterativeLookup,
    ) {
        if !self.topics.active(&info_hash) {
            return;
        }
        let mut peers = lookup.collected_peers().to_vec();
        for (addr, _) in self.peer_store.live(&info_hash) {
            if !peers.contains(&addr) {
                peers.push(addr);
            }
        }
        let packets = self.topics.discovered(&info_hash, &peers);
        self.send_topic_packets(packets).await;
        for (id, addr, token) in lookup.announcements() {
            self.send_announce_peer_to(info_hash, super::AnnouncedListener::Topic, token, addr, id)
                .await;
        }
    }

    pub(super) async fn send_topic_packets(&self, packets: Vec<TopicDatagram>) {
        for packet in packets {
            if let Err(e) = packet.send(&self.socket).await {
                log::debug!("DHT topic send failed: {e}");
            }
        }
    }
}
