//! Verified contacts are restart hints. Always probe them again before use.
use crate::bep::bep_0005::node::DhtHandle;
use crate::db::own::OwnDb;
use anyhow::Result;
use std::net::SocketAddrV4;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub(super) const CONTACTS: &str = "dht_bootstrap";

pub struct RoutingContacts<'a>(&'a OwnDb);

impl<'a> RoutingContacts<'a> {
    pub fn new(db: &'a OwnDb) -> Self {
        Self(db)
    }

    pub async fn restore(&self, node: &DhtHandle) -> Result<()> {
        if let Some(json) = self.0.get_setting(CONTACTS).await? {
            let contacts: Vec<SocketAddrV4> = serde_json::from_str(&json)?;
            for addr in contacts {
                node.add_bootstrap_node(addr).await?;
            }
        }
        Ok(())
    }

    async fn checkpoint(&self, node: &DhtHandle) -> Result<()> {
        let verified: Vec<SocketAddrV4> = node
            .bootstrap_contacts()
            .await?
            .into_iter()
            .map(|(ip, port)| Ok(SocketAddrV4::new(ip.parse()?, port)))
            .collect::<Result<_>>()?;
        if !verified.is_empty() {
            self.0
                .set_setting(CONTACTS, &serde_json::to_string(&verified)?)
                .await?;
        }
        Ok(())
    }

    pub async fn remember(&self, node: &DhtHandle, cancel: CancellationToken) {
        while cancel
            .run_until_cancelled(tokio::time::sleep(Duration::from_secs(60)))
            .await
            .is_some()
        {
            if let Err(error) = self.checkpoint(node).await {
                log::warn!("cannot save DHT contacts: {error}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0003::messages::PeerMessage;
    use crate::bep::bep_0005::node::DhtNode;
    use crate::bep::bep_0027::Discovery;
    use crate::swarm::network::SwarmIdentity;
    use std::net::{Ipv4Addr, SocketAddr};
    use tokio::time::timeout;

    struct LocalNode {
        node: DhtHandle,
        address: SocketAddrV4,
    }

    impl LocalNode {
        async fn start(cancel: &CancellationToken) -> Result<Self> {
            let node =
                DhtNode::start(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0), cancel.clone()).await?;
            let PeerMessage::Port { port } = node.port_message() else {
                unreachable!()
            };
            Ok(Self {
                node,
                address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
            })
        }

        async fn wait_for(&self, contact: SocketAddrV4) -> Result<()> {
            timeout(Duration::from_secs(3), async {
                loop {
                    if self
                        .node
                        .bootstrap_contacts()
                        .await?
                        .into_iter()
                        .any(|(ip, port)| ip == contact.ip().to_string() && port == contact.port())
                    {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?
        }
    }

    #[tokio::test]
    async fn restart_reprobes_verified_contacts_then_discovers_the_swarm() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let cache = RoutingContacts::new(&db);
        let cancel = CancellationToken::new();
        let router = LocalNode::start(&cancel).await?;
        let first = LocalNode::start(&cancel).await?;
        first.node.add_bootstrap_node(router.address).await?;
        first.wait_for(router.address).await?;
        cache.checkpoint(&first.node).await?;

        let restarted = LocalNode::start(&cancel).await?;
        cache.restore(&restarted.node).await?;
        restarted.wait_for(router.address).await?;
        let hash = [0x9b; 20];
        first.node.announce(hash, 36219).await?;
        let expected = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 36219);
        timeout(Duration::from_secs(3), async {
            while !router
                .node
                .get_peers(hash)
                .await
                .unwrap()
                .contains(&expected)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        let public = SwarmIdentity::new(hash, Discovery::Public).on(Some(restarted.node.clone()));
        let mut found = public.discover(41237, cancel.clone());
        assert_eq!(
            timeout(Duration::from_secs(3), found.recv()).await?,
            Some((SocketAddr::V4(expected), hash))
        );

        let private = SwarmIdentity::new(hash, Discovery::TrackerOnly).on(Some(restarted.node));
        assert!(
            private
                .discover(41237, cancel.clone())
                .recv()
                .await
                .is_none()
        );
        let (_, _, negotiated) = public.answer(&private.offer([1; 20]), [2; 20])?;
        assert!(public.port_message(negotiated).is_none());
        cancel.cancel();
        Ok(())
    }
}
