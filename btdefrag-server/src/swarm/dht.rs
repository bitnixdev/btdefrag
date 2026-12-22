//! Verified contacts are restart hints. Always probe them again before use.
use crate::bep::bep_0005::node::DhtHandle;
use crate::db::own::OwnDb;
use anyhow::Result;
use std::net::SocketAddr;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub(super) const CONTACTS: &str = "dht_bootstrap";

/// Standard public BitTorrent mainline DHT bootstrap routers.
pub const DEFAULT_BOOTSTRAP_ROUTERS: &[(&str, u16)] = &[
    ("router.bittorrent.com", 6881),
    ("dht.transmissionbt.com", 6881),
    ("router.utorrent.com", 6881),
    ("dht.libtorrent.org", 25401),
];

/// Seeds a freshly started DHT node with public bootstrap routers without
/// blocking startup. Retries periodically only while the routing table is empty.
#[derive(Clone)]
pub struct BootstrapRouters {
    endpoints: Vec<(String, u16)>,
    retry_interval: Duration,
}

impl Default for BootstrapRouters {
    fn default() -> Self {
        Self::new(
            DEFAULT_BOOTSTRAP_ROUTERS
                .iter()
                .map(|&(host, port)| (host.to_owned(), port))
                .collect(),
        )
    }
}

impl BootstrapRouters {
    pub fn new(endpoints: Vec<(String, u16)>) -> Self {
        Self {
            endpoints,
            retry_interval: Duration::from_secs(30),
        }
    }

    #[cfg(test)]
    fn with_retry_interval(self, retry_interval: Duration) -> Self {
        Self {
            retry_interval,
            ..self
        }
    }

    /// Resolve and probe all configured routers concurrently in the background,
    /// repeating while no verified contact has entered the routing table yet.
    pub async fn seed(&self, node: &DhtHandle, cancel: CancellationToken) {
        if self.endpoints.is_empty() {
            return;
        }
        loop {
            if cancel.is_cancelled() || node.has_bootstrap_contacts() {
                return;
            }
            let lookups = self.endpoints.iter().map(|(host, port)| {
                let target = (host.clone(), *port);
                let node = node.clone();
                async move {
                    let Ok(Ok(addrs)) = tokio::time::timeout(
                        Duration::from_secs(5),
                        tokio::net::lookup_host(target),
                    )
                    .await
                    else {
                        return;
                    };
                    for addr in addrs.filter(|addr| addr.port() != 0).take(4) {
                        let _ = node.add_bootstrap_node(addr).await;
                    }
                }
            });
            if cancel
                .run_until_cancelled(futures::future::join_all(lookups))
                .await
                .is_none()
            {
                return;
            }
            tokio::select! {
                _ = cancel.cancelled() => return,
                ready = node.wait_for_bootstrap() => {
                    if ready {
                        return;
                    }
                    return;
                }
                _ = tokio::time::sleep(self.retry_interval) => {}
            }
        }
    }
}

pub struct RoutingContacts<'a>(&'a OwnDb);

impl<'a> RoutingContacts<'a> {
    pub fn new(db: &'a OwnDb) -> Self {
        Self(db)
    }

    pub async fn restore(&self, node: &DhtHandle) -> Result<()> {
        if let Some(json) = self.0.get_setting(CONTACTS).await? {
            let contacts: Vec<SocketAddr> = serde_json::from_str(&json)?;
            for addr in contacts {
                node.add_bootstrap_node(addr).await?;
            }
        }
        Ok(())
    }

    async fn checkpoint(&self, node: &DhtHandle) -> Result<()> {
        let mut verified: Vec<SocketAddr> = node
            .bootstrap_contacts()
            .await?
            .into_iter()
            .map(|(ip, port)| Ok(SocketAddr::new(ip.parse()?, port)))
            .collect::<Result<_>>()?;
        let Some(family) = verified.first().map(SocketAddr::is_ipv6) else {
            return Ok(());
        };
        // BEP 32 separates routing tables. A single-stack session can
        // refresh one family's hints without losing the other on restart.
        if verified.iter().all(|addr| addr.is_ipv6() == family)
            && let Some(json) = self.0.get_setting(CONTACTS).await?
            && let Ok(saved) = serde_json::from_str::<Vec<SocketAddr>>(&json)
        {
            verified.extend(saved.into_iter().filter(|addr| addr.is_ipv6() != family));
        }
        self.0
            .set_setting(CONTACTS, &serde_json::to_string(&verified)?)
            .await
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
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use tokio::time::timeout;

    struct LocalNode {
        node: DhtHandle,
        address: SocketAddr,
    }

    impl LocalNode {
        async fn start(cancel: &CancellationToken, ip: IpAddr) -> Result<Self> {
            let node = DhtNode::start(SocketAddr::new(ip, 0), cancel.clone()).await?;
            let Some(PeerMessage::Port { port }) = node.port_message(ip) else {
                unreachable!()
            };
            Ok(Self {
                node,
                address: SocketAddr::new(ip, port),
            })
        }

        async fn wait_for(&self, contact: SocketAddr) -> Result<()> {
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
        restart(Ipv4Addr::LOCALHOST.into()).await?;
        restart(Ipv6Addr::LOCALHOST.into()).await
    }

    async fn restart(ip: IpAddr) -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let cache = RoutingContacts::new(&db);
        let cancel = CancellationToken::new();
        let router = LocalNode::start(&cancel, ip).await?;
        let first = LocalNode::start(&cancel, ip).await?;
        let host = router.address.ip().to_string();
        let metainfo = format!(
            "d5:nodesll{}:{}i{}eeee",
            host.len(),
            host,
            router.address.port()
        );
        super::super::inbound::SwarmRoutes::new(Some(first.node.clone()))
            .bootstrap(metainfo.as_bytes(), Discovery::Public)
            .await?;
        first.wait_for(router.address).await?;
        cache.checkpoint(&first.node).await?;

        let restarted = LocalNode::start(&cancel, ip).await?;
        cache.restore(&restarted.node).await?;
        restarted.wait_for(router.address).await?;
        let hash = [0x9b; 20];
        first.node.announce(hash, 36219).await?;
        let expected = SocketAddr::new(ip, 36219);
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
        let mut found = public.discover(std::num::NonZeroU16::new(41237), cancel.clone());
        assert_eq!(
            timeout(Duration::from_secs(3), found.recv()).await?,
            Some((expected, hash))
        );

        let private = SwarmIdentity::new(hash, Discovery::TrackerOnly).on(Some(restarted.node));
        assert!(
            private
                .discover(std::num::NonZeroU16::new(41237), cancel.clone())
                .recv()
                .await
                .is_none()
        );
        let (_, _, negotiated) = public.answer(&private.offer([1; 20]), [2; 20])?;
        assert!(public.port_message(negotiated, expected).is_none());
        cancel.cancel();
        Ok(())
    }

    #[tokio::test]
    async fn bootstrap_routers_seed_populates_contacts_and_stops() -> Result<()> {
        let cancel = CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        let router = LocalNode::start(&cancel, Ipv4Addr::LOCALHOST.into()).await?;
        let client = LocalNode::start(&cancel, Ipv4Addr::LOCALHOST.into()).await?;

        let routers = BootstrapRouters::new(vec![("127.0.0.1".into(), router.address.port())])
            .with_retry_interval(Duration::from_millis(50));
        timeout(
            Duration::from_secs(3),
            routers.seed(&client.node, cancel.clone()),
        )
        .await?;
        assert!(client.node.has_bootstrap_contacts());
        Ok(())
    }
}

#[cfg(test)]
mod restart;
