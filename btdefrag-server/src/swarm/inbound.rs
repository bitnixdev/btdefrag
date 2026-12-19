//! Dispatch each peer only after negotiating with the selected swarm's policy.
use anyhow::{Context, Result};
use log::{debug, info, warn};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, mpsc};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::bep::bep_0003::handshake::Handshake;
use crate::bep::bep_0004::PeerProtocol;
use crate::bep::bep_0005::{BootstrapNodes, node::DhtHandle};
use crate::bep::bep_0027::{Discovery, PeerScope, TrackerAccess, TrackerRegistry};
use crate::swarm::network::{SwarmIdentity, SwarmNetwork};

#[derive(Debug)]
pub struct IncomingPeer {
    stream: TcpStream,
    addr: SocketAddr,
    id: [u8; 20],
    negotiated: PeerProtocol,
    response: Handshake,
    scope: Option<PeerScope>,
}

impl IncomingPeer {
    pub(super) fn new(
        stream: TcpStream,
        addr: SocketAddr,
        id: [u8; 20],
        negotiated: PeerProtocol,
        response: Handshake,
    ) -> Self {
        Self {
            stream,
            addr,
            id,
            negotiated,
            response,
            scope: None,
        }
    }

    pub(super) fn fast_grants(&self, pieces: u32) -> crate::bep::bep_0006::AllowedFastSet {
        if self.negotiated.fast() {
            self.response.fast_grants(self.addr.ip(), pieces)
        } else {
            Default::default()
        }
    }

    pub(super) fn admit<P>(
        self,
        active: &HashMap<[u8; 20], P>,
    ) -> Option<(TcpStream, SocketAddr, [u8; 20], PeerProtocol)> {
        // A completed send can sit in the swarm queue across a tracker change.
        if self.scope.as_ref().is_some_and(PeerScope::expired) {
            return None;
        }
        (!active.contains_key(&self.id)).then_some((
            self.stream,
            self.addr,
            self.id,
            self.negotiated,
        ))
    }
}

#[derive(Clone)]
struct Route {
    network: SwarmNetwork,
    trackers: TrackerAccess,
    sender: mpsc::Sender<IncomingPeer>,
}

impl Route {
    async fn accept(
        &self,
        mut stream: TcpStream,
        addr: SocketAddr,
        peer_id: [u8; 20],
        request: Handshake,
    ) -> Result<()> {
        let scope = self.trackers.bind_inbound();
        let handoff = async {
            let (response, id, negotiated) = self.network.answer(&request, peer_id)?;
            response.write(&mut stream).await?;
            self.sender
                .send(IncomingPeer {
                    stream,
                    addr,
                    id,
                    negotiated,
                    response,
                    scope: scope.clone(),
                })
                .await
                .context("swarm channel closed")
        };
        match &scope {
            Some(peers) => peers.run(handoff).await.unwrap_or(Ok(())),
            None => handoff.await,
        }
    }
}

#[derive(Clone, Default)]
pub struct SwarmRoutes {
    active: Arc<RwLock<HashMap<[u8; 20], Vec<Route>>>>,
    dht: Option<DhtHandle>,
    private_trackers: TrackerRegistry,
}

impl SwarmRoutes {
    pub fn new(dht: Option<DhtHandle>) -> Self {
        Self {
            dht,
            ..Self::default()
        }
    }

    pub fn network(&self, identity: SwarmIdentity) -> SwarmNetwork {
        identity
            .on(self.dht.clone())
            .sharing(&self.private_trackers)
    }

    /// Prefer the seeding route when simultaneously serving and downloading.
    pub async fn register(
        &self,
        network: &SwarmNetwork,
        sender: &mpsc::Sender<IncomingPeer>,
        seeding: bool,
    ) {
        let mut active = self.active.write().await;
        for hash in network.wire_hashes() {
            let route = Route {
                network: network.clone(),
                trackers: network.join_trackers(),
                sender: sender.clone(),
            };
            let routes = active.entry(hash).or_default();
            routes.retain(|r| !r.sender.same_channel(sender));
            if seeding {
                routes.insert(0, route);
            } else {
                routes.push(route);
            }
        }
    }

    pub async fn unregister(&self, sender: &mpsc::Sender<IncomingPeer>) {
        self.active.write().await.retain(|_, routes| {
            routes.retain(|route| !route.sender.same_channel(sender));
            !routes.is_empty()
        });
    }

    pub async fn bootstrap(&self, metainfo: &[u8], discovery: Discovery) -> Result<()> {
        let Some(node) = self.dht.as_ref().filter(|_| discovery.allows_exchange()) else {
            return Ok(());
        };
        for (host, port) in BootstrapNodes::from_metainfo(metainfo)?.into_iter().take(8) {
            if let Ok(Ok(addresses)) = timeout(
                Duration::from_secs(3),
                tokio::net::lookup_host((host.as_str(), port)),
            )
            .await
            {
                for addr in addresses.take(2) {
                    if let SocketAddr::V4(addr) = addr {
                        node.add_bootstrap_node(addr).await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn incoming(
        &self,
        mut stream: TcpStream,
        addr: SocketAddr,
        peer_id: [u8; 20],
    ) -> Result<()> {
        let request = Handshake::read(&mut stream).await?;
        let route = request
            .route(&*self.active.read().await)
            .and_then(|routes| routes.iter().find(|route| !route.sender.is_closed()))
            .cloned();
        if let Some(route) = route {
            route.accept(stream, addr, peer_id, request).await?;
        }
        Ok(())
    }
}

pub struct InboundPeers {
    listen_addr: SocketAddr,
    our_peer_id: [u8; 20],
    routes: SwarmRoutes,
    cancel: CancellationToken,
}

impl InboundPeers {
    pub fn new(
        listen_addr: SocketAddr,
        our_peer_id: [u8; 20],
        routes: SwarmRoutes,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            listen_addr,
            our_peer_id,
            routes,
            cancel,
        }
    }

    pub async fn run(self) -> Result<()> {
        let listener = TcpListener::bind(self.listen_addr)
            .await
            .with_context(|| format!("failed to bind BT listener on {}", self.listen_addr))?;
        info!("BitTorrent peer listener on {}", self.listen_addr);
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => return Ok(()),
                result = listener.accept() => match result {
                    Ok((stream, addr)) => {
                        let routes = self.routes.clone();
                        let peer_id = self.our_peer_id;
                        tokio::spawn(async move {
                            match timeout(Duration::from_secs(10), routes.incoming(stream, addr, peer_id)).await {
                                Ok(Err(e)) => debug!("incoming connection from {addr} failed: {e}"),
                                Err(_) => debug!("handshake timed out from {addr}"),
                                Ok(Ok(())) => {}
                            }
                        });
                    }
                    Err(e) => warn!("accept error: {e}"),
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn private_switch_cancels_a_blocked_handoff_and_rejects_queued_peers() -> Result<()> {
        use tokio::io::AsyncReadExt;

        timeout(Duration::from_secs(3), async {
            let routes = SwarmRoutes::default();
            let hash = [1; 20];
            let network = routes.network(SwarmIdentity::new(hash, Discovery::TrackerOnly));
            let (sender, mut incoming) = mpsc::channel(1);
            routes.register(&network, &sender, true).await;
            let access = network.join_trackers();
            // Hold the announce lock while accepting peers. Inbound handshakes
            // must bind to this generation even during a long tracker request.
            let mut round = access.begin().await;
            round.select("https://first.invalid/announce").await;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let connect = async |id| -> Result<_> {
                let mut peer = TcpStream::connect(listener.local_addr()?).await?;
                let (local, addr) = listener.accept().await?;
                Handshake::new(hash, [id; 20]).write(&mut peer).await?;
                let routes = routes.clone();
                let task = tokio::spawn(async move { routes.incoming(local, addr, [3; 20]).await });
                Handshake::read(&mut peer).await?;
                Ok((peer, task))
            };

            let (mut queued, accepted) = connect(2).await?;
            accepted.await??;
            assert_eq!(incoming.len(), 1);
            let (mut blocked, pending) = connect(4).await?;
            assert!(!pending.is_finished());
            round.select("https://second.invalid/announce").await;
            pending.await??;
            assert_eq!(blocked.read(&mut [0]).await?, 0);

            let active = HashMap::<_, ()>::new();
            assert!(incoming.try_recv()?.admit(&active).is_none());
            assert_eq!(queued.read(&mut [0]).await?, 0);
            assert!(incoming.try_recv().is_err());
            let (_fresh, accepted) = connect(5).await?;
            accepted.await??;
            assert!(incoming.try_recv()?.admit(&active).is_some());
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn seed_departure_restores_the_still_active_download_on_both_wire_hashes() -> Result<()> {
        use crate::bep::bep_0052::metainfo::TorrentVersion;
        let routes = SwarmRoutes::default();
        let identity = SwarmIdentity::from_info([1; 20], TorrentVersion::Hybrid, Some(b"de"))?;
        let network = routes.network(identity);
        let (download, mut leecher) = mpsc::channel(1);
        let (seed, mut seeder) = mpsc::channel(1);
        routes.register(&network, &download, false).await;
        routes.register(&network, &seed, true).await;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        for hash in network.wire_hashes() {
            let mut peer = TcpStream::connect(listener.local_addr()?).await?;
            let (local, addr) = listener.accept().await?;
            Handshake::new(hash, [2; 20]).write(&mut peer).await?;
            routes.incoming(local, addr, [3; 20]).await?;
            assert!(seeder.try_recv().is_ok());
            assert!(leecher.try_recv().is_err());
        }
        routes.unregister(&seed).await;
        for hash in network.wire_hashes() {
            let mut peer = TcpStream::connect(listener.local_addr()?).await?;
            let (local, addr) = listener.accept().await?;
            Handshake::new(hash, [2; 20]).write(&mut peer).await?;
            routes.incoming(local, addr, [3; 20]).await?;
            assert!(leecher.try_recv().is_ok());
        }
        routes.unregister(&download).await;
        assert!(routes.active.read().await.is_empty());
        Ok(())
    }
}
