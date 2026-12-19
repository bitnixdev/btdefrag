//! Per-swarm scope for discovery and peer negotiation. Private swarms never
//! receive a DHT handle, even when another swarm in this process uses one.
use crate::bep::bep_0003::handshake::Handshake;
use crate::bep::bep_0003::messages::PeerMessage;
use crate::bep::bep_0004::{Capabilities, PeerProtocol};
use crate::bep::bep_0005::node::DhtHandle;
use crate::bep::bep_0027::{Discovery, TrackerAccess, TrackerRegistry};
use crate::bep::bep_0052::metainfo::TorrentVersion;
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::net::{IpAddr, SocketAddr, SocketAddrV4};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct SwarmIdentity {
    hash: [u8; 20],
    hybrid: Option<[u8; 20]>,
    direct_v2: bool,
    discovery: Discovery,
}

impl SwarmIdentity {
    pub fn new(hash: [u8; 20], discovery: Discovery) -> Self {
        Self {
            hash,
            discovery,
            hybrid: None,
            direct_v2: false,
        }
    }

    /// Only a verified BEP 52 hybrid may answer on both wire identities.
    pub fn from_info(hash: [u8; 20], version: TorrentVersion, info: Option<&[u8]>) -> Result<Self> {
        let discovery = info
            .map(Discovery::try_from)
            .transpose()?
            .unwrap_or(Discovery::TrackerOnly);
        let hybrid = info
            .filter(|_| version == TorrentVersion::Hybrid)
            .map(|info| {
                let digest: [u8; 32] = Sha256::digest(info).into();
                *digest.first_chunk::<20>().unwrap()
            });
        Ok(Self {
            hash,
            hybrid,
            direct_v2: version == TorrentVersion::V2Only,
            discovery,
        })
    }

    pub fn on(self, dht: Option<DhtHandle>) -> SwarmNetwork {
        SwarmNetwork {
            dht: dht.filter(|_| self.discovery.allows_exchange()),
            identity: self,
            private_trackers: TrackerRegistry::default(),
        }
    }
}

#[derive(Clone)]
pub struct SwarmNetwork {
    identity: SwarmIdentity,
    dht: Option<DhtHandle>,
    private_trackers: TrackerRegistry,
}

impl SwarmNetwork {
    pub(super) fn sharing(self, trackers: &TrackerRegistry) -> Self {
        Self {
            private_trackers: trackers.clone(),
            ..self
        }
    }

    pub(super) fn join_trackers(&self) -> TrackerAccess {
        self.private_trackers
            .participate(self.identity.hash, self.identity.discovery)
    }

    pub fn wire_hashes(&self) -> impl Iterator<Item = [u8; 20]> {
        std::iter::once(self.identity.hash).chain(self.identity.hybrid)
    }

    pub fn allows_exchange(&self) -> bool {
        self.identity.discovery.allows_exchange()
    }

    fn capabilities(&self) -> Capabilities {
        if self.dht.is_some() {
            Capabilities::BASE.with_dht()
        } else {
            Capabilities::BASE
        }
    }

    pub fn offer(&self, peer_id: [u8; 20]) -> Handshake {
        let capabilities = self.capabilities();
        let advertised = if self.identity.hybrid.is_some() {
            capabilities.with_upgrade()
        } else {
            capabilities
        };
        Handshake::new(self.identity.hash, peer_id).advertising(advertised)
    }

    /// A peer discovered under the alternate v2 identity may not recognize
    /// the v1 swarm. A direct v2 handshake must not offer another upgrade.
    pub(super) fn via(self, hash: Option<[u8; 20]>) -> Self {
        if let Some(secondary) = self.identity.hybrid
            && hash == Some(secondary)
        {
            Self {
                identity: SwarmIdentity {
                    direct_v2: true,
                    ..SwarmIdentity::new(secondary, self.identity.discovery)
                },
                ..self
            }
        } else {
            self
        }
    }

    fn protocol(&self, reply: &Handshake, common: Capabilities) -> PeerProtocol {
        let v2 =
            self.identity.direct_v2 || self.identity.hybrid.is_some_and(|h| reply.identifies(&h));
        PeerProtocol::negotiated(common, v2)
    }

    pub fn accept(&self, sent: &Handshake, reply: &Handshake) -> Result<([u8; 20], PeerProtocol)> {
        let (id, common) = sent.accept(reply, self.identity.hybrid)?;
        Ok((id, self.protocol(reply, common)))
    }

    pub fn answer(
        &self,
        request: &Handshake,
        peer_id: [u8; 20],
    ) -> Result<(Handshake, [u8; 20], PeerProtocol)> {
        let (response, id, common) =
            request.response(peer_id, self.capabilities(), self.identity.hybrid)?;
        let protocol = self.protocol(&response, common);
        Ok((response, id, protocol))
    }

    pub fn port_message(&self, negotiated: PeerProtocol) -> Option<PeerMessage> {
        self.dht
            .as_ref()
            .filter(|_| negotiated.dht())
            .map(DhtHandle::port_message)
    }

    pub async fn contact(&self, remote: SocketAddr, port: u16) {
        if let (Some(node), IpAddr::V4(ip), 1..) = (&self.dht, remote.ip().to_canonical(), port) {
            let _ = node.ping(SocketAddrV4::new(ip, port)).await;
        }
    }

    /// Keep discovery off the peer event loop. A lookup can span several RPC
    /// timeouts. Cancellation drops both the pending lookup and its receiver.
    pub fn discover(
        &self,
        port: u16,
        cancel: CancellationToken,
    ) -> mpsc::Receiver<(SocketAddr, [u8; 20])> {
        let (tx, rx) = mpsc::channel(128);
        let Some(node) = self.dht.clone() else {
            return rx;
        };
        let network = self.clone();
        tokio::spawn(async move {
            let discovery = async {
                loop {
                    // Bootstrap probes are asynchronous. Don't miss the first
                    // announce by a full refresh interval on a cold start.
                    let Ok(contacts) = node.bootstrap_contacts().await else {
                        return;
                    };
                    if contacts.into_iter().next().is_none() {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                    for hash in network.wire_hashes() {
                        if let Ok(peers) = node.get_peers(hash).await {
                            for peer in peers {
                                if tx.send((SocketAddr::V4(peer), hash)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        if port != 0 {
                            let _ = node.announce(hash, port).await;
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(15 * 60)).await;
                }
            };
            tokio::select! {
                _ = cancel.cancelled() => {},
                _ = tx.closed() => {},
                _ = discovery => {},
            }
        });
        rx
    }
}
