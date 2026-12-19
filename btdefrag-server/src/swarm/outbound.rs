//! Outgoing connections authenticate the swarm identity before registration.
use super::transport::PeerStream;
use super::{inbound::IncomingPeer, network::SwarmNetwork};
use crate::bep::bep_0003::handshake::Handshake;
use crate::bep::bep_0023::{PeerEndpoint, PeerTarget};
use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::time::Duration;

pub struct OutboundHandshake {
    our_peer_id: [u8; 20],
    network: SwarmNetwork,
    scope: Option<crate::bep::bep_0027::PeerScope>,
}

impl OutboundHandshake {
    pub fn new(our_peer_id: [u8; 20], network: SwarmNetwork) -> Self {
        Self {
            our_peer_id,
            network,
            scope: None,
        }
    }

    pub(super) fn for_tracker(self, session: &crate::tracker::TrackerSession) -> Self {
        Self {
            scope: session.bind_outbound(),
            ..self
        }
    }

    pub async fn connect(&self, addr: SocketAddr, timeout: Duration) -> Result<IncomingPeer> {
        self.dial(addr.into(), timeout).await
    }
    pub(crate) async fn dial(&self, target: PeerTarget, timeout: Duration) -> Result<IncomingPeer> {
        let transport = &self.network.transport;
        match target {
            PeerTarget::Socket(peer) => {
                self.exchange(peer, timeout, transport.connect(*peer.as_ref()))
                    .await
            }
            PeerTarget::Named(name) => {
                let super::transport::Transport::Anonymous(proxy) = transport else {
                    anyhow::bail!("remote peer name requires SOCKS5");
                };
                let (peer, authority) = name.through((*proxy).into());
                self.exchange(peer, timeout, async move {
                    proxy.connect(authority).await.map(PeerStream::Left)
                })
                .await
            }
        }
    }

    pub(crate) async fn dial_utp(
        &self,
        peer: PeerEndpoint,
        timeout: Duration,
    ) -> Result<IncomingPeer> {
        self.exchange(peer, timeout, self.network.transport.utp(*peer.as_ref()))
            .await
    }

    async fn exchange(
        &self,
        peer: PeerEndpoint,
        timeout: Duration,
        connection: impl Future<Output = std::io::Result<PeerStream>>,
    ) -> Result<IncomingPeer> {
        let addr = *peer.as_ref();
        tokio::time::timeout(timeout, async {
            let mut stream = connection.await.context("connect to peer")?;
            let network = self.network.negotiating(&stream, addr)?;
            let offer = network.offer(self.our_peer_id);
            if let (PeerStream::Right(utp), Some(active)) = (&mut stream, &self.scope) {
                utp.bind(active)?;
            }
            offer.write(&mut stream).await?;
            let response = Handshake::read(&mut stream).await?;
            let (id, negotiated) = network.accept(&offer, &response)?;
            peer.verify(id)?;
            Ok(IncomingPeer::new(stream, addr, id, negotiated, response)
                .in_scope(self.scope.clone()))
        })
        .await
        .context("connection or handshake timed out")?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn public(hash: [u8; 20]) -> SwarmNetwork {
        crate::swarm::network::SwarmIdentity::new(hash, crate::bep::bep_0027::Discovery::Public)
            .on(None)
    }

    const TIMEOUT: Duration = Duration::from_secs(5);

    /// Spawn a mock peer that accepts a connection and responds with a handshake.
    async fn scripted_peer(
        info_hash: [u8; 20],
        peer_id: [u8; 20],
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Read their handshake first
            let _their_hs = Handshake::read(&mut stream).await.unwrap();
            // Send ours back
            let hs = Handshake::new(info_hash, peer_id);
            hs.write(&mut stream).await.unwrap();
        });

        (addr, handle)
    }

    #[tokio::test]
    async fn outbound_handshake_success() {
        let info_hash = [0x11; 20];
        let our_peer_id = [0x22; 20];
        let remote_peer_id = [0x33; 20];

        let (addr, peer_task) = scripted_peer(info_hash, remote_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(info_hash));
        let (_, _, returned_peer_id, negotiated) = connector
            .connect(addr, TIMEOUT)
            .await
            .unwrap()
            .admit(&std::collections::HashMap::<_, ()>::new())
            .unwrap();
        assert!(negotiated.fast() && negotiated.extensions());

        assert_eq!(returned_peer_id, remote_peer_id);
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_info_hash_mismatch() {
        let our_info_hash = [0x11; 20];
        let wrong_info_hash = [0xFF; 20];
        let our_peer_id = [0x22; 20];
        let remote_peer_id = [0x33; 20];

        let (addr, peer_task) = scripted_peer(wrong_info_hash, remote_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(our_info_hash));
        let result = connector.connect(addr, TIMEOUT).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("info_hash mismatch")
        );
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_self_connection_rejected() {
        let info_hash = [0x11; 20];
        let our_peer_id = [0x22; 20];

        // Mock peer responds with OUR peer_id (simulating connecting to ourselves)
        let (addr, peer_task) = scripted_peer(info_hash, our_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(info_hash));
        let result = connector.connect(addr, TIMEOUT).await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("ourselves"));
        peer_task.await.unwrap();
    }
}
