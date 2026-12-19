//! Outgoing connections authenticate the swarm identity before registration.
use super::{inbound::IncomingPeer, network::SwarmNetwork};
use crate::bep::bep_0003::handshake::Handshake;
use crate::bep::bep_0023::PeerEndpoint;
use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;

pub struct OutboundHandshake {
    our_peer_id: [u8; 20],
    network: SwarmNetwork,
}

impl OutboundHandshake {
    pub fn new(our_peer_id: [u8; 20], network: SwarmNetwork) -> Self {
        Self {
            our_peer_id,
            network,
        }
    }

    pub async fn connect(&self, addr: SocketAddr, timeout: Duration) -> Result<IncomingPeer> {
        self.dial(addr.into(), timeout).await
    }
    pub(crate) async fn dial(&self, peer: PeerEndpoint, timeout: Duration) -> Result<IncomingPeer> {
        let addr = *peer.as_ref();
        tokio::time::timeout(timeout, async {
            let mut stream = TcpStream::connect(addr).await.context("connect to peer")?;
            let offer = self.network.offer(self.our_peer_id);
            offer.write(&mut stream).await?;
            let response = Handshake::read(&mut stream).await?;
            let (id, negotiated) = self.network.accept(&offer, &response)?;
            peer.verify(id)?;
            Ok(IncomingPeer::new(stream, addr, id, negotiated, response))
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
    async fn mock_peer(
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

        let (addr, mock_handle) = mock_peer(info_hash, remote_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(info_hash));
        let (_, _, returned_peer_id, negotiated) = connector
            .connect(addr, TIMEOUT)
            .await
            .unwrap()
            .admit(&std::collections::HashMap::<_, ()>::new())
            .unwrap();
        assert!(negotiated.fast() && negotiated.extensions());

        assert_eq!(returned_peer_id, remote_peer_id);
        mock_handle.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_info_hash_mismatch() {
        let our_info_hash = [0x11; 20];
        let wrong_info_hash = [0xFF; 20];
        let our_peer_id = [0x22; 20];
        let remote_peer_id = [0x33; 20];

        let (addr, mock_handle) = mock_peer(wrong_info_hash, remote_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(our_info_hash));
        let result = connector.connect(addr, TIMEOUT).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("info_hash mismatch")
        );
        mock_handle.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_self_connection_rejected() {
        let info_hash = [0x11; 20];
        let our_peer_id = [0x22; 20];

        // Mock peer responds with OUR peer_id (simulating connecting to ourselves)
        let (addr, mock_handle) = mock_peer(info_hash, our_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(info_hash));
        let result = connector.connect(addr, TIMEOUT).await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("ourselves"));
        mock_handle.await.unwrap();
    }
}
