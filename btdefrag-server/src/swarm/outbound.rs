// Outbound peer connector for leeching.
//
// Connects to peers discovered via tracker announces and performs the
// BEP 3 handshake. Returns an established TCP stream ready for framing.

use anyhow::{Context, Result, bail};
use log::info;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;

use crate::bep::bep_0003::handshake::Handshake;

pub struct OutboundHandshake {
    our_peer_id: [u8; 20],
    info_hash: [u8; 20],
    /// BEP 52: set the v2 upgrade bit in outgoing handshakes (hybrid torrents).
    v2_upgrade: bool,
}

impl OutboundHandshake {
    pub fn new(our_peer_id: [u8; 20], info_hash: [u8; 20]) -> Self {
        Self {
            our_peer_id,
            info_hash,
            v2_upgrade: false,
        }
    }

    pub fn with_v2_upgrade(mut self, v2_upgrade: bool) -> Self {
        self.v2_upgrade = v2_upgrade;
        self
    }

    /// Connect to a peer, perform handshake, verify info_hash.
    /// Returns (stream, remote_peer_id, supports_extensions).
    pub async fn connect(
        &self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<(TcpStream, [u8; 20], bool)> {
        let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .context("connect timeout")?
            .with_context(|| format!("connect to {addr}"))?;

        // Send our handshake
        let mut our_handshake = Handshake::new(self.info_hash, self.our_peer_id);
        if self.v2_upgrade {
            our_handshake.set_v2_upgrade();
        }
        tokio::time::timeout(Duration::from_secs(10), our_handshake.write(&mut stream))
            .await
            .context("handshake write timeout")?
            .context("write handshake")?;

        // Read their handshake
        let their_handshake =
            tokio::time::timeout(Duration::from_secs(10), Handshake::read(&mut stream))
                .await
                .context("handshake read timeout")?
                .context("read handshake")?;

        // Verify info_hash matches
        if their_handshake.info_hash != self.info_hash {
            bail!(
                "info_hash mismatch from {}: expected {}, got {}",
                addr,
                hex::encode(self.info_hash),
                hex::encode(their_handshake.info_hash)
            );
        }

        // Reject connection to ourselves
        if their_handshake.peer_id == self.our_peer_id {
            bail!("connected to ourselves at {addr}");
        }

        let supports_extensions = their_handshake.supports_extensions();

        info!(
            "outbound handshake with {} complete, peer_id={}, extensions={}",
            addr,
            hex::encode(their_handshake.peer_id),
            supports_extensions,
        );

        Ok((stream, their_handshake.peer_id, supports_extensions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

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

        let connector = OutboundHandshake::new(our_peer_id, info_hash);
        let (_stream, returned_peer_id, _supports_ext) =
            connector.connect(addr, TIMEOUT).await.unwrap();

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

        let connector = OutboundHandshake::new(our_peer_id, our_info_hash);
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

        let connector = OutboundHandshake::new(our_peer_id, info_hash);
        let result = connector.connect(addr, TIMEOUT).await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("ourselves"));
        mock_handle.await.unwrap();
    }
}
