// Outbound peer connector for leeching.
//
// Connects to peers discovered via tracker announces and performs the
// BEP 3 handshake. Returns an established TCP stream ready for framing.

use anyhow::{Context, Result, bail};
use log::debug;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;

use crate::protocol::handshake::Handshake;

pub struct OutboundConnector {
    our_peer_id: [u8; 20],
    info_hash: [u8; 20],
}

impl OutboundConnector {
    pub fn new(our_peer_id: [u8; 20], info_hash: [u8; 20]) -> Self {
        Self {
            our_peer_id,
            info_hash,
        }
    }

    /// Connect to a peer, perform handshake, verify info_hash.
    /// Returns (stream, remote_peer_id).
    pub async fn connect(
        &self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<(TcpStream, [u8; 20])> {
        let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .context("connect timeout")?
            .with_context(|| format!("connect to {addr}"))?;

        // Send our handshake
        let our_handshake = Handshake::new(self.info_hash, self.our_peer_id);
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

        debug!(
            "outbound connection to {} established, peer_id={}",
            addr,
            hex::encode(their_handshake.peer_id)
        );

        Ok((stream, their_handshake.peer_id))
    }
}
