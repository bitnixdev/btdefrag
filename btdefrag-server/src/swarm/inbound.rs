// Single TCP listener for all BitTorrent peer connections.
//
// Routes incoming connections to the correct swarm by info_hash.

use anyhow::{Context, Result};
use log::{debug, info, warn};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, mpsc};
use tokio_util::sync::CancellationToken;

use crate::bep::bep_0003::handshake::Handshake;
use crate::swarm::seeding::IncomingPeer;

/// Routes for dispatching incoming connections to the right swarm.
pub type SwarmRoutes = Arc<RwLock<HashMap<[u8; 20], mpsc::Sender<IncomingPeer>>>>;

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

    /// Run the TCP listener. Blocks until cancelled.
    pub async fn run(self) -> Result<()> {
        let listener = TcpListener::bind(self.listen_addr)
            .await
            .with_context(|| format!("failed to bind BT listener on {}", self.listen_addr))?;

        info!("BitTorrent peer listener on {}", self.listen_addr);

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    info!("peer listener shutting down");
                    return Ok(());
                }
                result = listener.accept() => {
                    match result {
                        Ok((stream, addr)) => {
                            let routes = self.routes.clone();
                            let our_peer_id = self.our_peer_id;
                            tokio::spawn(async move {
                                if let Err(e) = handle_incoming(stream, addr, our_peer_id, routes).await {
                                    debug!("incoming connection from {addr} failed: {e}");
                                }
                            });
                        }
                        Err(e) => {
                            warn!("accept error: {e}");
                        }
                    }
                }
            }
        }
    }
}

async fn handle_incoming(
    mut stream: TcpStream,
    addr: SocketAddr,
    our_peer_id: [u8; 20],
    routes: SwarmRoutes,
) -> Result<()> {
    // Read the peer's handshake
    let their_handshake = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        Handshake::read(&mut stream),
    )
    .await
    .context("handshake timeout")??;

    let info_hash = their_handshake.info_hash;

    // Look up the swarm for this info_hash
    let route = {
        let routes = routes.read().await;
        routes.get(&info_hash).cloned()
    };

    let Some(sender) = route else {
        debug!(
            "no swarm for info_hash {}, dropping {addr}",
            hex::encode(info_hash)
        );
        return Ok(());
    };

    // Send our handshake back
    let our_handshake = Handshake::new(info_hash, our_peer_id);
    our_handshake.write(&mut stream).await?;

    // Route to the swarm
    sender
        .send(IncomingPeer {
            stream,
            addr,
            peer_id: their_handshake.peer_id,
            supports_extensions: their_handshake.supports_extensions(),
        })
        .await
        .context("swarm channel closed")?;

    Ok(())
}
