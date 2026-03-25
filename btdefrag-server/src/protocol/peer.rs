// BEP 3 peer wire protocol - async TCP peer connection state machine.
//
// Manages the lifecycle of a single peer connection (seeding mode).

use anyhow::Result;
use futures::SinkExt;
use log::{debug, warn};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::StreamExt;
use tokio_util::codec::Framed;

use crate::protocol::messages::{PeerCodec, PeerMessage};
use crate::storage::piece_reader::{PieceReader, TorrentLayout};

const MAX_BLOCK_SIZE: u32 = 16 * 1024; // 16 KiB
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(120);

/// Events sent from a peer connection to the swarm manager.
#[derive(Debug)]
pub enum PeerEvent {
    Connected {
        peer_id: [u8; 20],
        addr: SocketAddr,
    },
    Interested {
        peer_id: [u8; 20],
    },
    NotInterested {
        peer_id: [u8; 20],
    },
    Disconnected {
        peer_id: [u8; 20],
    },
    BlockUploaded {
        peer_id: [u8; 20],
        bytes: u32,
    },
}

/// Commands sent from the swarm manager to a peer connection.
#[derive(Debug)]
pub enum ManagerCommand {
    Choke,
    Unchoke,
    Shutdown,
}

/// Per-peer connection state machine for seeding.
pub struct PeerConnection {
    peer_id: [u8; 20],
    addr: SocketAddr,
    am_choking: bool,
    framed: Framed<TcpStream, PeerCodec>,
    layout: Arc<TorrentLayout>,
    piece_reader: PieceReader,
    event_tx: mpsc::Sender<PeerEvent>,
    cmd_rx: mpsc::Receiver<ManagerCommand>,
}

impl PeerConnection {
    pub fn new(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: TcpStream,
        layout: Arc<TorrentLayout>,
        piece_reader: PieceReader,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<ManagerCommand>,
    ) -> Self {
        Self {
            peer_id,
            addr,
            am_choking: true,
            framed: Framed::new(stream, PeerCodec),
            layout,
            piece_reader,
            event_tx,
            cmd_rx,
        }
    }

    /// Run the peer connection loop. Returns when the connection is closed.
    pub async fn run(mut self) -> Result<()> {
        // Notify manager of connection
        let _ = self
            .event_tx
            .send(PeerEvent::Connected {
                peer_id: self.peer_id,
                addr: self.addr,
            })
            .await;

        // Send bitfield (all 1s since we're a complete seeder)
        let bitfield = self.make_complete_bitfield();
        if let Err(e) = self.framed.send(PeerMessage::Bitfield { bitfield }).await {
            debug!("failed to send bitfield to {}: {e}", self.addr);
            self.send_disconnected().await;
            return Ok(());
        }

        let mut keepalive = interval(KEEPALIVE_INTERVAL);
        keepalive.tick().await; // consume first immediate tick

        loop {
            tokio::select! {
                msg = self.framed.next() => {
                    match msg {
                        Some(Ok(peer_msg)) => {
                            if let Err(e) = self.handle_message(peer_msg).await {
                                debug!("error handling message from {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(Err(e)) => {
                            debug!("read error from {}: {e}", self.addr);
                            break;
                        }
                        None => {
                            debug!("peer {} disconnected", self.addr);
                            break;
                        }
                    }
                }
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(ManagerCommand::Choke) => {
                            self.am_choking = true;
                            if let Err(e) = self.framed.send(PeerMessage::Choke).await {
                                debug!("failed to send choke to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::Unchoke) => {
                            self.am_choking = false;
                            if let Err(e) = self.framed.send(PeerMessage::Unchoke).await {
                                debug!("failed to send unchoke to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::Shutdown) | None => {
                            debug!("shutting down peer {}", self.addr);
                            break;
                        }
                    }
                }
                _ = keepalive.tick() => {
                    if let Err(e) = self.framed.send(PeerMessage::KeepAlive).await {
                        debug!("failed to send keepalive to {}: {e}", self.addr);
                        break;
                    }
                }
            }
        }

        self.send_disconnected().await;
        Ok(())
    }

    async fn handle_message(&mut self, msg: PeerMessage) -> Result<()> {
        match msg {
            PeerMessage::Interested => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::Interested {
                        peer_id: self.peer_id,
                    })
                    .await;
            }
            PeerMessage::NotInterested => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::NotInterested {
                        peer_id: self.peer_id,
                    })
                    .await;
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                if self.am_choking {
                    // Drop requests while choking (per BEP 3)
                    return Ok(());
                }
                if length > MAX_BLOCK_SIZE {
                    warn!(
                        "peer {} requested block larger than 16 KiB: {length}",
                        self.addr
                    );
                    return Ok(());
                }

                match self
                    .piece_reader
                    .read_block(&self.layout, index, begin, length)
                    .await
                {
                    Ok(data) => {
                        let data_len = data.len() as u32;
                        self.framed
                            .send(PeerMessage::Piece {
                                index,
                                begin,
                                data,
                            })
                            .await?;
                        let _ = self
                            .event_tx
                            .send(PeerEvent::BlockUploaded {
                                peer_id: self.peer_id,
                                bytes: data_len,
                            })
                            .await;
                    }
                    Err(e) => {
                        warn!("failed to read piece {index} for {}: {e}", self.addr);
                    }
                }
            }
            PeerMessage::Cancel { .. } => {
                // In a simple implementation, we don't queue requests, so cancel is a no-op
            }
            PeerMessage::KeepAlive
            | PeerMessage::Choke
            | PeerMessage::Unchoke
            | PeerMessage::Have { .. }
            | PeerMessage::Bitfield { .. }
            | PeerMessage::Piece { .. } => {
                // Ignored for seeding mode
            }
        }
        Ok(())
    }

    fn make_complete_bitfield(&self) -> Vec<u8> {
        let num_pieces = self.layout.total_pieces;
        let num_bytes = ((num_pieces as usize) + 7) / 8;
        let mut bitfield = vec![0xFFu8; num_bytes];
        // Clear spare bits in the last byte
        let spare = num_bytes * 8 - num_pieces as usize;
        if spare > 0 && !bitfield.is_empty() {
            let last = bitfield.len() - 1;
            bitfield[last] = 0xFF << spare;
        }
        bitfield
    }

    async fn send_disconnected(&self) {
        let _ = self
            .event_tx
            .send(PeerEvent::Disconnected {
                peer_id: self.peer_id,
            })
            .await;
    }
}
