// BEP 3 peer wire protocol - async TCP peer connection state machine.
//
// Supports both seeding and leeching modes.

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
    // Leeching events
    BlockDownloaded {
        peer_id: [u8; 20],
        piece_index: u32,
        offset: u32,
        data: Vec<u8>,
    },
    PeerBitfield {
        peer_id: [u8; 20],
        bitfield: Vec<u8>,
    },
    PeerHave {
        peer_id: [u8; 20],
        piece_index: u32,
    },
    PeerChoked {
        peer_id: [u8; 20],
    },
    PeerUnchoked {
        peer_id: [u8; 20],
    },
}

/// Commands sent from the swarm manager to a peer connection.
#[derive(Debug)]
pub enum ManagerCommand {
    Choke,
    Unchoke,
    Shutdown,
    // Leeching commands
    SendInterested,
    SendNotInterested,
    RequestBlock {
        index: u32,
        begin: u32,
        length: u32,
    },
    CancelBlock {
        index: u32,
        begin: u32,
        length: u32,
    },
}

/// Per-peer connection state machine for seeding.
pub struct PeerConnection {
    peer_id: [u8; 20],
    addr: SocketAddr,
    am_choking: bool,
    peer_choking: bool,
    am_interested: bool,
    leeching_mode: bool,
    framed: Framed<TcpStream, PeerCodec>,
    layout: Option<Arc<TorrentLayout>>,
    piece_reader: Option<PieceReader>,
    have_bitfield: Vec<u8>,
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
        have_bitfield: Vec<u8>,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<ManagerCommand>,
    ) -> Self {
        Self {
            peer_id,
            addr,
            am_choking: true,
            peer_choking: true,
            am_interested: false,
            leeching_mode: false,
            framed: Framed::new(stream, PeerCodec),
            layout: Some(layout),
            piece_reader: Some(piece_reader),
            have_bitfield,
            event_tx,
            cmd_rx,
        }
    }

    /// Create a peer connection in leeching mode.
    /// Layout/PieceReader are optional — leecher may not serve data initially.
    pub fn new_leeching(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: TcpStream,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<ManagerCommand>,
    ) -> Self {
        Self {
            peer_id,
            addr,
            am_choking: true,
            peer_choking: true,
            am_interested: false,
            leeching_mode: true,
            framed: Framed::new(stream, PeerCodec),
            layout: None,
            piece_reader: None,
            have_bitfield: Vec::new(),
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

        // Send bitfield (skip if empty — per BEP 3, no bitfield means no pieces)
        if !self.have_bitfield.is_empty() {
            if let Err(e) = self.framed.send(PeerMessage::Bitfield { bitfield: self.have_bitfield.clone() }).await {
                debug!("failed to send bitfield to {}: {e}", self.addr);
                self.send_disconnected().await;
                return Ok(());
            }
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
                        Some(ManagerCommand::SendInterested) => {
                            self.am_interested = true;
                            if let Err(e) = self.framed.send(PeerMessage::Interested).await {
                                debug!("failed to send interested to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::SendNotInterested) => {
                            self.am_interested = false;
                            if let Err(e) = self.framed.send(PeerMessage::NotInterested).await {
                                debug!("failed to send not-interested to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::RequestBlock { index, begin, length }) => {
                            if let Err(e) = self.framed.send(PeerMessage::Request { index, begin, length }).await {
                                debug!("failed to send request to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::CancelBlock { index, begin, length }) => {
                            if let Err(e) = self.framed.send(PeerMessage::Cancel { index, begin, length }).await {
                                debug!("failed to send cancel to {}: {e}", self.addr);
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
                    return Ok(());
                }
                if length > MAX_BLOCK_SIZE {
                    warn!(
                        "peer {} requested block larger than 16 KiB: {length}",
                        self.addr
                    );
                    return Ok(());
                }
                // Guard: only serve pieces we actually have
                if !bitfield_has_piece(&self.have_bitfield, index) {
                    debug!("peer {} requested piece {index} we don't have", self.addr);
                    return Ok(());
                }

                if let (Some(layout), Some(piece_reader)) =
                    (&self.layout, &self.piece_reader)
                {
                    match piece_reader.read_block(layout, index, begin, length).await {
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
            }
            PeerMessage::Cancel { .. } => {
                // No-op in simple implementation
            }
            PeerMessage::Choke => {
                self.peer_choking = true;
                if self.leeching_mode {
                    let _ = self
                        .event_tx
                        .send(PeerEvent::PeerChoked {
                            peer_id: self.peer_id,
                        })
                        .await;
                }
            }
            PeerMessage::Unchoke => {
                self.peer_choking = false;
                if self.leeching_mode {
                    let _ = self
                        .event_tx
                        .send(PeerEvent::PeerUnchoked {
                            peer_id: self.peer_id,
                        })
                        .await;
                }
            }
            PeerMessage::Have { piece_index } => {
                if self.leeching_mode {
                    let _ = self
                        .event_tx
                        .send(PeerEvent::PeerHave {
                            peer_id: self.peer_id,
                            piece_index,
                        })
                        .await;
                }
            }
            PeerMessage::Bitfield { bitfield } => {
                if self.leeching_mode {
                    let _ = self
                        .event_tx
                        .send(PeerEvent::PeerBitfield {
                            peer_id: self.peer_id,
                            bitfield,
                        })
                        .await;
                }
            }
            PeerMessage::Piece { index, begin, data } => {
                if self.leeching_mode {
                    let _ = self
                        .event_tx
                        .send(PeerEvent::BlockDownloaded {
                            peer_id: self.peer_id,
                            piece_index: index,
                            offset: begin,
                            data,
                        })
                        .await;
                }
            }
            PeerMessage::KeepAlive => {}
        }
        Ok(())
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

fn make_complete_bitfield(num_pieces: u32) -> Vec<u8> {
    let num_bytes = ((num_pieces as usize) + 7) / 8;
    let mut bitfield = vec![0xFFu8; num_bytes];
    let spare = num_bytes * 8 - num_pieces as usize;
    if spare > 0 && !bitfield.is_empty() {
        let last = bitfield.len() - 1;
        bitfield[last] = 0xFF << spare;
    }
    bitfield
}

/// Build a bitfield from a set of have-piece indices. MSB-first per BEP 3.
pub fn make_bitfield(total_pieces: u32, have_indices: &[i32]) -> Vec<u8> {
    let num_bytes = ((total_pieces as usize) + 7) / 8;
    let mut bitfield = vec![0u8; num_bytes];
    for &idx in have_indices {
        let byte_idx = idx as usize / 8;
        let bit_idx = 7 - (idx as usize % 8);
        if byte_idx < num_bytes {
            bitfield[byte_idx] |= 1 << bit_idx;
        }
    }
    bitfield
}

/// Check if a piece index is set in a bitfield.
fn bitfield_has_piece(bitfield: &[u8], piece_index: u32) -> bool {
    let byte_idx = piece_index as usize / 8;
    let bit_idx = 7 - (piece_index as usize % 8);
    byte_idx < bitfield.len() && (bitfield[byte_idx] & (1 << bit_idx)) != 0
}
