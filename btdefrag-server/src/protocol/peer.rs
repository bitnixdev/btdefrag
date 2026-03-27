// BEP 3 peer wire protocol - async TCP peer connection state machine.
//
// Supports both seeding and leeching modes.

use anyhow::Result;
use futures::SinkExt;
use log::{debug, warn};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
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
pub struct PeerConnection<S = TcpStream> {
    peer_id: [u8; 20],
    addr: SocketAddr,
    am_choking: bool,
    peer_choking: bool,
    am_interested: bool,
    leeching_mode: bool,
    framed: Framed<S, PeerCodec>,
    layout: Option<Arc<TorrentLayout>>,
    piece_reader: Option<PieceReader>,
    have_bitfield: Vec<u8>,
    event_tx: mpsc::Sender<PeerEvent>,
    cmd_rx: mpsc::Receiver<ManagerCommand>,
}

impl PeerConnection<TcpStream> {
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
}

impl<S: AsyncRead + AsyncWrite + Unpin> PeerConnection<S> {
    #[cfg(test)]
    fn new_test_leeching(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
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

    #[cfg(test)]
    fn new_test_seeding(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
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
            layout: None,
            piece_reader: None,
            have_bitfield,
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

#[cfg(test)]
mod tests {
    use super::*;
    use futures::SinkExt;
    use tokio::io::DuplexStream;
    use tokio_util::codec::Framed;

    // -- Pure function tests --

    #[test]
    fn make_bitfield_msb_first() {
        // Piece 0 → bit 7 of byte 0; piece 7 → bit 0 of byte 0; piece 8 → bit 7 of byte 1
        let bf = make_bitfield(16, &[0, 7, 8]);
        assert_eq!(bf[0], 0b1000_0001); // piece 0 (bit 7) + piece 7 (bit 0)
        assert_eq!(bf[1], 0b1000_0000); // piece 8 (bit 7)
    }

    #[test]
    fn make_bitfield_empty() {
        let bf = make_bitfield(16, &[]);
        assert_eq!(bf, vec![0, 0]);
    }

    #[test]
    fn bitfield_has_piece_basic() {
        let bf = make_bitfield(16, &[0, 5, 15]);
        assert!(bitfield_has_piece(&bf, 0));
        assert!(bitfield_has_piece(&bf, 5));
        assert!(bitfield_has_piece(&bf, 15));
        assert!(!bitfield_has_piece(&bf, 1));
        assert!(!bitfield_has_piece(&bf, 14));
    }

    #[test]
    fn bitfield_has_piece_out_of_range() {
        let bf = make_bitfield(8, &[0]);
        assert!(!bitfield_has_piece(&bf, 100));
    }

    #[test]
    fn make_complete_bitfield_exact() {
        assert_eq!(make_complete_bitfield(8), vec![0xFF]);
        assert_eq!(make_complete_bitfield(16), vec![0xFF, 0xFF]);
    }

    #[test]
    fn make_complete_bitfield_spare_bits() {
        // 10 pieces → 2 bytes, last byte has 6 spare bits → 0xFF << 6 = 0xC0
        let bf = make_complete_bitfield(10);
        assert_eq!(bf.len(), 2);
        assert_eq!(bf[0], 0xFF);
        assert_eq!(bf[1], 0xC0);

        // 1 piece → 1 byte, 7 spare bits → 0xFF << 7 = 0x80
        let bf = make_complete_bitfield(1);
        assert_eq!(bf, vec![0x80]);
    }

    // -- State machine tests --

    fn test_addr() -> SocketAddr {
        "127.0.0.1:9999".parse().unwrap()
    }

    fn test_peer_id() -> [u8; 20] {
        [0xAA; 20]
    }

    /// Create a seeding PeerConnection over a DuplexStream, returning (peer_conn, remote_stream, event_rx, cmd_tx)
    fn make_seeding_peer(
        have_bitfield: Vec<u8>,
    ) -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<ManagerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let peer = PeerConnection::new_test_seeding(
            test_peer_id(),
            test_addr(),
            local,
            have_bitfield,
            event_tx,
            cmd_rx,
        );
        (peer, remote, event_rx, cmd_tx)
    }

    /// Create a leeching PeerConnection over a DuplexStream
    fn make_leeching_peer() -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<ManagerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let peer = PeerConnection::new_test_leeching(
            test_peer_id(),
            test_addr(),
            local,
            event_tx,
            cmd_rx,
        );
        (peer, remote, event_rx, cmd_tx)
    }

    #[tokio::test]
    async fn request_rejected_when_choking() {
        let bf = make_bitfield(8, &[0]);
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(bf);

        let mut remote_framed = Framed::new(remote, PeerCodec);

        // Spawn the peer connection
        let handle = tokio::spawn(peer.run());

        // Consume Connected event
        let _ = event_rx.recv().await;

        // Send a request while peer is choking (default state)
        remote_framed
            .send(PeerMessage::Request { index: 0, begin: 0, length: 1024 })
            .await
            .unwrap();

        // Give it a moment to process
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Should NOT get a BlockUploaded event
        assert!(event_rx.try_recv().is_err());

        // Clean shutdown
        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn request_rejected_over_16kib() {
        let bf = make_bitfield(8, &[0]);
        let (mut peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(bf);

        // Manually unchoke so request gets past choke check
        peer.am_choking = false;

        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Request with length > 16384
        remote_framed
            .send(PeerMessage::Request { index: 0, begin: 0, length: MAX_BLOCK_SIZE + 1 })
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(event_rx.try_recv().is_err());

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn interested_event_emitted() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(Vec::new());
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed.send(PeerMessage::Interested).await.unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::Interested { peer_id } => assert_eq!(peer_id, test_peer_id()),
            other => panic!("expected Interested, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn unchoke_command_sends_message() {
        let (peer, remote, mut event_rx, cmd_tx) = make_seeding_peer(Vec::new());
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        cmd_tx.send(ManagerCommand::Unchoke).await.unwrap();

        // Read the Unchoke message from the wire
        let msg = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(msg, PeerMessage::Unchoke);

        drop(cmd_tx);
        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn bitfield_sent_on_connect() {
        let bf = make_bitfield(8, &[0, 3, 7]);
        let expected_bf = bf.clone();
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(bf);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // First message on the wire should be Bitfield
        let msg = remote_framed.next().await.unwrap().unwrap();
        match msg {
            PeerMessage::Bitfield { bitfield } => assert_eq!(bitfield, expected_bf),
            other => panic!("expected Bitfield, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn leeching_peer_have_event() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed.send(PeerMessage::Have { piece_index: 42 }).await.unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::PeerHave { peer_id, piece_index } => {
                assert_eq!(peer_id, test_peer_id());
                assert_eq!(piece_index, 42);
            }
            other => panic!("expected PeerHave, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }
}
