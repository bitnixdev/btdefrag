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

use std::collections::HashSet;

use crate::protocol::extensions::{
    ExtensionHandshake, LocalExtensionMap, PeerExtensionMap,
};
use crate::protocol::fast_extension::AllowedFastSet;
use crate::protocol::messages::{PeerCodec, PeerMessage};
use crate::protocol::metadata::UtMetadataMessage;
use crate::protocol::pex::PexMessage;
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
    ExtensionHandshake {
        peer_id: [u8; 20],
        extensions: std::collections::HashMap<String, u8>,
        client_version: Option<String>,
        listen_port: Option<u16>,
        max_requests: Option<u32>,
        your_ip: Option<Vec<u8>>,
        metadata_size: Option<u64>,
        upload_only: Option<bool>,
    },
    // BEP 9 ut_metadata events
    MetadataRequest {
        peer_id: [u8; 20],
        piece: u32,
    },
    MetadataData {
        peer_id: [u8; 20],
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    MetadataRejected {
        peer_id: [u8; 20],
        piece: u32,
    },
    // BEP 6 Fast Extension events
    PeerHaveAll {
        peer_id: [u8; 20],
    },
    PeerHaveNone {
        peer_id: [u8; 20],
    },
    SuggestPiece {
        peer_id: [u8; 20],
        piece_index: u32,
    },
    RequestRejected {
        peer_id: [u8; 20],
        index: u32,
        begin: u32,
        length: u32,
    },
    PeerAllowedFast {
        peer_id: [u8; 20],
        piece_index: u32,
    },
    // BEP 5 DHT
    DhtPort {
        peer_id: [u8; 20],
        port: u16,
    },
    // BEP 11 PEX
    PexReceived {
        peer_id: [u8; 20],
        added: Vec<(SocketAddr, crate::protocol::pex::PeerFlags)>,
        dropped: Vec<SocketAddr>,
    },
    // BEP 52 v2 hash messages
    HashRequestReceived {
        peer_id: [u8; 20],
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
    },
    HashesReceived {
        peer_id: [u8; 20],
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
        hashes: Vec<u8>,
    },
    HashRejectReceived {
        peer_id: [u8; 20],
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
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
    // BEP 6 Fast Extension commands
    SendRejectRequest {
        index: u32,
        begin: u32,
        length: u32,
    },
    SendAllowedFast {
        piece_index: u32,
    },
    SendSuggestPiece {
        piece_index: u32,
    },
    // BEP 9 ut_metadata commands
    SendMetadataRequest {
        piece: u32,
    },
    SendMetadataData {
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    SendMetadataReject {
        piece: u32,
    },
    // BEP 11 PEX commands
    SendPex {
        message: PexMessage,
    },
    // BEP 52 v2 hash commands
    SendHashRequest {
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
    },
    SendHashes {
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
        hashes: Vec<u8>,
    },
    SendHashReject {
        pieces_root: [u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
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
    peer_supports_extensions: bool,
    local_extensions: LocalExtensionMap,
    peer_extensions: PeerExtensionMap,
    listen_port: Option<u16>,
    // BEP 6 Fast Extension
    peer_supports_fast_extension: bool,
    peer_allowed_fast_set: HashSet<u32>,
    our_allowed_fast_set: Option<AllowedFastSet>,
    pending_inbound_requests: Vec<(u32, u32, u32)>,
    peer_has_all: bool,
    // BEP 9 ut_metadata
    /// Complete info dictionary bytes for serving metadata requests.
    /// When set, we advertise metadata_size in the extension handshake.
    info_metadata: Option<Arc<Vec<u8>>>,
    // BEP 21 partial seeds
    /// When true, advertise `upload_only: 1` in the extension handshake.
    upload_only: bool,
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
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
        info_metadata: Option<Arc<Vec<u8>>>,
        upload_only: bool,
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
            peer_supports_extensions,
            local_extensions: LocalExtensionMap::default(),
            peer_extensions: PeerExtensionMap::default(),
            listen_port,
            peer_supports_fast_extension: false,
            peer_allowed_fast_set: HashSet::new(),
            our_allowed_fast_set: None,
            pending_inbound_requests: Vec::new(),
            peer_has_all: false,
            info_metadata,
            upload_only,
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
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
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
            peer_supports_extensions,
            local_extensions: LocalExtensionMap::default(),
            peer_extensions: PeerExtensionMap::default(),
            listen_port,
            peer_supports_fast_extension: false,
            peer_allowed_fast_set: HashSet::new(),
            our_allowed_fast_set: None,
            pending_inbound_requests: Vec::new(),
            peer_has_all: false,
            info_metadata: None,
            upload_only: false,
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
            peer_supports_extensions: false,
            local_extensions: LocalExtensionMap::default(),
            peer_extensions: PeerExtensionMap::default(),
            listen_port: None,
            peer_supports_fast_extension: false,
            peer_allowed_fast_set: HashSet::new(),
            our_allowed_fast_set: None,
            pending_inbound_requests: Vec::new(),
            peer_has_all: false,
            info_metadata: None,
            upload_only: false,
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
            peer_supports_extensions: false,
            local_extensions: LocalExtensionMap::default(),
            peer_extensions: PeerExtensionMap::default(),
            listen_port: None,
            peer_supports_fast_extension: false,
            peer_allowed_fast_set: HashSet::new(),
            our_allowed_fast_set: None,
            pending_inbound_requests: Vec::new(),
            peer_has_all: false,
            info_metadata: None,
            upload_only: false,
        }
    }

    #[cfg(test)]
    fn new_test_seeding_with_extensions(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        have_bitfield: Vec<u8>,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<ManagerCommand>,
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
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
            peer_supports_extensions,
            local_extensions: LocalExtensionMap::default(),
            peer_extensions: PeerExtensionMap::default(),
            listen_port,
            peer_supports_fast_extension: false,
            peer_allowed_fast_set: HashSet::new(),
            our_allowed_fast_set: None,
            pending_inbound_requests: Vec::new(),
            peer_has_all: false,
            info_metadata: None,
            upload_only: false,
        }
    }

    #[cfg(test)]
    fn new_test_leeching_with_extensions(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<ManagerCommand>,
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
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
            peer_supports_extensions,
            local_extensions: LocalExtensionMap::default(),
            peer_extensions: PeerExtensionMap::default(),
            listen_port,
            peer_supports_fast_extension: false,
            peer_allowed_fast_set: HashSet::new(),
            our_allowed_fast_set: None,
            pending_inbound_requests: Vec::new(),
            peer_has_all: false,
            info_metadata: None,
            upload_only: false,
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

        // Send bitfield / HaveAll / HaveNone
        if self.peer_supports_fast_extension {
            let num_pieces = self.have_bitfield.len() * 8; // approximate
            let all_set = !self.have_bitfield.is_empty()
                && self.have_bitfield.iter().enumerate().all(|(i, &b)| {
                    if i < self.have_bitfield.len() - 1 {
                        b == 0xFF
                    } else {
                        // last byte: all valid bits set
                        let spare = self.have_bitfield.len() * 8 - num_pieces;
                        b == (0xFF << spare)
                    }
                });
            let msg = if all_set && !self.have_bitfield.is_empty() {
                PeerMessage::HaveAll
            } else if self.have_bitfield.is_empty() || self.have_bitfield.iter().all(|&b| b == 0) {
                PeerMessage::HaveNone
            } else {
                PeerMessage::Bitfield { bitfield: self.have_bitfield.clone() }
            };
            if let Err(e) = self.framed.send(msg).await {
                debug!("failed to send bitfield/haveall/havenone to {}: {e}", self.addr);
                self.send_disconnected().await;
                return Ok(());
            }
        } else if !self.have_bitfield.is_empty() {
            // BEP 3: skip if empty (no bitfield means no pieces)
            if let Err(e) = self.framed.send(PeerMessage::Bitfield { bitfield: self.have_bitfield.clone() }).await {
                debug!("failed to send bitfield to {}: {e}", self.addr);
                self.send_disconnected().await;
                return Ok(());
            }
        }

        // BEP 10: send extension handshake immediately after BT handshake/bitfield
        if self.peer_supports_extensions {
            let metadata_size = self.info_metadata.as_ref().map(|m| m.len() as u64);
            let hs = ExtensionHandshake::ours(self.listen_port, &self.local_extensions, metadata_size, self.upload_only);
            let payload = hs.encode();
            if let Err(e) = self.framed.send(PeerMessage::Extended { ext_id: 0, payload }).await {
                debug!("failed to send extension handshake to {}: {e}", self.addr);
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
                            // BEP 6: reject all pending inbound requests not in allowed fast set
                            if self.peer_supports_fast_extension {
                                let to_reject: Vec<_> = self.pending_inbound_requests
                                    .drain(..)
                                    .filter(|&(idx, _, _)| {
                                        !self.our_allowed_fast_set.as_ref()
                                            .map_or(false, |s| s.contains(idx))
                                    })
                                    .collect();
                                for (index, begin, length) in to_reject {
                                    if let Err(e) = self.framed.send(PeerMessage::RejectRequest { index, begin, length }).await {
                                        debug!("failed to send reject to {}: {e}", self.addr);
                                        break;
                                    }
                                }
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
                        Some(ManagerCommand::SendRejectRequest { index, begin, length }) => {
                            if let Err(e) = self.framed.send(PeerMessage::RejectRequest { index, begin, length }).await {
                                debug!("failed to send reject request to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::SendAllowedFast { piece_index }) => {
                            if let Err(e) = self.framed.send(PeerMessage::AllowedFast { piece_index }).await {
                                debug!("failed to send allowed fast to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::SendSuggestPiece { piece_index }) => {
                            if let Err(e) = self.framed.send(PeerMessage::SuggestPiece { piece_index }).await {
                                debug!("failed to send suggest piece to {}: {e}", self.addr);
                                break;
                            }
                        }
                        // BEP 9 ut_metadata commands
                        Some(ManagerCommand::SendMetadataRequest { piece }) => {
                            if let Some(remote_id) = self.peer_extensions.id_for("ut_metadata") {
                                let msg = UtMetadataMessage::Request { piece };
                                if let Err(e) = self.framed.send(PeerMessage::Extended { ext_id: remote_id, payload: msg.encode() }).await {
                                    debug!("failed to send metadata request to {}: {e}", self.addr);
                                    break;
                                }
                            }
                        }
                        Some(ManagerCommand::SendMetadataData { piece, total_size, data }) => {
                            if let Some(remote_id) = self.peer_extensions.id_for("ut_metadata") {
                                let msg = UtMetadataMessage::Data { piece, total_size, data };
                                if let Err(e) = self.framed.send(PeerMessage::Extended { ext_id: remote_id, payload: msg.encode() }).await {
                                    debug!("failed to send metadata data to {}: {e}", self.addr);
                                    break;
                                }
                            }
                        }
                        Some(ManagerCommand::SendMetadataReject { piece }) => {
                            if let Some(remote_id) = self.peer_extensions.id_for("ut_metadata") {
                                let msg = UtMetadataMessage::Reject { piece };
                                if let Err(e) = self.framed.send(PeerMessage::Extended { ext_id: remote_id, payload: msg.encode() }).await {
                                    debug!("failed to send metadata reject to {}: {e}", self.addr);
                                    break;
                                }
                            }
                        }
                        // BEP 11 PEX
                        Some(ManagerCommand::SendPex { message }) => {
                            if let Some(remote_id) = self.peer_extensions.id_for("ut_pex") {
                                if let Err(e) = self.framed.send(PeerMessage::Extended { ext_id: remote_id, payload: message.encode() }).await {
                                    debug!("failed to send PEX to {}: {e}", self.addr);
                                    break;
                                }
                            }
                        }
                        // BEP 52 v2 hash commands
                        Some(ManagerCommand::SendHashRequest { pieces_root, base_layer, index, length, proof_layers }) => {
                            if let Err(e) = self.framed.send(PeerMessage::HashRequest { pieces_root, base_layer, index, length, proof_layers }).await {
                                debug!("failed to send hash request to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::SendHashes { pieces_root, base_layer, index, length, proof_layers, hashes }) => {
                            if let Err(e) = self.framed.send(PeerMessage::Hashes { pieces_root, base_layer, index, length, proof_layers, hashes }).await {
                                debug!("failed to send hashes to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(ManagerCommand::SendHashReject { pieces_root, base_layer, index, length, proof_layers }) => {
                            if let Err(e) = self.framed.send(PeerMessage::HashReject { pieces_root, base_layer, index, length, proof_layers }).await {
                                debug!("failed to send hash reject to {}: {e}", self.addr);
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
                    // BEP 6: send RejectRequest if fast extension enabled,
                    // unless piece is in our allowed fast set
                    if self.peer_supports_fast_extension {
                        let in_allowed_fast = self.our_allowed_fast_set.as_ref()
                            .map_or(false, |s| s.contains(index));
                        if !in_allowed_fast {
                            self.framed.send(PeerMessage::RejectRequest { index, begin, length }).await?;
                            return Ok(());
                        }
                        // Fall through to serve the allowed-fast piece
                    } else {
                        return Ok(());
                    }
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
            PeerMessage::Extended { ext_id, payload } => {
                self.handle_extended(ext_id, &payload).await?;
            }
            PeerMessage::KeepAlive => {}
            // BEP 6 Fast Extension messages
            PeerMessage::HaveAll => {
                if !self.peer_supports_fast_extension {
                    anyhow::bail!("received HaveAll but fast extension not negotiated");
                }
                self.peer_has_all = true;
                let _ = self.event_tx.send(PeerEvent::PeerHaveAll {
                    peer_id: self.peer_id,
                }).await;
            }
            PeerMessage::HaveNone => {
                if !self.peer_supports_fast_extension {
                    anyhow::bail!("received HaveNone but fast extension not negotiated");
                }
                let _ = self.event_tx.send(PeerEvent::PeerHaveNone {
                    peer_id: self.peer_id,
                }).await;
            }
            PeerMessage::SuggestPiece { piece_index } => {
                if !self.peer_supports_fast_extension {
                    anyhow::bail!("received SuggestPiece but fast extension not negotiated");
                }
                let _ = self.event_tx.send(PeerEvent::SuggestPiece {
                    peer_id: self.peer_id,
                    piece_index,
                }).await;
            }
            PeerMessage::RejectRequest { index, begin, length } => {
                if !self.peer_supports_fast_extension {
                    anyhow::bail!("received RejectRequest but fast extension not negotiated");
                }
                let _ = self.event_tx.send(PeerEvent::RequestRejected {
                    peer_id: self.peer_id,
                    index,
                    begin,
                    length,
                }).await;
            }
            PeerMessage::AllowedFast { piece_index } => {
                if !self.peer_supports_fast_extension {
                    anyhow::bail!("received AllowedFast but fast extension not negotiated");
                }
                self.peer_allowed_fast_set.insert(piece_index);
                let _ = self.event_tx.send(PeerEvent::PeerAllowedFast {
                    peer_id: self.peer_id,
                    piece_index,
                }).await;
            }
            PeerMessage::Port { port } => {
                let _ = self.event_tx.send(PeerEvent::DhtPort {
                    peer_id: self.peer_id,
                    port,
                }).await;
            }
            // BEP 52 v2 hash messages — not feature-gated (any peer may send)
            PeerMessage::HashRequest { pieces_root, base_layer, index, length, proof_layers } => {
                let _ = self.event_tx.send(PeerEvent::HashRequestReceived {
                    peer_id: self.peer_id,
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                }).await;
            }
            PeerMessage::Hashes { pieces_root, base_layer, index, length, proof_layers, hashes } => {
                let _ = self.event_tx.send(PeerEvent::HashesReceived {
                    peer_id: self.peer_id,
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                    hashes,
                }).await;
            }
            PeerMessage::HashReject { pieces_root, base_layer, index, length, proof_layers } => {
                let _ = self.event_tx.send(PeerEvent::HashRejectReceived {
                    peer_id: self.peer_id,
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                }).await;
            }
        }
        Ok(())
    }

    async fn handle_extended(&mut self, ext_id: u8, payload: &[u8]) -> Result<()> {
        if ext_id == 0 {
            // Extension handshake
            match ExtensionHandshake::decode(payload) {
                Ok(hs) => {
                    self.peer_extensions.update(&hs);
                    debug!(
                        "extension handshake from {}: v={:?}, extensions={:?}",
                        self.addr, hs.client_version, hs.extensions
                    );
                    let _ = self
                        .event_tx
                        .send(PeerEvent::ExtensionHandshake {
                            peer_id: self.peer_id,
                            extensions: hs.extensions,
                            client_version: hs.client_version,
                            listen_port: hs.listen_port,
                            max_requests: hs.max_requests,
                            your_ip: hs.your_ip,
                            metadata_size: hs.metadata_size,
                            upload_only: hs.upload_only,
                        })
                        .await;
                }
                Err(e) => {
                    warn!("invalid extension handshake from {}: {e}", self.addr);
                }
            }
        } else {
            // Known extension message — look up by our local ID assignment
            match self.local_extensions.name_for(ext_id) {
                Some("ut_metadata") => {
                    self.handle_ut_metadata(payload).await?;
                }
                Some("ut_pex") => {
                    self.handle_ut_pex(payload).await?;
                }
                Some(name) => {
                    debug!(
                        "extension message '{}' (id={}) from {} ({} bytes) — not yet handled",
                        name, ext_id, self.addr, payload.len()
                    );
                }
                None => {
                    debug!(
                        "unknown extension id {} from {} ({} bytes) — ignoring",
                        ext_id, self.addr, payload.len()
                    );
                }
            }
        }
        Ok(())
    }

    /// Handle an incoming BEP 9 ut_metadata message.
    async fn handle_ut_metadata(&mut self, payload: &[u8]) -> Result<()> {
        match UtMetadataMessage::decode(payload) {
            Ok(UtMetadataMessage::Request { piece }) => {
                // If we have metadata, serve it; otherwise reject.
                if let Some(ref metadata) = self.info_metadata {
                    if let Some(data) = crate::protocol::metadata::metadata_piece_data(metadata, piece) {
                        let total_size = metadata.len() as u64;
                        let msg = UtMetadataMessage::Data {
                            piece,
                            total_size,
                            data: data.to_vec(),
                        };
                        if let Some(remote_id) = self.peer_extensions.id_for("ut_metadata") {
                            let _ = self
                                .framed
                                .send(PeerMessage::Extended {
                                    ext_id: remote_id,
                                    payload: msg.encode(),
                                })
                                .await;
                        }
                    } else {
                        // Piece index out of range — reject
                        let msg = UtMetadataMessage::Reject { piece };
                        if let Some(remote_id) = self.peer_extensions.id_for("ut_metadata") {
                            let _ = self
                                .framed
                                .send(PeerMessage::Extended {
                                    ext_id: remote_id,
                                    payload: msg.encode(),
                                })
                                .await;
                        }
                    }
                } else {
                    // We don't have metadata — reject per BEP 9
                    let msg = UtMetadataMessage::Reject { piece };
                    if let Some(remote_id) = self.peer_extensions.id_for("ut_metadata") {
                        let _ = self
                            .framed
                            .send(PeerMessage::Extended {
                                ext_id: remote_id,
                                payload: msg.encode(),
                            })
                            .await;
                    }
                }
                // Also emit event so manager knows about the request
                let _ = self
                    .event_tx
                    .send(PeerEvent::MetadataRequest {
                        peer_id: self.peer_id,
                        piece,
                    })
                    .await;
            }
            Ok(UtMetadataMessage::Data {
                piece,
                total_size,
                data,
            }) => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::MetadataData {
                        peer_id: self.peer_id,
                        piece,
                        total_size,
                        data,
                    })
                    .await;
            }
            Ok(UtMetadataMessage::Reject { piece }) => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::MetadataRejected {
                        peer_id: self.peer_id,
                        piece,
                    })
                    .await;
            }
            Err(e) => {
                debug!(
                    "invalid ut_metadata message from {}: {e}",
                    self.addr
                );
            }
        }
        Ok(())
    }

    /// Handle an incoming BEP 11 ut_pex message.
    async fn handle_ut_pex(&mut self, payload: &[u8]) -> Result<()> {
        match PexMessage::decode(payload) {
            Ok(msg) => {
                let mut added: Vec<(SocketAddr, crate::protocol::pex::PeerFlags)> =
                    msg.added_v4;
                added.extend(msg.added_v6);
                let mut dropped: Vec<SocketAddr> = msg.dropped_v4;
                dropped.extend(msg.dropped_v6);
                let _ = self
                    .event_tx
                    .send(PeerEvent::PexReceived {
                        peer_id: self.peer_id,
                        added,
                        dropped,
                    })
                    .await;
            }
            Err(e) => {
                debug!("invalid ut_pex message from {}: {e}", self.addr);
            }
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

    // -- Extension tests --

    fn make_seeding_peer_with_extensions(
        have_bitfield: Vec<u8>,
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
    ) -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<ManagerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let peer = PeerConnection::new_test_seeding_with_extensions(
            test_peer_id(),
            test_addr(),
            local,
            have_bitfield,
            event_tx,
            cmd_rx,
            peer_supports_extensions,
            listen_port,
        );
        (peer, remote, event_rx, cmd_tx)
    }

    #[tokio::test]
    async fn extension_handshake_sent_when_supported() {
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_extensions(Vec::new(), true, Some(6881));
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // First message should be Extended{ext_id=0} (no bitfield since empty)
        let msg = remote_framed.next().await.unwrap().unwrap();
        match msg {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(ext_id, 0);
                let hs = ExtensionHandshake::decode(&payload).unwrap();
                assert_eq!(hs.client_version.as_deref(), Some("btdefrag 0.1.0"));
                assert_eq!(hs.listen_port, Some(6881));
            }
            other => panic!("expected Extended, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn extension_handshake_not_sent_when_unsupported() {
        let (peer, remote, mut event_rx, cmd_tx) =
            make_seeding_peer_with_extensions(Vec::new(), false, None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // No bitfield (empty), no extension handshake — send shutdown to end the loop
        cmd_tx.send(ManagerCommand::Shutdown).await.unwrap();

        // Should not receive any Extended message before disconnect
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Try to read — should get None (connection closed) without any Extended
        match tokio::time::timeout(Duration::from_millis(100), remote_framed.next()).await {
            Ok(Some(Ok(PeerMessage::Extended { .. }))) => {
                panic!("should not send extension handshake when unsupported")
            }
            _ => {} // Expected: either None or timeout
        }

        let _ = handle.await;
    }

    #[tokio::test]
    async fn extension_handshake_event_emitted() {
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_extensions(Vec::new(), true, None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake first
        let _ = remote_framed.next().await;

        // Now send an extension handshake from the "remote" peer
        let mut m = std::collections::HashMap::new();
        m.insert("ut_pex".to_string(), 2u8);
        let remote_hs = ExtensionHandshake {
            extensions: m,
            listen_port: Some(9999),
            client_version: Some("TestPeer 2.0".to_string()),
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: Some(100),
            metadata_size: None,
            upload_only: None,
        };
        let payload = remote_hs.encode();
        remote_framed
            .send(PeerMessage::Extended { ext_id: 0, payload })
            .await
            .unwrap();

        // Should receive ExtensionHandshake event
        match event_rx.recv().await.unwrap() {
            PeerEvent::ExtensionHandshake {
                peer_id,
                extensions,
                client_version,
                listen_port,
                max_requests,
                ..
            } => {
                assert_eq!(peer_id, test_peer_id());
                assert_eq!(extensions.get("ut_pex"), Some(&2));
                assert_eq!(client_version.as_deref(), Some("TestPeer 2.0"));
                assert_eq!(listen_port, Some(9999));
                assert_eq!(max_requests, Some(100));
            }
            other => panic!("expected ExtensionHandshake, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn unknown_ext_id_does_not_disconnect() {
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_extensions(Vec::new(), true, None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake
        let _ = remote_framed.next().await;

        // Send an Extended message with unknown ext_id=99
        remote_framed
            .send(PeerMessage::Extended {
                ext_id: 99,
                payload: vec![0xDE, 0xAD],
            })
            .await
            .unwrap();

        // Peer should still be alive — send Interested and check for event
        remote_framed
            .send(PeerMessage::Interested)
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::Interested { peer_id } => assert_eq!(peer_id, test_peer_id()),
            other => panic!("expected Interested, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn subsequent_handshake_updates_map() {
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_extensions(Vec::new(), true, None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // Our extension handshake

        // First remote handshake: ut_metadata=1
        let hs1 = ExtensionHandshake {
            extensions: [("ut_metadata".to_string(), 1u8)].into_iter().collect(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        remote_framed
            .send(PeerMessage::Extended { ext_id: 0, payload: hs1.encode() })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::ExtensionHandshake { extensions, .. } => {
                assert_eq!(extensions.get("ut_metadata"), Some(&1));
            }
            other => panic!("expected ExtensionHandshake, got {:?}", other),
        }

        // Second remote handshake: adds ut_pex=2
        let hs2 = ExtensionHandshake {
            extensions: [("ut_pex".to_string(), 2u8)].into_iter().collect(),
            listen_port: None,
            client_version: Some("Updated 3.0".to_string()),
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        remote_framed
            .send(PeerMessage::Extended { ext_id: 0, payload: hs2.encode() })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::ExtensionHandshake {
                extensions,
                client_version,
                ..
            } => {
                // This event contains the *new* handshake's extensions only
                assert_eq!(extensions.get("ut_pex"), Some(&2));
                assert_eq!(client_version.as_deref(), Some("Updated 3.0"));
            }
            other => panic!("expected ExtensionHandshake, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    // -- BEP 6 Fast Extension tests --

    fn make_seeding_peer_with_fast_extension(
        have_bitfield: Vec<u8>,
        our_allowed_fast_set: Option<AllowedFastSet>,
    ) -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<ManagerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let mut peer = PeerConnection::new_test_seeding(
            test_peer_id(),
            test_addr(),
            local,
            have_bitfield,
            event_tx,
            cmd_rx,
        );
        peer.peer_supports_fast_extension = true;
        peer.our_allowed_fast_set = our_allowed_fast_set;
        (peer, remote, event_rx, cmd_tx)
    }

    fn make_leeching_peer_with_fast_extension() -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<ManagerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let mut peer = PeerConnection::new_test_leeching(
            test_peer_id(),
            test_addr(),
            local,
            event_tx,
            cmd_rx,
        );
        peer.peer_supports_fast_extension = true;
        (peer, remote, event_rx, cmd_tx)
    }

    /// Make a peer WITHOUT fast extension support (for negative tests)
    fn make_leeching_peer_no_fast_extension() -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<ManagerCommand>,
    ) {
        make_leeching_peer()
    }

    #[tokio::test]
    async fn haveall_sent_when_seeding_with_fast_extension() {
        let bf = make_complete_bitfield(8);
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_fast_extension(bf, None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        let msg = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(msg, PeerMessage::HaveAll);

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn havenone_sent_when_leeching_with_fast_extension() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        let msg = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(msg, PeerMessage::HaveNone);

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn bitfield_still_sent_when_partial_with_fast_extension() {
        let bf = make_bitfield(8, &[0, 3]);
        let expected_bf = bf.clone();
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_fast_extension(bf, None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        let msg = remote_framed.next().await.unwrap().unwrap();
        match msg {
            PeerMessage::Bitfield { bitfield } => assert_eq!(bitfield, expected_bf),
            other => panic!("expected Bitfield, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn haveall_received_emits_event() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone

        remote_framed.send(PeerMessage::HaveAll).await.unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::PeerHaveAll { peer_id } => assert_eq!(peer_id, test_peer_id()),
            other => panic!("expected PeerHaveAll, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn havenone_received_emits_event() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone

        remote_framed.send(PeerMessage::HaveNone).await.unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::PeerHaveNone { peer_id } => assert_eq!(peer_id, test_peer_id()),
            other => panic!("expected PeerHaveNone, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn haveall_without_fast_extension_closes_connection() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_no_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed.send(PeerMessage::HaveAll).await.unwrap();

        // Should get Disconnected (connection closed due to error)
        match event_rx.recv().await.unwrap() {
            PeerEvent::Disconnected { .. } => {}
            other => panic!("expected Disconnected, got {:?}", other),
        }

        let _ = handle.await;
    }

    #[tokio::test]
    async fn havenone_without_fast_extension_closes_connection() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_no_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed.send(PeerMessage::HaveNone).await.unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::Disconnected { .. } => {}
            other => panic!("expected Disconnected, got {:?}", other),
        }

        let _ = handle.await;
    }

    #[tokio::test]
    async fn suggest_piece_without_fast_extension_closes_connection() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_no_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed
            .send(PeerMessage::SuggestPiece { piece_index: 0 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::Disconnected { .. } => {}
            other => panic!("expected Disconnected, got {:?}", other),
        }

        let _ = handle.await;
    }

    #[tokio::test]
    async fn reject_request_without_fast_extension_closes_connection() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_no_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed
            .send(PeerMessage::RejectRequest { index: 0, begin: 0, length: 1024 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::Disconnected { .. } => {}
            other => panic!("expected Disconnected, got {:?}", other),
        }

        let _ = handle.await;
    }

    #[tokio::test]
    async fn allowed_fast_without_fast_extension_closes_connection() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_no_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed
            .send(PeerMessage::AllowedFast { piece_index: 0 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::Disconnected { .. } => {}
            other => panic!("expected Disconnected, got {:?}", other),
        }

        let _ = handle.await;
    }

    #[tokio::test]
    async fn request_while_choking_sends_reject_with_fast_extension() {
        let bf = make_bitfield(8, &[0]);
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_fast_extension(bf, None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // Bitfield

        // Send request while peer is choking (default)
        remote_framed
            .send(PeerMessage::Request { index: 0, begin: 0, length: 1024 })
            .await
            .unwrap();

        // Should receive RejectRequest
        let msg = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(
            msg,
            PeerMessage::RejectRequest { index: 0, begin: 0, length: 1024 }
        );

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn request_for_allowed_fast_piece_served_while_choking() {
        // Piece 0 is in allowed fast set, but we have no layout/reader in test,
        // so we can't actually serve data. Instead verify the request doesn't get rejected.
        let bf = make_bitfield(8, &[0]);
        let allowed = AllowedFastSet::from_pieces(vec![0]);
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_fast_extension(bf, Some(allowed));
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // Bitfield

        // Request for allowed-fast piece while choking
        remote_framed
            .send(PeerMessage::Request { index: 0, begin: 0, length: 1024 })
            .await
            .unwrap();

        // Give time to process — should NOT receive a RejectRequest
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Send an Interested to confirm connection is still alive
        remote_framed.send(PeerMessage::Interested).await.unwrap();
        match event_rx.recv().await.unwrap() {
            PeerEvent::Interested { .. } => {}
            other => panic!("expected Interested (conn alive), got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn choke_command_rejects_pending_non_allowed_fast_requests() {
        let bf = make_bitfield(16, &[0, 1, 2, 3]);
        let allowed = AllowedFastSet::from_pieces(vec![0]); // Only piece 0 allowed fast
        let (mut peer, remote, mut event_rx, cmd_tx) =
            make_seeding_peer_with_fast_extension(bf, Some(allowed));

        // Pre-unchoke so requests are accepted, then add pending requests
        peer.am_choking = false;
        // Simulate pending inbound requests
        peer.pending_inbound_requests.push((1, 0, 1024)); // not in allowed fast
        peer.pending_inbound_requests.push((0, 0, 1024)); // in allowed fast
        peer.pending_inbound_requests.push((2, 0, 1024)); // not in allowed fast

        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // Bitfield

        // Send Choke command
        cmd_tx.send(ManagerCommand::Choke).await.unwrap();

        // Should receive: Choke message, then RejectRequests for pieces 1 and 2 (not 0)
        let msg1 = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(msg1, PeerMessage::Choke);

        let mut rejects = Vec::new();
        // Read the two reject messages
        let msg2 = remote_framed.next().await.unwrap().unwrap();
        rejects.push(msg2);
        let msg3 = remote_framed.next().await.unwrap().unwrap();
        rejects.push(msg3);

        assert!(rejects.contains(&PeerMessage::RejectRequest { index: 1, begin: 0, length: 1024 }));
        assert!(rejects.contains(&PeerMessage::RejectRequest { index: 2, begin: 0, length: 1024 }));
        // Piece 0 (allowed fast) should NOT be rejected
        assert!(!rejects.contains(&PeerMessage::RejectRequest { index: 0, begin: 0, length: 1024 }));

        drop(cmd_tx);
        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn suggest_piece_event_emitted() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone

        remote_framed
            .send(PeerMessage::SuggestPiece { piece_index: 42 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::SuggestPiece { peer_id, piece_index } => {
                assert_eq!(peer_id, test_peer_id());
                assert_eq!(piece_index, 42);
            }
            other => panic!("expected SuggestPiece, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn reject_request_event_emitted() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone

        remote_framed
            .send(PeerMessage::RejectRequest { index: 5, begin: 0, length: 16384 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::RequestRejected { peer_id, index, begin, length } => {
                assert_eq!(peer_id, test_peer_id());
                assert_eq!(index, 5);
                assert_eq!(begin, 0);
                assert_eq!(length, 16384);
            }
            other => panic!("expected RequestRejected, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn allowed_fast_pieces_tracked_from_peer() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone

        remote_framed
            .send(PeerMessage::AllowedFast { piece_index: 10 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::PeerAllowedFast { peer_id, piece_index } => {
                assert_eq!(peer_id, test_peer_id());
                assert_eq!(piece_index, 10);
            }
            other => panic!("expected PeerAllowedFast, got {:?}", other),
        }

        // Send a second AllowedFast
        remote_framed
            .send(PeerMessage::AllowedFast { piece_index: 20 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::PeerAllowedFast { piece_index, .. } => {
                assert_eq!(piece_index, 20);
            }
            other => panic!("expected PeerAllowedFast, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    // -- BEP 9 ut_metadata tests --

    /// Build a seeding peer with extension support and an info_metadata blob.
    fn make_seeding_peer_with_metadata(
        info_metadata: Option<Arc<Vec<u8>>>,
    ) -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<ManagerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let mut peer = PeerConnection::new_test_seeding_with_extensions(
            test_peer_id(),
            test_addr(),
            local,
            Vec::new(),
            event_tx,
            cmd_rx,
            true,
            Some(6881),
        );
        peer.info_metadata = info_metadata;
        (peer, remote, event_rx, cmd_tx)
    }

    /// Send an extension handshake from remote that advertises ut_metadata.
    /// Returns the ext_id the remote assigned for ut_metadata (so we can decode responses).
    async fn send_remote_extension_handshake(
        remote_framed: &mut Framed<DuplexStream, PeerCodec>,
    ) {
        let mut m = std::collections::HashMap::new();
        m.insert("ut_metadata".to_string(), 3u8); // remote assigns id=3
        let hs = ExtensionHandshake {
            extensions: m,
            listen_port: None,
            client_version: Some("TestPeer".to_string()),
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        remote_framed
            .send(PeerMessage::Extended { ext_id: 0, payload: hs.encode() })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ut_metadata_seeding_peer_serves_single_piece() {
        let metadata = vec![0xAB; 500];
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_metadata(Some(Arc::new(metadata.clone())));
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake — should advertise metadata_size
        let msg = remote_framed.next().await.unwrap().unwrap();
        match &msg {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(*ext_id, 0);
                let hs = ExtensionHandshake::decode(payload).unwrap();
                assert_eq!(hs.metadata_size, Some(500));
                // ut_metadata should be in the m dict
                assert!(hs.extensions.contains_key("ut_metadata"));
            }
            other => panic!("expected Extended handshake, got {:?}", other),
        }

        // Send remote extension handshake advertising ut_metadata
        send_remote_extension_handshake(&mut remote_framed).await;

        // Wait for extension handshake event
        match event_rx.recv().await.unwrap() {
            PeerEvent::ExtensionHandshake { .. } => {}
            other => panic!("expected ExtensionHandshake event, got {:?}", other),
        }

        // Send metadata request for piece 0
        // Our local ut_metadata ID is 1 (from LocalExtensionMap::default())
        let request = crate::protocol::metadata::UtMetadataMessage::Request { piece: 0 };
        remote_framed
            .send(PeerMessage::Extended { ext_id: 1, payload: request.encode() })
            .await
            .unwrap();

        // Should receive Data response on remote's ut_metadata ID (3)
        let resp = remote_framed.next().await.unwrap().unwrap();
        match resp {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(ext_id, 3); // remote's ut_metadata ID
                let msg = crate::protocol::metadata::UtMetadataMessage::decode(&payload).unwrap();
                match msg {
                    crate::protocol::metadata::UtMetadataMessage::Data { piece, total_size, data } => {
                        assert_eq!(piece, 0);
                        assert_eq!(total_size, 500);
                        assert_eq!(data, metadata);
                    }
                    other => panic!("expected Data, got {:?}", other),
                }
            }
            other => panic!("expected Extended, got {:?}", other),
        }

        // Should also get MetadataRequest event
        match event_rx.recv().await.unwrap() {
            PeerEvent::MetadataRequest { piece, .. } => assert_eq!(piece, 0),
            other => panic!("expected MetadataRequest event, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn ut_metadata_rejects_when_no_metadata() {
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_metadata(None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake — should NOT have metadata_size
        let msg = remote_framed.next().await.unwrap().unwrap();
        match &msg {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(*ext_id, 0);
                let hs = ExtensionHandshake::decode(payload).unwrap();
                assert_eq!(hs.metadata_size, None);
            }
            other => panic!("expected Extended handshake, got {:?}", other),
        }

        // Send remote extension handshake
        send_remote_extension_handshake(&mut remote_framed).await;
        match event_rx.recv().await.unwrap() {
            PeerEvent::ExtensionHandshake { .. } => {}
            other => panic!("expected ExtensionHandshake event, got {:?}", other),
        }

        // Request metadata piece 0 — should get Reject
        let request = crate::protocol::metadata::UtMetadataMessage::Request { piece: 0 };
        remote_framed
            .send(PeerMessage::Extended { ext_id: 1, payload: request.encode() })
            .await
            .unwrap();

        let resp = remote_framed.next().await.unwrap().unwrap();
        match resp {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(ext_id, 3);
                let msg = crate::protocol::metadata::UtMetadataMessage::decode(&payload).unwrap();
                assert!(matches!(msg, crate::protocol::metadata::UtMetadataMessage::Reject { piece: 0 }));
            }
            other => panic!("expected Extended Reject, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn ut_metadata_multi_piece_serving() {
        use crate::protocol::metadata::METADATA_PIECE_SIZE;

        // Create metadata that spans 2.5 pieces
        let total_size = METADATA_PIECE_SIZE * 2 + 100;
        let metadata: Vec<u8> = (0..total_size).map(|i| (i % 256) as u8).collect();
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_metadata(Some(Arc::new(metadata.clone())));
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our handshake
        let _ = remote_framed.next().await;

        // Send remote extension handshake
        send_remote_extension_handshake(&mut remote_framed).await;
        match event_rx.recv().await.unwrap() {
            PeerEvent::ExtensionHandshake { .. } => {}
            other => panic!("expected ExtensionHandshake event, got {:?}", other),
        }

        // Request all 3 pieces and verify correct slicing
        for piece_idx in 0u32..3 {
            let request = crate::protocol::metadata::UtMetadataMessage::Request { piece: piece_idx };
            remote_framed
                .send(PeerMessage::Extended { ext_id: 1, payload: request.encode() })
                .await
                .unwrap();

            let resp = remote_framed.next().await.unwrap().unwrap();
            match resp {
                PeerMessage::Extended { ext_id, payload } => {
                    assert_eq!(ext_id, 3);
                    let msg = crate::protocol::metadata::UtMetadataMessage::decode(&payload).unwrap();
                    match msg {
                        crate::protocol::metadata::UtMetadataMessage::Data { piece, total_size: ts, data } => {
                            assert_eq!(piece, piece_idx);
                            assert_eq!(ts, total_size as u64);
                            let start = piece_idx as usize * METADATA_PIECE_SIZE;
                            let end = std::cmp::min(start + METADATA_PIECE_SIZE, total_size);
                            assert_eq!(data, &metadata[start..end]);
                        }
                        other => panic!("expected Data for piece {}, got {:?}", piece_idx, other),
                    }
                }
                other => panic!("expected Extended for piece {}, got {:?}", piece_idx, other),
            }

            // Consume the MetadataRequest event
            match event_rx.recv().await.unwrap() {
                PeerEvent::MetadataRequest { piece, .. } => assert_eq!(piece, piece_idx),
                other => panic!("expected MetadataRequest event, got {:?}", other),
            }
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn ut_metadata_data_and_reject_events_emitted() {
        // Test that receiving metadata Data and Reject from remote emits the right events
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_metadata(None);
        let mut remote_framed = Framed::new(remote, PeerCodec);
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake
        let _ = remote_framed.next().await;

        // Send remote extension handshake
        send_remote_extension_handshake(&mut remote_framed).await;
        match event_rx.recv().await.unwrap() {
            PeerEvent::ExtensionHandshake { .. } => {}
            other => panic!("expected ExtensionHandshake event, got {:?}", other),
        }

        // Remote sends us a metadata Data message (simulating us as a leecher receiving data)
        let data_msg = crate::protocol::metadata::UtMetadataMessage::Data {
            piece: 0,
            total_size: 5000,
            data: vec![0xDE; 100],
        };
        remote_framed
            .send(PeerMessage::Extended { ext_id: 1, payload: data_msg.encode() })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::MetadataData { piece, total_size, data, .. } => {
                assert_eq!(piece, 0);
                assert_eq!(total_size, 5000);
                assert_eq!(data, vec![0xDE; 100]);
            }
            other => panic!("expected MetadataData event, got {:?}", other),
        }

        // Remote sends us a metadata Reject
        let reject_msg = crate::protocol::metadata::UtMetadataMessage::Reject { piece: 2 };
        remote_framed
            .send(PeerMessage::Extended { ext_id: 1, payload: reject_msg.encode() })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::MetadataRejected { piece, .. } => {
                assert_eq!(piece, 2);
            }
            other => panic!("expected MetadataRejected event, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }
}
