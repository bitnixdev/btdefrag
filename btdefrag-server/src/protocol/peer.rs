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

use crate::bep::bep_0003::bitfield::Bitfield;
use crate::bep::bep_0003::messages::{PeerCodec, PeerMessage};
#[cfg(test)]
use crate::bep::bep_0004::Capabilities;
use crate::bep::bep_0004::PeerProtocol;
use crate::bep::bep_0006::{AllowedFastSet, FastExtension};
use crate::bep::bep_0009::{MetadataSource, UtMetadataMessage};
use crate::bep::bep_0010::{ExtensionMessage, LocalExtensionMap, PeerExtensionMap};
use crate::bep::bep_0011::{PexContacts, PexMessage, PexSession};
use crate::bep::bep_0016::Offers;
use crate::bep::bep_0021::SeedStatus;
use crate::bep::bep_0030::{HashPiece, MerkleTorrent};
use crate::bep::bep_0052::hashes::{HashRequest, HashResponse};
use crate::bep::bep_0054::DontHave;
use crate::bep::bep_0055::{Holepunch, UT_HOLEPUNCH_ID};
use crate::storage::layout::TorrentLayout;
use crate::swarm::network::SwarmNetwork;
use crate::swarm::seeding::SeedView;

use crate::bep::bep_0003::piece::BLOCK_SIZE as MAX_BLOCK_SIZE;
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(120);

/// Events sent from a peer connection to the swarm.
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
        index: u32,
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
    PeerDontHave {
        peer_id: [u8; 20],
        withdrawal: DontHave,
    },
    PeerChoked {
        peer_id: [u8; 20],
    },
    PeerUnchoked {
        peer_id: [u8; 20],
    },
    ExtensionHandshake {
        peer_id: [u8; 20],
        negotiated: Arc<PeerExtensionMap>,
    },
    Holepunch {
        peer_id: [u8; 20],
        message: Holepunch,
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
        message: PexMessage,
    },
    // BEP 52 v2 hash messages
    HashRequestReceived {
        peer_id: [u8; 20],
        request: HashRequest,
    },
    HashesReceived {
        peer_id: [u8; 20],
        request: HashRequest,
        hashes: Vec<u8>,
    },
    HashRejectReceived {
        peer_id: [u8; 20],
        request: HashRequest,
    },
}

/// Commands sent from the swarm to a peer connection.
#[derive(Debug)]
pub enum PeerCommand {
    Choke,
    Unchoke,
    Shutdown,
    // Leeching commands
    SendInterested,
    SendNotInterested,
    RequestBlock { index: u32, begin: u32, length: u32 },
    CancelBlock { index: u32, begin: u32, length: u32 },
    // BEP 6 Fast Extension commands
    SendSuggestPiece { piece_index: u32 },
    // BEP 9 ut_metadata commands
    SendMetadataRequest { piece: u32 },
    SendMetadataReject { piece: u32 },
    SendHolepunch(Holepunch),
    // BEP 11 PEX commands
    SendPex { contacts: Arc<PexContacts> },
    // BEP 52 v2 hash commands
    SendHashRequest(HashRequest),
    SendHashResponse(HashResponse),
}

/// Per-peer connection state machine for seeding.
pub struct PeerConnection<S = TcpStream> {
    peer_id: [u8; 20],
    addr: SocketAddr,
    am_choking: bool,
    peer_choking: bool,
    am_interested: bool,
    status: SeedStatus,
    framed: Framed<S, PeerCodec>,
    layout: Option<Arc<TorrentLayout>>,
    offers: Offers,
    seed_updates: Option<tokio::sync::watch::Receiver<Arc<SeedView>>>,
    have_bitfield: Bitfield,
    event_tx: mpsc::Sender<PeerEvent>,
    cmd_rx: mpsc::Receiver<PeerCommand>,
    dht_port: Option<PeerMessage>,
    peer_extensions: Option<Arc<PeerExtensionMap>>,
    merkle: Option<MerkleTorrent>,
    upload: Option<crate::storage::layout::upload::Upload>,
    pex: PexSession,
    listen_port: Option<u16>,
    // BEP 6 Fast Extension
    fast: FastExtension,
    // BEP 9 ut_metadata
    /// Complete info dictionary bytes for serving metadata requests.
    /// When set, we advertise metadata_size in the extension handshake.
    info_metadata: MetadataSource,
}

impl<S: AsyncRead + AsyncWrite + Unpin> PeerConnection<S> {
    pub fn new(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        layout: Arc<TorrentLayout>,
        have_bitfield: Bitfield,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<PeerCommand>,
        negotiated: PeerProtocol,
        network: &SwarmNetwork,
        listen_port: Option<u16>,
        info_metadata: MetadataSource,
        status: SeedStatus,
    ) -> Self {
        let piece_count = layout.total_pieces;
        Self {
            layout: Some(layout),
            upload: network.upload_for(negotiated),
            have_bitfield,
            info_metadata,
            status,
            ..Self::new_leeching(
                peer_id,
                addr,
                stream,
                event_tx,
                cmd_rx,
                negotiated,
                network,
                listen_port,
                piece_count,
            )
        }
    }

    pub fn new_leeching(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<PeerCommand>,
        negotiated: PeerProtocol,
        network: &SwarmNetwork,
        listen_port: Option<u16>,
        piece_count: u32,
    ) -> Self {
        Self {
            dht_port: network.port_message(negotiated, addr),
            peer_extensions: negotiated.extensions().then(|| {
                let local = LocalExtensionMap::default();
                let local = if let Some(tree) = network.piece_protocol() {
                    tree.offer(local)
                } else {
                    local
                };
                let local = if !network.allows_exchange() {
                    local.tracker_only()
                } else if network.supports_utp() {
                    local
                        .with::<Holepunch>(UT_HOLEPUNCH_ID)
                        .expect("distinct holepunch ID")
                } else {
                    local
                };
                Arc::new(network.extensions(local))
            }),
            merkle: network.piece_protocol(),
            fast: negotiated.into(),
            listen_port,
            ..Self::connected(peer_id, addr, stream, event_tx, cmd_rx, piece_count)
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> PeerConnection<S> {
    fn connected(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<PeerCommand>,
        piece_count: u32,
    ) -> Self {
        Self {
            peer_id,
            addr,
            am_choking: true,
            peer_choking: true,
            am_interested: false,
            status: SeedStatus::Downloading,
            framed: Framed::new(stream, PeerCodec::for_pieces(piece_count)),
            layout: None,
            seed_updates: None,
            offers: Offers::default(),
            have_bitfield: Bitfield::default(),
            event_tx,
            cmd_rx,
            dht_port: None,
            peer_extensions: None,
            merkle: None,
            upload: None,
            pex: PexSession::default(),
            listen_port: None,
            fast: FastExtension::default(),
            info_metadata: MetadataSource::default(),
        }
    }

    #[cfg(test)]
    fn new_test_seeding(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        have_bitfield: Bitfield,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<PeerCommand>,
    ) -> Self {
        Self {
            status: SeedStatus::from_bitfield(&have_bitfield),
            have_bitfield,
            ..Self::connected(peer_id, addr, stream, event_tx, cmd_rx, 0)
        }
    }

    #[cfg(test)]
    fn new_test_seeding_with_extensions(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        have_bitfield: Bitfield,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<PeerCommand>,
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
    ) -> Self {
        Self {
            peer_extensions: peer_supports_extensions.then(Arc::default),
            listen_port,
            ..Self::new_test_seeding(peer_id, addr, stream, have_bitfield, event_tx, cmd_rx)
        }
    }

    #[cfg(test)]
    fn new_test_leeching_with_extensions(
        peer_id: [u8; 20],
        addr: SocketAddr,
        stream: S,
        event_tx: mpsc::Sender<PeerEvent>,
        cmd_rx: mpsc::Receiver<PeerCommand>,
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
    ) -> Self {
        Self {
            peer_extensions: peer_supports_extensions.then(Arc::default),
            listen_port,
            ..Self::connected(peer_id, addr, stream, event_tx, cmd_rx, 0)
        }
    }

    pub fn distributing(self, offers: Offers, grants: AllowedFastSet) -> Self {
        let peer = self.offering(offers.grants(grants));
        Self { offers, ..peer }
    }

    pub(crate) fn watching(self, updates: tokio::sync::watch::Receiver<Arc<SeedView>>) -> Self {
        Self {
            seed_updates: Some(updates),
            ..self
        }
    }

    /// All uploads finish inline. Each later request sees this new layout, or
    /// the connection closes if its peer cannot receive a loss notification.
    pub(crate) async fn refresh_seed(
        &mut self,
        layout: Arc<TorrentLayout>,
        available: &Bitfield,
        status: SeedStatus,
    ) -> Result<()> {
        for withdrawal in self.offers.withdrawals(&self.have_bitfield, available) {
            let frame = self
                .peer_extensions
                .as_ref()
                .and_then(|map| map.frame(&withdrawal))
                .ok_or_else(|| anyhow::anyhow!("peer cannot resynchronize after losing a piece"))?;
            self.framed.send(frame).await?;
        }
        // Rejoin as a normal partial seed. Revealing every remaining piece
        // would contradict the previously advertised selective inventory.
        anyhow::ensure!(
            !self.offers.retire_on_loss(available, layout.total_pieces),
            "initial distribution stopped after piece loss"
        );
        for added in available.withdrawals(&self.have_bitfield) {
            self.framed
                .send(PeerMessage::Have {
                    piece_index: added.into(),
                })
                .await?;
        }
        if self.status != status && self.peer_extensions.is_some() {
            self.framed.send(status.into()).await?;
        }
        self.layout = Some(layout);
        self.have_bitfield = available.clone();
        self.status = status;
        Ok(())
    }

    pub fn offering(self, grants: AllowedFastSet) -> Self {
        Self {
            fast: self.fast.offering(grants),
            ..self
        }
    }

    /// Run the peer connection loop. Returns when the connection is closed.
    pub async fn run(mut self) -> Result<()> {
        debug!(
            "connected to {} ({})",
            self.addr,
            crate::bep::bep_0020::PeerId::from(self.peer_id)
        );
        let _ = self
            .event_tx
            .send(PeerEvent::Connected {
                peer_id: self.peer_id,
                addr: self.addr,
            })
            .await;

        if let Some(initial) = self.offers.initial(&self.fast, &self.have_bitfield)
            && self.framed.send(initial).await.is_err()
        {
            self.send_disconnected().await;
            return Ok(());
        }

        // BEP 10: send extension handshake immediately after BT handshake/bitfield
        if let Some(extensions) = &self.peer_extensions {
            let offer = extensions.offer(
                self.addr.ip(),
                self.listen_port,
                self.info_metadata.size(),
                self.status.upload_only(),
            );
            if let Err(e) = self.framed.send(offer).await {
                debug!("failed to send extension handshake to {}: {e}", self.addr);
                self.send_disconnected().await;
                return Ok(());
            }
        }

        if let Some(port) = self.dht_port.clone() {
            if self.framed.send(port).await.is_err() {
                self.send_disconnected().await;
                return Ok(());
            }
        }

        for grant in self.fast.grants() {
            if self.framed.send(grant).await.is_err() {
                self.send_disconnected().await;
                return Ok(());
            }
        }

        let mut keepalive = interval(KEEPALIVE_INTERVAL);
        keepalive.tick().await; // consume first immediate tick

        loop {
            tokio::select! {
                change=async {
                    let Some(rx)=&mut self.seed_updates else {return std::future::pending().await;};
                    rx.changed().await.ok().map(|()|rx.borrow_and_update().clone())
                } => {
                    let Some(view)=change else {break;};
                    if let Err(e)=view.apply(&mut self).await {
                        debug!("seed availability changed for {}: {e}",self.addr);
                        break;
                    }
                }
                Ok(piece) = self.offers.next() => {
                    if let Some(old)=self.offers.retract_before(piece){
                        let Some(frame)=self.peer_extensions.as_ref().and_then(|map|map.frame(&old)) else {break;};
                        if self.framed.send(frame).await.is_err(){break;}
                    }
                    if self.seed_updates.as_ref().is_none_or(|rx| rx.borrow().serves(piece))
                        && let Some(have) = self.offers.reveal(piece)
                        && self.framed.send(have).await.is_err()
                    {
                        break;
                    }
                }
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
                        Some(PeerCommand::Choke) => {
                            self.am_choking = true;
                            if let Err(e) = self.framed.send(PeerMessage::Choke).await {
                                debug!("failed to send choke to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::Unchoke) => {
                            self.am_choking = false;
                            if let Err(e) = self.framed.send(PeerMessage::Unchoke).await {
                                debug!("failed to send unchoke to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::SendInterested) => {
                            self.am_interested = true;
                            if let Err(e) = self.framed.send(PeerMessage::Interested).await {
                                debug!("failed to send interested to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::SendNotInterested) => {
                            self.am_interested = false;
                            if let Err(e) = self.framed.send(PeerMessage::NotInterested).await {
                                debug!("failed to send not-interested to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::RequestBlock { index, begin, length }) => {
                            if let Err(e) = self.send_download(PeerMessage::Request { index, begin, length }).await {
                                debug!("failed to send request to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::CancelBlock { index, begin, length }) => {
                            if let Err(e) = self.send_download(PeerMessage::Cancel { index, begin, length }).await {
                                debug!("failed to send cancel to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::SendSuggestPiece { piece_index }) => {
                            if let Some(hint) = self.fast.suggestion(piece_index)
                                && self.framed.send(hint).await.is_err() {
                                break;
                            }
                        }
                        // BEP 9 ut_metadata commands
                        Some(PeerCommand::SendMetadataRequest { piece }) => {
                            if let Err(e) = self.send_extension(&UtMetadataMessage::Request { piece }).await {
                                debug!("failed to send metadata request to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::SendMetadataReject { piece }) => {
                            if let Err(e) = self.send_extension(&UtMetadataMessage::Reject { piece }).await {
                                debug!("failed to send metadata reject to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::SendHolepunch(message)) => {
                            if self.send_extension(&message).await.is_err() {
                                break;
                            }
                        }
                        // BEP 11 PEX
                        Some(PeerCommand::SendPex { contacts }) => {
                            if self.peer_extensions.as_ref().is_some_and(|m| m.supports::<PexMessage>())
                                && let Some(message) = self.pex.diff(self.peer_id, &contacts, tokio::time::Instant::now())
                            {
                                if let Err(e) = self.send_extension(&message).await {
                                    debug!("failed to send PEX to {}: {e}", self.addr);
                                    break;
                                }
                                self.pex.sent(message, tokio::time::Instant::now());
                            }
                        }
                        // BEP 52 v2 hash commands
                        Some(PeerCommand::SendHashRequest(request)) => {
                            if let Err(e) = self.framed.send(PeerMessage::HashRequest(request)).await {
                                debug!("failed to send hash request to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::SendHashResponse(response)) => {
                            if let Err(e) = self.framed.send(PeerMessage::from(response)).await {
                                debug!("failed to send hash response to {}: {e}", self.addr);
                                break;
                            }
                        }
                        Some(PeerCommand::Shutdown) | None => {
                            // A final detach publishes its empty view before stopping.
                            let latest=self.seed_updates.as_ref().map(|rx|rx.borrow().clone());
                            if let Some(view)=latest {let _ = view.apply(&mut self).await;}
                            let _ = self.framed.close().await;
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

    async fn send_download(&mut self, message: PeerMessage) -> Result<()> {
        self.fast = std::mem::take(&mut self.fast).sent(&message)?;
        self.framed.send(message).await?;
        Ok(())
    }

    /// The read, withdrawal and any FAST reply are serialized by this actor.
    /// A retiring connection still owes the request it already accepted.
    async fn serve_block(&mut self, index: u32, begin: u32, length: u32) -> Result<()> {
        let rejection = self.fast.reject(index, begin, length);
        let result = loop {
            // Both the socket and the watch may have been ready at dispatch.
            if let Some(rx) = &mut self.seed_updates
                && rx.has_changed().unwrap_or(true)
            {
                let latest = rx.borrow_and_update().clone();
                if let Err(error) = latest.apply(self).await {
                    break Err(error);
                }
                // A closed watch retains its last value. Notify a final
                // withdrawal if necessary, then revoke the entire view.
                if self
                    .seed_updates
                    .as_ref()
                    .is_some_and(|rx| rx.has_changed().is_err())
                {
                    break Err(anyhow::anyhow!("seeding stopped"));
                }
            }
            if !(1..=MAX_BLOCK_SIZE).contains(&length) {
                break Err(anyhow::anyhow!("invalid block length {length}"));
            }
            if (self.am_choking && !self.fast.permits(index)) || !self.have_bitfield.contains(index)
            {
                break Ok(());
            }
            if !self.offers.permits(index) {
                // A request can win the select before an updated grant.
                // An advertised legacy request needs an explicit end.
                if rejection.is_none() && self.offers.announced(index) {
                    break Err(anyhow::anyhow!("advertised offer expired"));
                }
                break Ok(());
            }
            let Some(layout) = &self.layout else {
                break Ok(());
            };
            if self.merkle.is_some()
                && !self
                    .peer_extensions
                    .as_ref()
                    .is_some_and(|peer| peer.supports::<HashPiece>())
            {
                if rejection.is_some() {
                    break Ok(());
                }
                break Err(anyhow::anyhow!("peer has not negotiated Tr_hashpiece"));
            }
            let read = match &self.upload {
                Some(upload) => upload.read(layout, index, begin, length).await,
                None => Err(anyhow::anyhow!("missing seed authentication")),
            };
            // Check both successes and failures. A replacement can restore an
            // unreadable path. A change to another block needs no extra read.
            if let Some(rx) = &self.seed_updates
                && (rx.has_changed().is_err()
                    || !rx.borrow().authorizes(layout, index, begin, length))
            {
                continue;
            }
            let data = match read {
                Ok(data) if self.offers.permits(index) => data,
                Ok(_) if rejection.is_some() => break Ok(()),
                Ok(_) => break Err(anyhow::anyhow!("piece offer expired during read")),
                // No withdrawal or rejection can release a legacy request
                // for a piece we still advertise. Close instead of stalling it.
                Err(error) if rejection.is_none() => break Err(error),
                Err(error) => {
                    warn!("failed to read piece {index} for {}: {error}", self.addr);
                    break Ok(());
                }
            };
            let message = match (&self.merkle, &self.peer_extensions) {
                (None, _) => PeerMessage::Piece { index, begin, data },
                (Some(tree), Some(map)) => match tree.frame(map, index, begin, data) {
                    Ok(frame) => frame,
                    Err(error) => break Err(error),
                },
                (Some(_), None) => break Err(anyhow::anyhow!("Tr_hashpiece requires BEP 10")),
            };
            self.framed.send(message).await?;
            let _ = self
                .event_tx
                .send(PeerEvent::BlockUploaded {
                    index,
                    peer_id: self.peer_id,
                    bytes: length,
                })
                .await;
            return Ok(());
        };
        if let Some(frame) = rejection {
            self.framed.send(frame).await?;
        }
        result
    }

    async fn handle_message(&mut self, msg: PeerMessage) -> Result<()> {
        // Validate the Merkle envelope before FAST retires a request. The
        // ordinary piece event below is internal and never crosses the wire.
        let msg = match (&self.merkle, msg) {
            (Some(_), PeerMessage::Piece { .. }) => anyhow::bail!("plain piece in a Merkle swarm"),
            (Some(tree), PeerMessage::Extended { ext_id, payload })
                if self
                    .peer_extensions
                    .as_ref()
                    .is_some_and(|map| map.receiving(ext_id) == Some(HashPiece::NAME)) =>
            {
                anyhow::ensure!(
                    self.peer_extensions
                        .as_ref()
                        .is_some_and(|map| map.supports::<HashPiece>()),
                    "unnegotiated Tr_hashpiece"
                );
                tree.receive(&payload)?
            }
            (_, message) => message,
        };
        self.fast = std::mem::take(&mut self.fast).received(&msg)?;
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
            } => self.serve_block(index, begin, length).await?,
            PeerMessage::Cancel { .. } => {}
            PeerMessage::Choke => {
                self.peer_choking = true;
                if self.status == SeedStatus::Downloading {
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
                if self.status == SeedStatus::Downloading {
                    let _ = self
                        .event_tx
                        .send(PeerEvent::PeerUnchoked {
                            peer_id: self.peer_id,
                        })
                        .await;
                }
            }
            PeerMessage::Have { piece_index } => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::PeerHave {
                        peer_id: self.peer_id,
                        piece_index,
                    })
                    .await;
            }
            PeerMessage::Bitfield { bitfield } => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::PeerBitfield {
                        peer_id: self.peer_id,
                        bitfield,
                    })
                    .await;
            }
            PeerMessage::Piece { index, begin, data } => {
                if self.status == SeedStatus::Downloading {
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
                let _ = self
                    .event_tx
                    .send(PeerEvent::PeerHaveAll {
                        peer_id: self.peer_id,
                    })
                    .await;
            }
            PeerMessage::HaveNone => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::PeerHaveNone {
                        peer_id: self.peer_id,
                    })
                    .await;
            }
            PeerMessage::SuggestPiece { piece_index } => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::SuggestPiece {
                        peer_id: self.peer_id,
                        piece_index,
                    })
                    .await;
            }
            PeerMessage::RejectRequest {
                index,
                begin,
                length,
            } => {
                if self.fast.awaits(index, begin, length) {
                    return Ok(());
                }
                let _ = self
                    .event_tx
                    .send(PeerEvent::RequestRejected {
                        peer_id: self.peer_id,
                        index,
                        begin,
                        length,
                    })
                    .await;
            }
            PeerMessage::AllowedFast { piece_index } => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::PeerAllowedFast {
                        peer_id: self.peer_id,
                        piece_index,
                    })
                    .await;
            }
            PeerMessage::Port { port } => {
                if self.dht_port.is_none() || port == 0 {
                    return Ok(());
                }
                let _ = self
                    .event_tx
                    .send(PeerEvent::DhtPort {
                        peer_id: self.peer_id,
                        port,
                    })
                    .await;
            }
            // BEP 52 v2 hash messages — not feature-gated (any peer may send)
            PeerMessage::HashRequest(request) => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::HashRequestReceived {
                        peer_id: self.peer_id,
                        request,
                    })
                    .await;
            }
            PeerMessage::Hashes { request, hashes } => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::HashesReceived {
                        peer_id: self.peer_id,
                        request,
                        hashes,
                    })
                    .await;
            }
            PeerMessage::HashReject(request) => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::HashRejectReceived {
                        peer_id: self.peer_id,
                        request,
                    })
                    .await;
            }
        }
        Ok(())
    }

    async fn send_extension(&mut self, message: &impl ExtensionMessage) -> Result<()> {
        if let Some(frame) = self
            .peer_extensions
            .as_ref()
            .and_then(|map| map.frame(message))
        {
            self.framed.send(frame).await?;
        }
        Ok(())
    }

    async fn handle_extended(&mut self, ext_id: u8, payload: &[u8]) -> Result<()> {
        let Some(extensions) = &self.peer_extensions else {
            // The remote never advertised the BEP 10 bit.
            return Ok(());
        };
        if ext_id == 0 {
            match extensions.negotiated(payload) {
                Ok(next) => {
                    anyhow::ensure!(
                        self.status.can_exchange_with(&next),
                        "both peers are upload-only"
                    );
                    let negotiated = Arc::new(next);
                    self.peer_extensions = Some(negotiated.clone());
                    let _ = self
                        .event_tx
                        .send(PeerEvent::ExtensionHandshake {
                            peer_id: self.peer_id,
                            negotiated,
                        })
                        .await;
                }
                Err(e) => debug!("invalid extension handshake from {}: {e}", self.addr),
            }
        } else {
            // Local IDs select the decoder. BEPs 9 and 11 require negotiation.
            match extensions.receiving(ext_id) {
                // The local assignment alone authorizes receipt under BEP 54.
                Some(DontHave::NAME) => {
                    let withdrawal = DontHave::try_from(payload)?;
                    self.event_tx
                        .send(PeerEvent::PeerDontHave {
                            peer_id: self.peer_id,
                            withdrawal,
                        })
                        .await?;
                }
                Some(UtMetadataMessage::NAME) if extensions.supports::<UtMetadataMessage>() => {
                    self.handle_ut_metadata(payload).await?;
                }
                Some(Holepunch::NAME) if extensions.supports::<Holepunch>() => {
                    if let Some(message) = Holepunch::decode(payload) {
                        self.event_tx
                            .send(PeerEvent::Holepunch {
                                peer_id: self.peer_id,
                                message,
                            })
                            .await?;
                    }
                }
                Some(PexMessage::NAME) if extensions.supports::<PexMessage>() => {
                    self.handle_ut_pex(payload).await?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Handle an incoming BEP 9 ut_metadata message.
    async fn handle_ut_metadata(&mut self, payload: &[u8]) -> Result<()> {
        match UtMetadataMessage::decode(payload) {
            Ok(UtMetadataMessage::Request { piece }) => {
                let reply = self.info_metadata.response(piece);
                self.send_extension(&reply).await?;
                // Also emit event so the swarm knows about the request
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
                debug!("invalid ut_metadata message from {}: {e}", self.addr);
            }
        }
        Ok(())
    }

    /// Handle an incoming BEP 11 ut_pex message.
    async fn handle_ut_pex(&mut self, payload: &[u8]) -> Result<()> {
        match PexMessage::decode(payload) {
            Ok(message) => {
                let _ = self
                    .event_tx
                    .send(PeerEvent::PexReceived {
                        peer_id: self.peer_id,
                        message,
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

#[cfg(test)]
mod tests {
    use super::*;
    use futures::SinkExt;
    use tokio::io::DuplexStream;
    use tokio_util::codec::Framed;

    // -- State machine tests --

    #[tokio::test]
    async fn receive_donthave_without_reciprocal_offer_and_reject_malformed_payloads() -> Result<()>
    {
        use crate::bep::bep_0010::LT_DONTHAVE_ID;
        let (stream, _wire) = tokio::io::duplex(2048);
        let (events, mut rx) = mpsc::channel(4);
        let (_tx, commands) = mpsc::channel(4);
        let mut peer = PeerConnection::new_test_leeching_with_extensions(
            test_peer_id(),
            test_addr(),
            stream,
            events,
            commands,
            true,
            None,
        );
        let payload = 42u32.to_be_bytes();
        peer.handle_extended(LT_DONTHAVE_ID, &payload).await?;
        assert!(
            matches!(rx.try_recv(),Ok(PeerEvent::PeerDontHave {withdrawal,..}) if u32::from(withdrawal)==42)
        );
        assert!(
            peer.handle_extended(LT_DONTHAVE_ID, &payload[..3])
                .await
                .is_err()
        );
        assert!(rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn legacy_withdrawal_suppresses_pieces_until_readvertised() -> Result<()> {
        use crate::bep::bep_0052::metainfo::TorrentVersion;
        use crate::storage::layout::TorrentFile;
        let layout = Arc::new(TorrentLayout::from_resolved(
            [0xaa; 20],
            8,
            TorrentVersion::V1Only,
            vec![TorrentFile {
                file_index: 0,
                path: "padding".into(),
                size: 16,
                disk_path: String::new(),
                is_padding: true,
            }],
        ));
        let complete = Bitfield::complete(2);
        let partial = Bitfield::from_indices(2, &[0]);
        for (handshake, supports) in [
            (None, false),
            (Some(b"d1:mdee".as_slice()), false),
            (Some(b"d1:md11:lt_donthavei83eee".as_slice()), true),
        ] {
            let (local, remote) = tokio::io::duplex(4096);
            let (events, _rx) = mpsc::channel(4);
            let (_tx, commands) = mpsc::channel(4);
            let mut peer = PeerConnection::new_test_seeding_with_extensions(
                test_peer_id(),
                test_addr(),
                local,
                complete.clone(),
                events,
                commands,
                handshake.is_some(),
                None,
            );
            if let Some(payload) = handshake {
                peer.handle_extended(0, payload).await?;
            }
            let mut wire = Framed::new(remote, PeerCodec::default());
            peer.upload = fixture_proofs(layout.info_hash, &[0; 16]);
            let refresh = peer
                .refresh_seed(layout.clone(), &partial, SeedStatus::Partial)
                .await;
            if !supports {
                assert!(refresh.is_err());
                continue;
            }
            refresh?;
            peer.am_choking = false;
            peer.serve_block(1, 0, 8).await?;
            peer.refresh_seed(layout.clone(), &partial, SeedStatus::Partial)
                .await?;
            peer.refresh_seed(layout.clone(), &complete, SeedStatus::Complete)
                .await?;
            peer.serve_block(1, 0, 8).await?;
            drop(peer);
            assert_eq!(
                wire.next().await.unwrap()?,
                PeerMessage::Extended {
                    ext_id: 83,
                    payload: 1u32.to_be_bytes().to_vec()
                }
            );
            let PeerMessage::Extended { ext_id: 0, payload } = wire.next().await.unwrap()? else {
                anyhow::bail!("missing upload_only:1")
            };
            let offered = PeerExtensionMap::default().negotiated(&payload)?;
            assert!(offered.upload_only());
            assert_eq!(
                wire.next().await.unwrap()?,
                PeerMessage::Have { piece_index: 1 }
            );
            let PeerMessage::Extended { ext_id: 0, payload } = wire.next().await.unwrap()? else {
                anyhow::bail!("missing upload_only:0")
            };
            assert!(!offered.negotiated(&payload)?.upload_only());
            assert_eq!(
                wire.next().await.unwrap()?,
                PeerMessage::Piece {
                    index: 1,
                    begin: 0,
                    data: vec![0; 8]
                }
            );
            assert!(wire.next().await.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn upload_only_peers_can_serve_downloaders_but_disconnect_from_seeds() -> Result<()> {
        for status in [
            SeedStatus::Downloading,
            SeedStatus::Partial,
            SeedStatus::Complete,
        ] {
            let (stream, _wire) = tokio::io::duplex(2048);
            let (events, mut rx) = mpsc::channel(4);
            let (_tx, commands) = mpsc::channel(4);
            let mut peer = match status {
                SeedStatus::Downloading => PeerConnection::new_test_leeching_with_extensions(
                    test_peer_id(),
                    test_addr(),
                    stream,
                    events,
                    commands,
                    true,
                    None,
                ),
                _ => {
                    let bits = if status == SeedStatus::Partial {
                        Bitfield::from_indices(2, &[1])
                    } else {
                        Bitfield::complete(2)
                    };
                    PeerConnection::new_test_seeding_with_extensions(
                        test_peer_id(),
                        test_addr(),
                        stream,
                        bits,
                        events,
                        commands,
                        true,
                        None,
                    )
                }
            };
            peer.handle_extended(0, b"d1:mdee").await?;
            assert!(
                matches!(rx.try_recv(),Ok(PeerEvent::ExtensionHandshake{negotiated,..}) if !negotiated.upload_only())
            );
            let result = peer.handle_extended(0, b"d11:upload_onlyi1ee").await;
            if status == SeedStatus::Downloading {
                result?;
                assert!(
                    matches!(rx.try_recv(),Ok(PeerEvent::ExtensionHandshake{negotiated,..}) if negotiated.upload_only())
                );
            } else {
                assert!(result.is_err());
                assert!(rx.try_recv().is_err());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn superseed_serves_only_the_announced_piece_to_legacy_and_fast_peers() -> Result<()> {
        use crate::bep::{bep_0016::SuperSeed, bep_0052::metainfo::TorrentVersion};
        use crate::storage::layout::TorrentFile;
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(file.path(), b"piece-01piece-02")?;
        let layout = Arc::new(TorrentLayout::from_resolved(
            [0xab; 20],
            8,
            TorrentVersion::V1Only,
            vec![TorrentFile {
                file_index: 0,
                path: "asset".into(),
                size: 16,
                disk_path: file.path().to_string_lossy().into_owned(),
                is_padding: false,
            }],
        ));
        for fast in [false, true] {
            tokio::time::timeout(Duration::from_secs(3), async {
                let bits = Bitfield::complete(2);
                let mut seed = SuperSeed::activate(true, 2, &bits).unwrap();
                let (mut peer, remote, mut events, commands) = if fast {
                    make_seeding_peer_with_fast_extension(bits, None)
                } else {
                    make_seeding_peer(bits)
                };
                peer.upload = fixture_proofs(layout.info_hash, b"piece-01piece-02");
                peer.layout = Some(layout.clone());
                let peer = peer.distributing(
                    seed.join(test_peer_id()),
                    AllowedFastSet::from_pieces(vec![0, 1]),
                );
                let mut wire = Framed::new(remote, PeerCodec::default());
                let task = tokio::spawn(peer.run());
                assert!(matches!(
                    events.recv().await,
                    Some(PeerEvent::Connected { .. })
                ));
                let empty = if fast {
                    PeerMessage::HaveNone
                } else {
                    PeerMessage::Bitfield { bitfield: vec![0] }
                };
                assert_eq!(wire.next().await.unwrap()?, empty);
                assert_eq!(
                    wire.next().await.unwrap()?,
                    PeerMessage::Have { piece_index: 0 }
                );
                wire.send(empty).await?;
                assert!(matches!(
                    events.recv().await,
                    Some(PeerEvent::PeerHaveNone { .. } | PeerEvent::PeerBitfield { .. })
                ));
                commands.send(PeerCommand::Unchoke).await?;
                assert_eq!(wire.next().await.unwrap()?, PeerMessage::Unchoke);
                // Hidden piece exists on disk and would normally be allowed-fast.
                for index in [1, 0] {
                    wire.send(PeerMessage::Request {
                        index,
                        begin: 0,
                        length: 8,
                    })
                    .await?;
                }
                if fast {
                    assert_eq!(
                        wire.next().await.unwrap()?,
                        PeerMessage::RejectRequest {
                            index: 1,
                            begin: 0,
                            length: 8
                        }
                    );
                }
                assert_eq!(
                    wire.next().await.unwrap()?,
                    PeerMessage::Piece {
                        index: 0,
                        begin: 0,
                        data: b"piece-01".to_vec()
                    }
                );
                let Some(PeerEvent::BlockUploaded {
                    peer_id,
                    index,
                    bytes: 8,
                }) = events.recv().await
                else {
                    anyhow::bail!("missing verified upload")
                };
                seed.uploaded(peer_id, index);
                wire.send(PeerMessage::Have { piece_index: 0 }).await?;
                let Some(PeerEvent::PeerHave {
                    peer_id,
                    piece_index,
                }) = events.recv().await
                else {
                    anyhow::bail!("missing recipient report")
                };
                seed.have(peer_id, piece_index);
                assert!(
                    tokio::time::timeout(Duration::from_millis(10), wire.next())
                        .await
                        .is_err()
                );
                let other = [0x77; 20];
                let _receiver = seed.join(other);
                seed.inventory(other, Bitfield::complete(2));
                assert_eq!(
                    wire.next().await.unwrap()?,
                    PeerMessage::Have { piece_index: 1 }
                );
                drop(wire);
                task.await??;
                Ok::<_, anyhow::Error>(())
            })
            .await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn superseed_withdraws_only_revealed_pieces_and_closes_after_detach() -> Result<()> {
        use crate::bep::{bep_0016::SuperSeed, bep_0052::metainfo::TorrentVersion};
        use crate::storage::layout::TorrentFile;
        let layout = Arc::new(TorrentLayout::from_resolved(
            [0xab; 20],
            8,
            TorrentVersion::V1Only,
            vec![TorrentFile {
                file_index: 0,
                path: "asset".into(),
                size: 16,
                disk_path: "".into(),
                is_padding: false,
            }],
        ));
        for supports in [false, true] {
            let bits = Bitfield::complete(2);
            let mut seed = SuperSeed::activate(true, 2, &bits).unwrap();
            let (peer, remote, _events, _commands) = make_seeding_peer(bits);
            let mut peer = peer.distributing(seed.join(test_peer_id()), AllowedFastSet::default());
            if supports {
                peer.peer_extensions = Some(Arc::new(
                    PeerExtensionMap::default().negotiated(b"d1:md11:lt_donthavei73eee")?,
                ));
            }
            let piece = peer.offers.next().await?;
            assert!(peer.offers.reveal(piece).is_some());
            let lost = Bitfield::empty(2);
            assert!(
                peer.refresh_seed(layout.clone(), &lost, SeedStatus::from_bitfield(&lost))
                    .await
                    .is_err()
            );
            drop(peer);
            let mut wire = Framed::new(remote, PeerCodec::default());
            if supports {
                assert_eq!(
                    wire.next().await.unwrap()?,
                    PeerMessage::Extended {
                        ext_id: 73,
                        payload: 0u32.to_be_bytes().to_vec()
                    }
                );
            }
            assert!(wire.next().await.is_none());
        }
        Ok(())
    }

    fn test_addr() -> SocketAddr {
        "127.0.0.1:9999".parse().unwrap()
    }

    fn test_peer_id() -> [u8; 20] {
        [0xAA; 20]
    }

    /// Create a seeding PeerConnection over a DuplexStream, returning (peer_conn, remote_stream, event_rx, cmd_tx)
    fn make_seeding_peer(
        have_bitfield: Bitfield,
    ) -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<PeerCommand>,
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
        mpsc::Sender<PeerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let peer =
            PeerConnection::connected(test_peer_id(), test_addr(), local, event_tx, cmd_rx, 0);
        (peer, remote, event_rx, cmd_tx)
    }

    #[tokio::test]
    async fn request_rejected_when_choking() {
        let bf = Bitfield::from_indices(8, &[0]);
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(bf);

        let mut remote_framed = Framed::new(remote, PeerCodec::default());

        // Spawn the peer connection
        let handle = tokio::spawn(peer.run());

        // Consume Connected event
        let _ = event_rx.recv().await;

        // Send a request while peer is choking (default state)
        remote_framed
            .send(PeerMessage::Request {
                index: 0,
                begin: 0,
                length: 1024,
            })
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
        let bf = Bitfield::from_indices(8, &[0]);
        let (mut peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(bf);

        // Manually unchoke so request gets past choke check
        peer.am_choking = false;

        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Request with length > 16384
        remote_framed
            .send(PeerMessage::Request {
                index: 0,
                begin: 0,
                length: MAX_BLOCK_SIZE + 1,
            })
            .await
            .unwrap();

        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), event_rx.recv())
                .await
                .unwrap(),
            Some(PeerEvent::Disconnected { .. })
        ));

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn interested_event_emitted() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(Bitfield::default());
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let (peer, remote, mut event_rx, cmd_tx) = make_seeding_peer(Bitfield::default());
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        cmd_tx.send(PeerCommand::Unchoke).await.unwrap();

        // Read the Unchoke message from the wire
        let msg = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(msg, PeerMessage::Unchoke);

        drop(cmd_tx);
        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn bitfield_sent_on_connect() {
        let bf = Bitfield::from_indices(8, &[0, 3, 7]);
        let expected_bf = bf.clone();
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer(bf);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // First message on the wire should be Bitfield
        let msg = remote_framed.next().await.unwrap().unwrap();
        match msg {
            PeerMessage::Bitfield { bitfield } => assert_eq!(bitfield, expected_bf.as_bytes()),
            other => panic!("expected Bitfield, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn leeching_peer_have_event() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer();
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed
            .send(PeerMessage::Have { piece_index: 42 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::PeerHave {
                peer_id,
                piece_index,
            } => {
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
        have_bitfield: Bitfield,
        peer_supports_extensions: bool,
        listen_port: Option<u16>,
    ) -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<PeerCommand>,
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
            make_seeding_peer_with_extensions(Bitfield::default(), true, Some(6881));
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // First message should be Extended{ext_id=0} (no bitfield since empty)
        let msg = remote_framed.next().await.unwrap().unwrap();
        match msg {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(ext_id, 0);
                let map = PeerExtensionMap::default().negotiated(&payload).unwrap();
                assert_eq!(map.listening_at(test_addr()).unwrap().port(), 6881);
                assert!(map.supports::<UtMetadataMessage>());
                assert!(map.supports::<PexMessage>());
            }
            other => panic!("expected Extended, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn extension_handshake_not_sent_when_unsupported() {
        let (peer, remote, mut event_rx, cmd_tx) =
            make_seeding_peer_with_extensions(Bitfield::default(), false, None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // No bitfield (empty), no extension handshake — send shutdown to end the loop
        cmd_tx.send(PeerCommand::Shutdown).await.unwrap();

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
            make_seeding_peer_with_extensions(Bitfield::default(), true, None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake first
        let _ = remote_framed.next().await;

        remote_framed
            .send(PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:md6:ut_pexi2ee1:pi9999e1:v12:TestPeer 2.04:reqqi100ee".to_vec(),
            })
            .await
            .unwrap();

        let PeerEvent::ExtensionHandshake {
            peer_id,
            negotiated,
        } = event_rx.recv().await.unwrap()
        else {
            panic!("expected extension handshake");
        };
        assert_eq!(peer_id, test_peer_id());
        assert!(negotiated.supports::<PexMessage>());
        assert_eq!(negotiated.listening_at(test_addr()).unwrap().port(), 9999);
        assert_eq!(negotiated.request_window(150), 100);
        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn unknown_ext_id_does_not_disconnect() {
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_extensions(Bitfield::default(), true, None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        remote_framed.send(PeerMessage::Interested).await.unwrap();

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
            make_seeding_peer_with_extensions(Bitfield::default(), true, None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // Our extension handshake

        for (wire, metadata, pex) in [
            (&b"d1:md11:ut_metadatai7eee"[..], true, false),
            (b"d1:md6:ut_pexi2eee", true, true),
            (b"d1:md11:ut_metadatai0eee", false, true),
            (b"de", false, true),
        ] {
            remote_framed
                .send(PeerMessage::Extended {
                    ext_id: 0,
                    payload: wire.to_vec(),
                })
                .await
                .unwrap();
            let PeerEvent::ExtensionHandshake { negotiated, .. } = event_rx.recv().await.unwrap()
            else {
                panic!("expected extension handshake");
            };
            assert_eq!(negotiated.supports::<UtMetadataMessage>(), metadata);
            assert_eq!(negotiated.supports::<PexMessage>(), pex);
        }
        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn unsolicited_extensions_never_bypass_negotiation() {
        for enabled in [false, true] {
            let (peer, remote, mut events, _commands) =
                make_seeding_peer_with_extensions(Bitfield::default(), enabled, None);
            let mut wire = Framed::new(remote, PeerCodec::default());
            let run = tokio::spawn(peer.run());
            assert!(matches!(
                events.recv().await,
                Some(PeerEvent::Connected { .. })
            ));
            if enabled {
                let _ = wire.next().await;
            }
            // Disabled connections ignore the handshake itself. Enabled
            // connections retain an empty mapping after a malformed handshake.
            let handshake = if enabled {
                b"d1:md11:ut_metadatai257eee".as_slice()
            } else {
                b"d1:md11:ut_metadatai4eee"
            };
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: handshake.to_vec(),
            })
            .await
            .unwrap();
            wire.send(PeerMessage::Extended {
                ext_id: 1,
                payload: UtMetadataMessage::Request { piece: 0 }.encode(),
            })
            .await
            .unwrap();
            wire.send(PeerMessage::Interested).await.unwrap();
            assert!(matches!(
                events.recv().await,
                Some(PeerEvent::Interested { .. })
            ));
            drop(wire);
            run.await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn metadata_replies_follow_remote_remaps_while_local_id_stays_fixed() {
        let (peer, remote, mut events, _commands) =
            make_seeding_peer_with_extensions(Bitfield::default(), true, None);
        let mut wire = Framed::new(remote, PeerCodec::default());
        let run = tokio::spawn(peer.run());
        assert!(matches!(
            events.recv().await,
            Some(PeerEvent::Connected { .. })
        ));
        let _ = wire.next().await;
        for (offer, id, accepted) in [
            (&b"d1:md11:ut_metadatai7e6:ut_pexi3eee"[..], 7, true),
            (b"d1:md11:ut_metadatai3eee", 7, false),
            (b"d1:md11:ut_metadatai3e6:ut_pexi7eee", 3, true),
            (b"d1:md11:ut_metadatai0eee", 0, true),
        ] {
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: offer.to_vec(),
            })
            .await
            .unwrap();
            if accepted {
                assert!(matches!(
                    events.recv().await,
                    Some(PeerEvent::ExtensionHandshake { .. })
                ));
            }
            wire.send(PeerMessage::Extended {
                ext_id: crate::bep::bep_0010::UT_METADATA_ID,
                payload: UtMetadataMessage::Request { piece: 0 }.encode(),
            })
            .await
            .unwrap();
            if id == 0 {
                // A following message establishes that the peer processed the
                // disabled request without emitting an event or a reply.
                wire.send(PeerMessage::Interested).await.unwrap();
                assert!(matches!(
                    events.recv().await,
                    Some(PeerEvent::Interested { .. })
                ));
            } else {
                assert!(matches!(
                    events.recv().await,
                    Some(PeerEvent::MetadataRequest { .. })
                ));
                let PeerMessage::Extended { ext_id, payload } = wire.next().await.unwrap().unwrap()
                else {
                    panic!("expected metadata reply");
                };
                assert_eq!(ext_id, id);
                assert_eq!(
                    UtMetadataMessage::decode(&payload).unwrap(),
                    UtMetadataMessage::Reject { piece: 0 }
                );
            }
        }
        wire.close().await.unwrap();
        assert!(wire.next().await.is_none());
        run.await.unwrap().unwrap();
    }

    // -- BEP 6 Fast Extension tests --

    fn make_seeding_peer_with_fast_extension(
        have_bitfield: Bitfield,
        our_allowed_fast_set: Option<AllowedFastSet>,
    ) -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<PeerCommand>,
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
        peer.fast = FastExtension::from(Capabilities::BASE)
            .offering(our_allowed_fast_set.unwrap_or_default());
        (peer, remote, event_rx, cmd_tx)
    }

    fn make_leeching_peer_with_fast_extension() -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<PeerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let mut peer =
            PeerConnection::connected(test_peer_id(), test_addr(), local, event_tx, cmd_rx, 0);
        peer.fast = FastExtension::from(Capabilities::BASE);
        (peer, remote, event_rx, cmd_tx)
    }

    /// Make a peer WITHOUT fast extension support (for negative tests)
    fn make_leeching_peer_no_fast_extension() -> (
        PeerConnection<DuplexStream>,
        DuplexStream,
        mpsc::Receiver<PeerEvent>,
        mpsc::Sender<PeerCommand>,
    ) {
        make_leeching_peer()
    }

    #[tokio::test]
    async fn haveall_sent_when_seeding_with_fast_extension() {
        let bf = Bitfield::complete(8);
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer_with_fast_extension(bf, None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        let msg = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(msg, PeerMessage::HaveNone);

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn bitfield_still_sent_when_partial_with_fast_extension() {
        let bf = Bitfield::from_indices(8, &[0, 3]);
        let expected_bf = bf.clone();
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer_with_fast_extension(bf, None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        let msg = remote_framed.next().await.unwrap().unwrap();
        match msg {
            PeerMessage::Bitfield { bitfield } => assert_eq!(bitfield, expected_bf.as_bytes()),
            other => panic!("expected Bitfield, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn haveall_received_emits_event() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        remote_framed
            .send(PeerMessage::RejectRequest {
                index: 0,
                begin: 0,
                length: 1024,
            })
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
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let bf = Bitfield::from_indices(8, &[0]);
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer_with_fast_extension(bf, None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // Bitfield

        remote_framed.send(PeerMessage::HaveNone).await.unwrap();
        // Send request while peer is choking (default)
        remote_framed
            .send(PeerMessage::Request {
                index: 0,
                begin: 0,
                length: 1024,
            })
            .await
            .unwrap();

        // Should receive RejectRequest
        let msg = remote_framed.next().await.unwrap().unwrap();
        assert_eq!(
            msg,
            PeerMessage::RejectRequest {
                index: 0,
                begin: 0,
                length: 1024
            }
        );

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0006_legacy() {
        use serde_json::json;
        use tokio::time::timeout;

        for (opcode, message) in [
            (13, PeerMessage::SuggestPiece { piece_index: 0 }),
            (14, PeerMessage::HaveAll),
            (15, PeerMessage::HaveNone),
            (
                16,
                PeerMessage::RejectRequest {
                    index: 0,
                    begin: 0,
                    length: 8,
                },
            ),
            (17, PeerMessage::AllowedFast { piece_index: 0 }),
        ] {
            let (peer, remote, mut events, _commands) = make_leeching_peer_no_fast_extension();
            let mut wire = Framed::new(remote, PeerCodec::default());
            let run = tokio::spawn(peer.run());
            let trace = timeout(Duration::from_secs(2), async {
                let closed = |event| match event {
                    PeerEvent::Connected { .. } | PeerEvent::PeerChoked { .. } => false,
                    PeerEvent::Disconnected { .. } => true,
                    other => panic!("unexpected peer event {other:?}"),
                };
                let initial = closed(events.recv().await.unwrap());
                let mut trace = vec![json!({"state":{"closed":initial}})];
                for (code, frame) in [(0, PeerMessage::Choke), (opcode, message)] {
                    wire.send(frame).await.unwrap();
                    let closed = closed(events.recv().await.unwrap());
                    trace.push(json!({"action":"receive","args":[code],"state":{"closed":closed}}));
                }
                assert!(wire.next().await.is_none(), "legacy socket remained open");
                run.await.unwrap().unwrap();
                trace
            })
            .await
            .unwrap();
            crate::bep::conformance::trace_model("bep_0006_legacy", 6, trace);
        }
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0054_reroute() -> Result<()> {
        // A single blocking worker lets the test suspend the first request
        // after selecting its files, before the read returns to the peer.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?;
        for fast in [false, true] {
            for selective in [false, true] {
                for revision in 0..6 {
                    let trace = runtime.block_on(async {
                        tokio::time::timeout(
                            Duration::from_secs(3),
                            crossing_read(fast, selective, revision),
                        )
                        .await
                    })??;
                    crate::bep::conformance::trace_model("bep_0054_reroute", 54, trace);
                }
            }
        }
        Ok(())
    }

    async fn crossing_read(
        fast: bool,
        selective: bool,
        revision: u32,
    ) -> Result<Vec<serde_json::Value>> {
        use crate::bep::{bep_0016::SuperSeed, bep_0052::metainfo::TorrentVersion};
        use crate::storage::layout::TorrentFile;
        use futures::FutureExt;
        use serde_json::json;

        // INTERESTED goes after the request on the duplex wire. Its event
        // proves that all inline replies are readable, even when there are none.
        async fn settled(
            run: &mut (impl Future<Output = Result<()>> + Unpin),
            events: &mut mpsc::Receiver<PeerEvent>,
        ) -> Result<bool> {
            tokio::select! {
                biased;
                result=run => { result?; Ok(true) }
                _=async { while !matches!(events.recv().await, Some(PeerEvent::Interested{..}) | None) {} } => Ok(false)
            }
        }
        let directory = tempfile::tempdir()?;
        let old = directory.path().join("source");
        let replacement = directory.path().join("replacement");
        std::fs::write(&old, b"original")?;
        if revision != 3 {
            std::fs::write(&replacement, b"replaced")?;
        }
        let first = TorrentLayout::from_resolved(
            [0xaa; 20],
            8,
            TorrentVersion::V1Only,
            (0..2)
                .map(|file_index| TorrentFile {
                    file_index,
                    path: file_index.to_string(),
                    size: 8,
                    disk_path: old.to_string_lossy().into_owned(),
                    is_padding: false,
                })
                .collect(),
        );
        let owned = Bitfield::complete(2);
        let second = first.with_disk_path(i32::from(revision == 0), replacement)?;
        let next = if matches!(revision, 2 | 5) {
            Bitfield::from_indices(2, &[1])
        } else {
            owned.clone()
        };
        let latest = Arc::new(SeedView::new(second, next)?);
        let original = Arc::new(SeedView::new(first, owned.clone())?);
        let (updates, watch) = tokio::sync::watch::channel(original.clone());
        let mut seed = SuperSeed::activate(selective, 2, &owned);
        let (mut peer, remote, mut events, _commands) =
            make_seeding_peer_with_extensions(owned, true, None);
        if fast {
            peer.fast = FastExtension::from(Capabilities::BASE);
        }
        if let Some(seed) = &mut seed {
            peer = peer.distributing(seed.join(test_peer_id()), AllowedFastSet::default());
        }
        // The reroute's authorized bytes are fixed before either read.
        let expected = if revision == 1 {
            b"replaced"
        } else {
            b"original"
        };
        peer.upload = fixture_proofs([0xaa; 20], expected);
        original.apply(&mut peer).await?;
        peer.am_choking = false;
        let mut run = Box::pin(peer.watching(watch).run());
        let mut wire = Framed::new(remote, PeerCodec::default());
        wire.send(PeerMessage::Bitfield { bitfield: vec![0] })
            .await?;
        wire.send(PeerMessage::Extended {
            ext_id: 0,
            payload: b"d1:md11:lt_donthavei73eee".to_vec(),
        })
        .await?;
        wire.send(PeerMessage::Interested).await?;
        let closed = settled(&mut run, &mut events).await?;
        let (uses_fast, hidden) = match wire.next().await.unwrap()? {
            PeerMessage::HaveAll => (true, false),
            PeerMessage::HaveNone => (true, true),
            PeerMessage::Bitfield { bitfield } => (false, bitfield == [0]),
            other => panic!("unexpected first frame {other:?}"),
        };
        assert!(matches!(
            wire.next().await.unwrap()?,
            PeerMessage::Extended { ext_id: 0, .. }
        ));
        if hidden {
            assert_eq!(
                wire.next().await.unwrap()?,
                PeerMessage::Have { piece_index: 0 }
            );
        }
        let mut trace =
            vec![json!({"state":{"closed":closed,"available":updates.borrow().serves(0)}})];
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || wait.recv());
        let request = |begin| PeerMessage::Request {
            index: 0,
            begin,
            length: 4,
        };
        wire.send(request(0)).await?;
        wire.send(PeerMessage::Interested).await?;
        let pending = futures::poll!(&mut run).is_pending() && events.try_recv().is_err();
        trace.push(json!({"action":"read","args":[fast,selective],"state":{"pending":pending,"fast":uses_fast,"selective":hidden}}));
        if revision != 4 {
            updates.send_replace(latest.clone());
        }
        let updates = (revision < 4).then_some(updates);
        trace.push(json!({"action":"publish","args":[revision],"state":{"available":updates.as_ref().is_some_and(|tx|tx.borrow().serves(0))}}));
        release.send(())?;
        blocker.await??;
        for (action, offset) in [
            ("finish", 0),
            ("duplicate", 0),
            ("request", 4),
            ("request", 4),
        ] {
            if action == "duplicate" {
                if let Some(tx) = &updates {
                    tx.send_replace(latest.clone());
                }
            } else if action == "request" {
                wire.send(request(offset)).await?;
            }
            if action != "finish" {
                wire.send(PeerMessage::Interested).await?;
            }
            let closed = settled(&mut run, &mut events).await?;
            let mut frames = Vec::new();
            while let Some(Some(frame)) = wire.next().now_or_never() {
                match frame? {
                    PeerMessage::Piece {
                        index: 0,
                        begin,
                        data,
                    } if begin == offset && data.len() == 4 => {
                        let span = offset as usize..offset as usize + 4;
                        frames.push(if data == b"original"[span.clone()] {
                            0
                        } else if data == b"replaced"[span] {
                            1
                        } else {
                            panic!("unknown bytes {data:?}")
                        });
                    }
                    PeerMessage::RejectRequest {
                        index: 0,
                        begin,
                        length: 4,
                    } if begin == offset => frames.push(2),
                    PeerMessage::Extended {
                        ext_id: 73,
                        payload,
                    } => frames.push(5 + u32::from(DontHave::try_from(payload.as_slice())?)),
                    PeerMessage::Extended { ext_id: 0, payload } => {
                        let map = PeerExtensionMap::default().negotiated(&payload)?;
                        frames.push(if map.upload_only() { 3 } else { 4 });
                    }
                    other => panic!("unexpected reply {other:?}"),
                }
            }
            trace.push(json!({"action":action,"args":[],"state":{"wire":frames,"closed":closed}}));
            if closed {
                break;
            }
        }
        Ok(trace)
    }

    fn fixture_proofs(
        topic: [u8; 20],
        data: &[u8],
    ) -> Option<crate::storage::layout::upload::Upload> {
        use sha1::{Digest, Sha1};
        let hashes = data
            .chunks(8)
            .map(|bytes| Sha1::digest(bytes).into())
            .collect();
        crate::swarm::network::SwarmIdentity::new(
            topic,
            crate::bep::bep_0027::Discovery::TrackerOnly,
        )
        .on(None)
        .for_v1_seed(hashes)
        .unwrap()
        .upload_for(Capabilities::BASE.into())
    }

    fn fast_upload_fixture(data: &[u8]) -> (tempfile::NamedTempFile, TorrentLayout) {
        use crate::bep::bep_0052::metainfo::TorrentVersion;
        use crate::storage::layout::TorrentFile;
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), data).unwrap();
        let layout = TorrentLayout::from_resolved(
            [0xaa; 20],
            8,
            TorrentVersion::V1Only,
            vec![TorrentFile {
                file_index: 0,
                path: "asset".into(),
                size: data.len() as i64,
                disk_path: file.path().to_string_lossy().into_owned(),
                is_padding: false,
            }],
        );
        (file, layout)
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0006_upload() {
        use serde_json::json;

        let data = b"piece-01piece-02piece-03piece-04";
        let (_file, layout) = fast_upload_fixture(data);
        let (mut peer, remote, _events, commands) = make_seeding_peer_with_fast_extension(
            Bitfield::from_indices(4, &[0, 1]),
            Some(AllowedFastSet::from_pieces(vec![0, 2])),
        );
        peer.upload = fixture_proofs(layout.info_hash, data);
        peer.layout = Some(Arc::new(layout));
        let initially_choked = peer.am_choking;
        let mut wire = Framed::new(remote, PeerCodec::default());
        let run = tokio::spawn(peer.run());
        let trace = tokio::time::timeout(Duration::from_secs(5), async {
            let PeerMessage::Bitfield { bitfield } = wire.next().await.unwrap().unwrap() else {
                panic!("missing bitfield")
            };
            let bits = Bitfield::from_wire(4, bitfield);
            let available: Vec<_> = (0..4).filter(|&i| bits.contains(i)).collect();
            let mut granted = Vec::new();
            for _ in 0..2 {
                let PeerMessage::AllowedFast { piece_index } = wire.next().await.unwrap().unwrap() else {
                    panic!("missing allowed fast")
                };
                granted.push(piece_index);
            }
            let mut trace = vec![json!({"state":{"choked":initially_choked,"available":available,"granted":granted}})];
            wire.send(PeerMessage::HaveNone).await.unwrap();
            for change in [None, Some(false), Some(true)] {
                if let Some(choke) = change {
                    commands.send(if choke { PeerCommand::Choke } else { PeerCommand::Unchoke }).await.unwrap();
                    let choked = match wire.next().await.unwrap().unwrap() {
                        PeerMessage::Choke => true,
                        PeerMessage::Unchoke => false,
                        other => panic!("unexpected reply {other:?}"),
                    };
                    trace.push(json!({"action":"choke","args":[choke],"state":{"choked":choked}}));
                }
                for index in 0..4 {
                    for begin in 0..2 {
                        wire.send(PeerMessage::Request { index, begin, length: 8 }).await.unwrap();
                        let reply = wire.next().await.unwrap().unwrap();
                        let (piece, offset) = match &reply {
                            PeerMessage::Piece { index, begin, data: block } => {
                                let start = (*index * 8 + *begin) as usize;
                                assert_eq!(block, &data[start..start + 8]);
                                (*index, *begin)
                            }
                            PeerMessage::RejectRequest { index, begin, length } => {
                                assert_eq!(*length, 8);
                                (*index, *begin)
                            }
                            other => panic!("unexpected reply {other:?}"),
                        };
                        trace.push(json!({
                            "action":"request","args":[index,begin],
                            "state":{
                                "index":piece,"offset":offset,
                                "served":matches!(reply, PeerMessage::Piece { .. }),
                                "rejected":matches!(reply, PeerMessage::RejectRequest { .. })
                            }
                        }));
                    }
                }
            }
            commands.send(PeerCommand::Shutdown).await.unwrap();
            assert!(wire.next().await.is_none(), "extra upload response");
            run.await.unwrap().unwrap();
            trace
        }).await.unwrap();
        crate::bep::conformance::trace_model("bep_0006_upload", 6, trace);
    }

    #[tokio::test]
    async fn fast_choked_uploads_answer_every_request_in_wire_order() {
        let data = b"piece-01piece-02";
        let (_file, layout) = fast_upload_fixture(data);
        let (mut peer, remote, mut events, commands) = make_seeding_peer_with_fast_extension(
            Bitfield::from_indices(2, &[0]),
            Some(AllowedFastSet::from_pieces(vec![0, 1])),
        );
        peer.upload = fixture_proofs(layout.info_hash, data);
        peer.layout = Some(Arc::new(layout));
        let mut wire = Framed::new(remote, PeerCodec::default());
        let run = tokio::spawn(peer.run());
        let _ = events.recv().await;
        assert_eq!(
            wire.next().await.unwrap().unwrap(),
            PeerMessage::Bitfield {
                bitfield: vec![0x80]
            }
        );
        for piece_index in 0..2 {
            assert_eq!(
                wire.next().await.unwrap().unwrap(),
                PeerMessage::AllowedFast { piece_index }
            );
        }
        wire.send(PeerMessage::HaveNone).await.unwrap();
        for (index, begin, length) in [(0, 0, 8), (1, 0, 8), (0, 7, 2)] {
            wire.send(PeerMessage::Request {
                index,
                begin,
                length,
            })
            .await
            .unwrap();
            wire.send(PeerMessage::Cancel {
                index,
                begin,
                length,
            })
            .await
            .unwrap();
        }
        // The first upload completes despite the cancel. The second is missing,
        // the third crosses a piece boundary. Neither may silently disappear.
        assert_eq!(
            wire.next().await.unwrap().unwrap(),
            PeerMessage::Piece {
                index: 0,
                begin: 0,
                data: data[..8].to_vec()
            }
        );
        for (index, begin, length) in [(1, 0, 8), (0, 7, 2)] {
            assert_eq!(
                wire.next().await.unwrap().unwrap(),
                PeerMessage::RejectRequest {
                    index,
                    begin,
                    length
                }
            );
        }
        commands.send(PeerCommand::Choke).await.unwrap();
        assert_eq!(wire.next().await.unwrap().unwrap(), PeerMessage::Choke);
        drop(wire);
        run.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn control_messages_before_availability_do_not_discharge_a_fast_report() {
        let (mut peer, remote, mut events, _commands) = make_leeching_peer_with_fast_extension();
        peer.peer_extensions = Some(Arc::default());
        let mut wire = Framed::new(remote, PeerCodec::default());
        let run = tokio::spawn(peer.run());
        for message in [
            PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:mdee".to_vec(),
            },
            PeerMessage::KeepAlive,
            PeerMessage::Port { port: 6881 },
            PeerMessage::HaveAll,
            PeerMessage::HaveNone,
        ] {
            wire.send(message).await.unwrap();
        }
        let mut received = false;
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(event) = events.recv().await {
                match event {
                    PeerEvent::PeerHaveAll { .. } => received = true,
                    PeerEvent::PeerHaveNone { .. } => panic!("duplicate availability"),
                    PeerEvent::Disconnected { .. } => break,
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert!(received);
        run.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn fast_duplicate_or_missing_initial_availability_and_unsolicited_replies_disconnect() {
        for messages in [
            vec![PeerMessage::Interested],
            vec![PeerMessage::HaveAll, PeerMessage::HaveNone],
            vec![
                PeerMessage::HaveNone,
                PeerMessage::Bitfield {
                    bitfield: vec![0x80],
                },
            ],
            vec![
                PeerMessage::HaveAll,
                PeerMessage::Piece {
                    index: 0,
                    begin: 0,
                    data: vec![7; 8192],
                },
            ],
            vec![
                PeerMessage::HaveAll,
                PeerMessage::RejectRequest {
                    index: 1,
                    begin: 0,
                    length: 16384,
                },
            ],
        ] {
            let (peer, remote, mut events, _commands) = make_leeching_peer_with_fast_extension();
            let mut wire = Framed::new(remote, PeerCodec::default());
            let run = tokio::spawn(peer.run());
            assert!(matches!(
                events.recv().await,
                Some(PeerEvent::Connected { .. })
            ));
            for message in messages {
                wire.send(message).await.unwrap();
            }
            let disconnected = tokio::time::timeout(Duration::from_secs(2), async {
                while let Some(event) = events.recv().await {
                    match event {
                        PeerEvent::PeerHaveNone { .. } | PeerEvent::PeerHaveAll { .. } => continue,
                        PeerEvent::Disconnected { .. } => return true,
                        other => panic!("unexpected event: {other:?}"),
                    }
                }
                false
            })
            .await
            .unwrap();
            assert!(disconnected);
            run.await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn suggest_piece_event_emitted() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone
        remote_framed.send(PeerMessage::HaveAll).await.unwrap();
        assert!(matches!(
            event_rx.recv().await,
            Some(PeerEvent::PeerHaveAll { .. })
        ));

        remote_framed
            .send(PeerMessage::SuggestPiece { piece_index: 42 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::SuggestPiece {
                peer_id,
                piece_index,
            } => {
                assert_eq!(peer_id, test_peer_id());
                assert_eq!(piece_index, 42);
            }
            other => panic!("expected SuggestPiece, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn reject_after_cancel_and_choke_is_a_single_terminal_response() {
        let (peer, remote, mut event_rx, cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone
        remote_framed.send(PeerMessage::HaveAll).await.unwrap();
        assert!(matches!(
            event_rx.recv().await,
            Some(PeerEvent::PeerHaveAll { .. })
        ));
        remote_framed.send(PeerMessage::Unchoke).await.unwrap();
        assert!(matches!(
            event_rx.recv().await,
            Some(PeerEvent::PeerUnchoked { .. })
        ));
        cmd_tx
            .send(PeerCommand::RequestBlock {
                index: 5,
                begin: 0,
                length: 16384,
            })
            .await
            .unwrap();
        assert_eq!(
            remote_framed.next().await.unwrap().unwrap(),
            PeerMessage::Request {
                index: 5,
                begin: 0,
                length: 16384
            }
        );
        cmd_tx
            .send(PeerCommand::CancelBlock {
                index: 5,
                begin: 0,
                length: 16384,
            })
            .await
            .unwrap();
        assert_eq!(
            remote_framed.next().await.unwrap().unwrap(),
            PeerMessage::Cancel {
                index: 5,
                begin: 0,
                length: 16384
            }
        );
        remote_framed.send(PeerMessage::Choke).await.unwrap();
        assert!(matches!(
            event_rx.recv().await,
            Some(PeerEvent::PeerChoked { .. })
        ));

        remote_framed
            .send(PeerMessage::RejectRequest {
                index: 5,
                begin: 0,
                length: 16384,
            })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::RequestRejected {
                peer_id,
                index,
                begin,
                length,
            } => {
                assert_eq!(peer_id, test_peer_id());
                assert_eq!(index, 5);
                assert_eq!(begin, 0);
                assert_eq!(length, 16384);
            }
            other => panic!("expected RequestRejected, got {:?}", other),
        }
        remote_framed
            .send(PeerMessage::Piece {
                index: 5,
                begin: 0,
                data: vec![1; 16384],
            })
            .await
            .unwrap();
        assert!(matches!(
            event_rx.recv().await,
            Some(PeerEvent::Disconnected { .. })
        ));

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn fast_cancel_rejection_cannot_release_a_retried_block() {
        let (mut peer, _remote, mut events, _commands) = make_leeching_peer_with_fast_extension();
        peer.handle_message(PeerMessage::HaveAll).await.unwrap();
        peer.handle_message(PeerMessage::Unchoke).await.unwrap();
        let _ = events.try_recv().unwrap();
        let _ = events.try_recv().unwrap();
        let query = PeerMessage::Request {
            index: 12,
            begin: 16384,
            length: 512,
        };
        peer.send_download(query.clone()).await.unwrap();
        peer.send_download(PeerMessage::Cancel {
            index: 12,
            begin: 16384,
            length: 512,
        })
        .await
        .unwrap();
        peer.send_download(query).await.unwrap();
        peer.handle_message(PeerMessage::RejectRequest {
            index: 12,
            begin: 16384,
            length: 512,
        })
        .await
        .unwrap();
        peer.handle_message(PeerMessage::Piece {
            index: 12,
            begin: 16384,
            data: vec![0x45; 512],
        })
        .await
        .unwrap();
        assert!(matches!(
            events.try_recv(),
            Ok(PeerEvent::BlockDownloaded {
                piece_index: 12,
                offset: 16384,
                ..
            })
        ));
        assert!(events.try_recv().is_err());
    }

    #[tokio::test]
    async fn allowed_fast_pieces_tracked_from_peer() {
        let (peer, remote, mut event_rx, _cmd_tx) = make_leeching_peer_with_fast_extension();
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected
        let _ = remote_framed.next().await; // HaveNone
        remote_framed.send(PeerMessage::HaveNone).await.unwrap();
        assert!(matches!(
            event_rx.recv().await,
            Some(PeerEvent::PeerHaveNone { .. })
        ));

        remote_framed
            .send(PeerMessage::AllowedFast { piece_index: 10 })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::PeerAllowedFast {
                peer_id,
                piece_index,
            } => {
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
        mpsc::Sender<PeerCommand>,
    ) {
        let (local, remote) = tokio::io::duplex(8192);
        let (event_tx, event_rx) = mpsc::channel(32);
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let peer = PeerConnection::new_test_seeding_with_extensions(
            test_peer_id(),
            test_addr(),
            local,
            Bitfield::default(),
            event_tx,
            cmd_rx,
            true,
            Some(6881),
        );
        use sha1::{Digest, Sha1};
        let hash = info_metadata
            .as_ref()
            .map(|bytes| Sha1::digest(bytes.as_slice()).into())
            .unwrap_or_default();
        let peer = PeerConnection {
            info_metadata: MetadataSource::verified(hash, info_metadata),
            ..peer
        };
        (peer, remote, event_rx, cmd_tx)
    }

    /// Send an extension handshake from remote that advertises ut_metadata.
    async fn send_remote_extension_handshake(remote_framed: &mut Framed<DuplexStream, PeerCodec>) {
        remote_framed
            .send(PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:md11:ut_metadatai3eee".to_vec(),
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ut_metadata_seeding_peer_serves_single_piece() {
        let metadata = [b"d1:x491:".as_slice(), &[0xAB; 491], b"e"].concat();
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_metadata(Some(Arc::new(metadata.clone())));
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake — should advertise metadata_size
        let msg = remote_framed.next().await.unwrap().unwrap();
        match &msg {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(*ext_id, 0);
                let map = PeerExtensionMap::default().negotiated(payload).unwrap();
                assert_eq!(map.metadata_size(), Some(500));
                assert!(map.supports::<UtMetadataMessage>());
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
        let request = UtMetadataMessage::Request { piece: 0 };
        remote_framed
            .send(PeerMessage::Extended {
                ext_id: 1,
                payload: request.encode(),
            })
            .await
            .unwrap();

        // Should receive Data response on remote's ut_metadata ID (3)
        let resp = remote_framed.next().await.unwrap().unwrap();
        match resp {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(ext_id, 3); // remote's ut_metadata ID
                let msg = UtMetadataMessage::decode(&payload).unwrap();
                match msg {
                    UtMetadataMessage::Data {
                        piece,
                        total_size,
                        data,
                    } => {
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
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer_with_metadata(None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
        let handle = tokio::spawn(peer.run());

        let _ = event_rx.recv().await; // Connected

        // Read our extension handshake — should NOT have metadata_size
        let msg = remote_framed.next().await.unwrap().unwrap();
        match &msg {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(*ext_id, 0);
                let map = PeerExtensionMap::default().negotiated(payload).unwrap();
                assert_eq!(map.metadata_size(), None);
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
        let request = UtMetadataMessage::Request { piece: 0 };
        remote_framed
            .send(PeerMessage::Extended {
                ext_id: 1,
                payload: request.encode(),
            })
            .await
            .unwrap();

        let resp = remote_framed.next().await.unwrap().unwrap();
        match resp {
            PeerMessage::Extended { ext_id, payload } => {
                assert_eq!(ext_id, 3);
                let msg = UtMetadataMessage::decode(&payload).unwrap();
                assert!(matches!(msg, UtMetadataMessage::Reject { piece: 0 }));
            }
            other => panic!("expected Extended Reject, got {:?}", other),
        }

        drop(remote_framed);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn ut_metadata_multi_piece_serving() {
        use crate::bep::bep_0009::METADATA_PIECE_SIZE;

        let blob: Vec<_> = (0..METADATA_PIECE_SIZE * 2 + 100)
            .map(|i| i as u8)
            .collect();
        let metadata = [format!("d1:x{}:", blob.len()).as_bytes(), &blob, b"e"].concat();
        let total_size = metadata.len();
        let (peer, remote, mut event_rx, _cmd_tx) =
            make_seeding_peer_with_metadata(Some(Arc::new(metadata.clone())));
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
            let request = UtMetadataMessage::Request { piece: piece_idx };
            remote_framed
                .send(PeerMessage::Extended {
                    ext_id: 1,
                    payload: request.encode(),
                })
                .await
                .unwrap();

            let resp = remote_framed.next().await.unwrap().unwrap();
            match resp {
                PeerMessage::Extended { ext_id, payload } => {
                    assert_eq!(ext_id, 3);
                    let msg = UtMetadataMessage::decode(&payload).unwrap();
                    match msg {
                        UtMetadataMessage::Data {
                            piece,
                            total_size: ts,
                            data,
                        } => {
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
        let (peer, remote, mut event_rx, _cmd_tx) = make_seeding_peer_with_metadata(None);
        let mut remote_framed = Framed::new(remote, PeerCodec::default());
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
        let data_msg = UtMetadataMessage::Data {
            piece: 0,
            total_size: 100,
            data: vec![0xDE; 100],
        };
        remote_framed
            .send(PeerMessage::Extended {
                ext_id: 1,
                payload: data_msg.encode(),
            })
            .await
            .unwrap();

        match event_rx.recv().await.unwrap() {
            PeerEvent::MetadataData {
                piece,
                total_size,
                data,
                ..
            } => {
                assert_eq!(piece, 0);
                assert_eq!(total_size, 100);
                assert_eq!(data, vec![0xDE; 100]);
            }
            other => panic!("expected MetadataData event, got {:?}", other),
        }

        // Remote sends us a metadata Reject
        let reject_msg = UtMetadataMessage::Reject { piece: 2 };
        remote_framed
            .send(PeerMessage::Extended {
                ext_id: 1,
                payload: reject_msg.encode(),
            })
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
