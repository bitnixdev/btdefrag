//! One peer session per torrent. Files own cancellable subscriptions, never
//! the underlying sockets. Only a complete authenticated piece can be shared.
use super::DownloadSource;
use crate::bep::bep_0003::bitfield::Bitfield;
use crate::bep::bep_0003::piece::{BLOCK_SIZE, PartialPiece};
use crate::bep::bep_0009::PeerHints;
use crate::bep::bep_0012::AnnounceList;
use crate::db::own::OwnDb;
use crate::storage::output::OutputFile;
use crate::swarm::inbound::SwarmRoutes;
use crate::swarm::leeching::{LeechingSwarm, SwarmCommand, SwarmEvent, VerifiedPieces};
use crate::tracker::TrackerClient;
use anyhow::{Context, Result};
use std::collections::{HashMap, VecDeque};
use std::ops::{Range, RangeInclusive};
use std::sync::{Arc, Weak};
use std::task::Poll;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

// A many-file selection cannot open all outputs or issue all blocks at once.
const OPEN_OUTPUTS: usize = 16;
const PIECES_PER_OUTPUT: usize = 4;
const BLOCKS_PER_PIECE: usize = 16;
const CACHE_BYTES: usize = 8 << 20;
const CACHE_ENTRIES: usize = 32;

/// A private source cannot borrow another tracker list. A legacy v1-only
/// record cannot authenticate blocks for an upgraded hybrid session.
#[derive(Hash, PartialEq, Eq)]
struct Scope {
    primary: [u8; 20],
    tracker_topic: [u8; 20],
    secondary: Option<[u8; 20]>,
    private_trackers: Option<Arc<Vec<Vec<String>>>>,
}

pub(in crate::swarm) struct SwarmPool {
    routes: SwarmRoutes,
    trackers: Arc<TrackerClient>,
    db: OwnDb,
    peer_id: [u8; 20],
    port: u16,
    sessions: HashMap<Scope, Weak<Session>>,
    empty_files: Arc<Semaphore>,
}

impl SwarmPool {
    pub(in crate::swarm) fn new(
        db: OwnDb,
        trackers: Arc<TrackerClient>,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        port: u16,
    ) -> Self {
        Self {
            routes,
            trackers,
            db,
            peer_id,
            port,
            sessions: HashMap::new(),
            empty_files: Arc::new(Semaphore::new(OPEN_OUTPUTS)),
        }
    }

    pub(in crate::swarm) fn reap(&mut self) {
        self.sessions.retain(|_, s| s.strong_count() != 0);
    }

    pub(super) fn open(&mut self, sources: &[Arc<DownloadSource>]) -> Transfer {
        let sessions: Vec<_> = sources
            .iter()
            .filter(|s| s.size > 0)
            .map(|s| self.join(s))
            .collect();
        // Live Arc allocations have a stable total order even when two
        // files list the same swarms in opposite preference order.
        let mut slots: Vec<_> = sessions.iter().map(|s| s.slots.clone()).collect();
        slots.sort_unstable_by_key(Arc::as_ptr);
        slots.dedup_by(|a, b| Arc::ptr_eq(a, b));
        if slots.is_empty() {
            slots.push(self.empty_files.clone());
        }
        Transfer { slots, sessions }
    }

    fn join(&mut self, source: &DownloadSource) -> Arc<Session> {
        let network = self.routes.network(source.identity.clone());
        let key = Scope {
            primary: source.info_hash,
            tracker_topic: network.tracker_topic(),
            secondary: network.wire_hashes().nth(1),
            private_trackers: (!network.allows_exchange())
                .then(|| source.tracker_url_tiers.clone()),
        };
        if let Some(session) = self.sessions.get(&key).and_then(Weak::upgrade) {
            if let Some(peers) = source.identity.initial_peers()
                && !session
                    .initial
                    .as_ref()
                    .is_some_and(|old| Arc::ptr_eq(old, &peers))
            {
                let _ = session.commands.try_send(SwarmCommand::Contacts(peers));
            }
            return session;
        }
        let (incoming, listener) = mpsc::channel(64);
        let (events, received) = mpsc::channel(128);
        let (commands, stream) = mpsc::channel(256);
        let (requests, subscriptions) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let swarm = LeechingSwarm::new(
            source.info_hash,
            self.peer_id,
            self.trackers.clone(),
            AnnounceList::from_tiers((*source.tracker_url_tiers).clone()),
            self.db.clone(),
            self.port,
            cancel.clone(),
            listener,
            source.proof.count(),
            source.total_size as u64,
            events,
            stream,
            network.clone(),
        );
        let verified = swarm.verified.clone();
        let routes = self.routes.clone();
        let (reports, offers) = watch::channel(Bitfield::empty(source.proof.count()));
        let session = Arc::new(Session {
            offers,
            verified: verified.clone(),
            requests,
            initial: source.identity.initial_peers(),
            commands: commands.clone(),
            slots: Arc::new(Semaphore::new(OPEN_OUTPUTS)),
        });
        tokio::spawn(async move {
            routes.register(&network, &incoming, false).await;
            swarm.run().await;
            routes.unregister(&incoming).await;
        });
        tokio::spawn(async move {
            let _cancel = cancel.drop_guard();
            Pieces::default()
                .run(subscriptions, received, commands, verified, reports)
                .await;
        });
        self.sessions.insert(key, Arc::downgrade(&session));
        session
    }
}

/// Dropping the last session closes the subscription channel, which stops
/// the swarm. Queued files hold a lease without opening a file or a socket.
struct Session {
    offers: watch::Receiver<Bitfield>,
    verified: VerifiedPieces,
    initial: Option<Arc<PeerHints>>,
    requests: mpsc::Sender<Interest>,
    commands: mpsc::Sender<SwarmCommand>,
    slots: Arc<Semaphore>,
}

pub(super) struct Transfer {
    slots: Vec<Arc<Semaphore>>,
    sessions: Vec<Arc<Session>>,
}

impl Transfer {
    pub(super) async fn admit(&self) -> Result<Vec<OwnedSemaphorePermit>> {
        let mut permits = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            permits.push(slot.clone().acquire_owned().await?);
        }
        Ok(permits)
    }
    pub(super) fn windows(&self, sources: &[Arc<DownloadSource>]) -> Vec<Window> {
        self.sessions
            .iter()
            .zip(sources)
            .enumerate()
            .map(|(position, (session, source))| {
                let pieces = source.map.pieces();
                let (first, last) = pieces.into_inner();
                // Preserve staggered starting positions across alternative versions.
                let split = first
                    + ((u64::from(last - first + 1) * position as u64) / sources.len() as u64)
                        as u32;
                Window {
                    sender: session.requests.clone(),
                    offers: session.offers.clone(),
                    verified: session.verified.clone(),
                    split,
                    remaining: (split..=last).chain(first..split),
                    active: Vec::new(),
                }
            })
            .collect()
    }
}

struct Interest {
    source: Arc<DownloadSource>,
    index: u32,
    reply: oneshot::Sender<Result<Piece>>,
}

pub(super) struct Piece {
    pub(super) index: u32,
    pub(super) bytes: Arc<Vec<u8>>,
    // Attribute network bytes to one consumer only. A cache hit costs zero.
    pub(super) transferred: i64,
}

/// Sliding request window for one file in one source. Drop subscriptions
/// as soon as another source supplies a verified range.
pub(super) struct Window {
    offers: watch::Receiver<Bitfield>,
    verified: VerifiedPieces,
    split: u32,
    sender: mpsc::Sender<Interest>,
    remaining: std::iter::Chain<RangeInclusive<u32>, Range<u32>>,
    active: Vec<(u32, oneshot::Receiver<Result<Piece>>)>,
}

impl Window {
    pub(super) async fn fill(
        &mut self,
        source: &Arc<DownloadSource>,
        file: &OutputFile,
    ) -> Result<()> {
        let missing = |index| !file.covers(source.map.file_slice(index).0);
        let next = {
            let offers = self.offers.borrow_and_update();
            if offers.has_changed() {
                let (first, last) = source.map.pieces().into_inner();
                self.remaining = (self.split..=last).chain(first..self.split);
            }
            // Keep slow and partial pieces while a peer advertises them.
            // A verified boundary can also serve later files offline.
            let available = |index| offers.contains(index) || self.verified.contains(index);
            self.active.retain(|(index, reply)| {
                missing(*index) && (!reply.is_empty() || available(*index))
            });
            self.remaining
                .by_ref()
                .filter(|&index| {
                    available(index)
                        && missing(index)
                        && !self.active.iter().any(|(active, _)| *active == index)
                })
                .take(PIECES_PER_OUTPUT - self.active.len())
                .collect::<Vec<_>>()
        };
        for index in next {
            let (reply, rx) = oneshot::channel();
            self.sender
                .send(Interest {
                    source: source.clone(),
                    index,
                    reply,
                })
                .await
                .map_err(|_| anyhow::anyhow!("swarm stopped"))?;
            self.active.push((index, rx));
        }
        Ok(())
    }

    pub(super) async fn receive(windows: &mut [Self]) -> Result<Option<(usize, Piece)>> {
        let updates = futures::future::select_all(windows.iter().map(|window| {
            let mut offers = window.offers.clone();
            Box::pin(async move { offers.changed().await })
        }));
        let pieces = std::future::poll_fn(|cx| {
            for (position, window) in windows.iter_mut().enumerate() {
                for (slot, (_, reply)) in window.active.iter_mut().enumerate() {
                    if let Poll::Ready(result) = std::pin::Pin::new(reply).poll(cx) {
                        window.active.swap_remove(slot);
                        let piece = result.context("swarm stopped during transfer")??;
                        return Poll::Ready(Ok(Some((position, piece))));
                    }
                }
            }
            Poll::Pending
        });
        tokio::select! {
            result = pieces => result,
            (changed,_,_) = updates => { changed.context("swarm stopped")?; Ok(None) },
        }
    }
}

/// A single in-flight wire piece regardless of how many files overlap it.
/// Keep only a bounded block window outstanding, even for giant pieces.
pub(super) struct Assembly {
    source: Arc<DownloadSource>,
    index: u32,
    partial: PartialPiece,
    next: u32,
    outstanding: Vec<(u32, u32)>,
    clients: Vec<oneshot::Sender<Result<Piece>>>,
    transferred: i64,
}

impl Assembly {
    pub(super) fn new(source: Arc<DownloadSource>, index: u32) -> Self {
        Self {
            partial: PartialPiece::new(source.map.piece_size(index)),
            source,
            index,
            next: 0,
            outstanding: Vec::new(),
            clients: Vec::new(),
            transferred: 0,
        }
    }

    pub(super) fn ready(&self) -> bool {
        self.next < self.source.map.piece_size(self.index)
            && self.outstanding.len() < BLOCKS_PER_PIECE
    }

    pub(super) fn request(&mut self) -> SwarmCommand {
        let offset = self.next;
        let length = (self.source.map.piece_size(self.index) - offset).min(BLOCK_SIZE);
        self.outstanding.push((offset, length));
        self.next += length;
        SwarmCommand::RequestBlock {
            piece_index: self.index,
            offset,
            length,
        }
    }

    pub(super) fn block(&mut self, offset: u32, data: Vec<u8>) -> Result<Option<Arc<Vec<u8>>>> {
        let position = self
            .outstanding
            .iter()
            .position(|&(begin, len)| offset == begin && data.len() == len as usize);
        let Some(position) = position else {
            return Ok(None);
        };
        self.outstanding.swap_remove(position);
        self.transferred += data.len() as i64;
        if !self.partial.add_block(offset, data) {
            return Ok(None);
        }
        let partial = std::mem::replace(
            &mut self.partial,
            PartialPiece::new(self.source.map.piece_size(self.index)),
        );
        let complete = partial.verified_by(|bytes| self.source.authenticate(self.index, bytes))?;
        if complete.is_none() {
            log::warn!("retrying piece {} after hash mismatch", self.index);
            self.next = 0;
        }
        Ok(complete.map(Arc::new))
    }
}

#[derive(Default)]
struct Pieces {
    waiting: HashMap<u32, Assembly>,
    // The last verified boundary can serve queued files that were not open
    // at the time the peer replied. Never cache a partial or corrupt block.
    boundaries: VecDeque<(u32, Arc<Vec<u8>>)>,
    bytes: usize,
}

impl Pieces {
    fn subscribe(&mut self, request: Interest) {
        let Interest {
            source,
            index,
            reply,
        } = request;
        if let Some((_, bytes)) = self.boundaries.iter().find(|(i, _)| *i == index) {
            let _ = reply.send(Ok(Piece {
                index,
                bytes: bytes.clone(),
                transferred: 0,
            }));
            return;
        }
        self.waiting
            .entry(index)
            .or_insert_with(|| Assembly::new(source, index))
            .clients
            .push(reply);
    }

    fn observe(&mut self, event: SwarmEvent, verified: &VerifiedPieces) {
        let SwarmEvent::BlockReceived {
            piece_index: index,
            offset,
            data,
            ..
        } = event
        else {
            return;
        };
        let Some(assembly) = self.waiting.get_mut(&index) else {
            return;
        };
        let result = match assembly.block(offset, data) {
            Ok(None) => return,
            Ok(Some(bytes)) => Ok(bytes),
            Err(error) => Err(error),
        };
        let mut assembly = self.waiting.remove(&index).unwrap();
        if let Ok(bytes) = &result {
            let (range, _) = assembly.source.map.file_slice(index);
            if range.end - range.start < bytes.len() as u64 && bytes.len() <= CACHE_BYTES {
                while self.bytes + bytes.len() > CACHE_BYTES
                    || self.boundaries.len() >= CACHE_ENTRIES
                {
                    let (prior, evicted) = self
                        .boundaries
                        .pop_front()
                        .expect("nonempty boundary cache");
                    verified.release(prior);
                    self.bytes -= evicted.len();
                }
                verified.mark(index);
                self.bytes += bytes.len();
                self.boundaries.push_back((index, bytes.clone()));
            }
        }
        for client in assembly.clients {
            let answer = result
                .as_ref()
                .map(|bytes| Piece {
                    index,
                    bytes: bytes.clone(),
                    transferred: assembly.transferred,
                })
                .map_err(|error| anyhow::anyhow!("{error:#}"));
            if client.send(answer).is_ok() {
                assembly.transferred = 0;
            }
        }
    }

    // Losing one consumer must never cancel a block another file needs.
    fn prune(&mut self, cancel: &mut VecDeque<SwarmCommand>) {
        self.waiting.retain(|&piece_index, assembly| {
            assembly.clients.retain(|tx| !tx.is_closed());
            if !assembly.clients.is_empty() {
                return true;
            }
            for &(offset, length) in &assembly.outstanding {
                cancel.push_back(SwarmCommand::CancelBlock {
                    piece_index,
                    offset,
                    length,
                });
            }
            false
        });
    }

    async fn run(
        mut self,
        mut requests: mpsc::Receiver<Interest>,
        mut events: mpsc::Receiver<SwarmEvent>,
        commands: mpsc::Sender<SwarmCommand>,
        verified: VerifiedPieces,
        reports: watch::Sender<Bitfield>,
    ) {
        let mut cancels = VecDeque::new();
        let mut timer = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            let ready = !cancels.is_empty() || self.waiting.values().any(Assembly::ready);
            tokio::select! {
                next = requests.recv() => match next {
                    Some(interest) => self.subscribe(interest),
                    None => return,
                },
                next = events.recv() => match next {
                    // Process withdrawals after the peer's last block. A
                    // direct notification can race verification and drop
                    // the only subscriber just before its reply is ready.
                    Some(SwarmEvent::Offers(bits)) => {
                        if reports.borrow().as_bytes() != bits.as_bytes() {
                            reports.send_replace(bits);
                        }
                    }
                    Some(SwarmEvent::PieceAvailabilityChanged { piece_index, available, .. }) => {
                        reports.send_if_modified(|bits| if available {bits.mark(piece_index)} else {bits.clear(piece_index)});
                    }
                    Some(event) => self.observe(event, &verified),
                    None => return,
                },
                permit = commands.reserve(), if ready => {
                    let Ok(permit) = permit else { return };
                    if let Some(cancel) = cancels.pop_front() {
                        permit.send(cancel);
                    } else if let Some(piece) = self.waiting.values_mut().find(|a| a.ready()) {
                        permit.send(piece.request());
                    }
                }
                _ = timer.tick() => self.prune(&mut cancels),
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0053_windows_admission() -> Result<()> {
    use crate::bep::bep_0003::metainfo::FileEntry;
    use crate::torrent::{Metainfo, Verification};
    use futures::FutureExt;
    use serde_json::json;
    let source = |id| {
        let meta = Metainfo {
            info_hash: [id; 20],
            name: "file".into(),
            piece_length: 4,
            tracker_url_tiers: vec![],
            info_dict_bytes: b"de".to_vec(),
            file_metas: vec![FileEntry::new(0, "file".into(), 4, Default::default())],
            verification: Verification::V1(vec![[0; 20]]),
        };
        Arc::new(DownloadSource::select(&meta, 0).unwrap())
    };
    for reverse in [false, true] {
        let mut pool = SwarmPool::new(
            OwnDb::connect_in_memory().await?,
            Arc::new(TrackerClient::new()),
            Default::default(),
            [1; 20],
            6881,
        );
        let transfers: Vec<_> = (1..=17)
            .map(|id| {
                let mut sources = [source(id), source(18)];
                if reverse && id % 2 == 0 {
                    sources.reverse();
                }
                pool.open(&sources)
            })
            .collect();
        let mut permits = Vec::new();
        let mut trace = vec![json!({"state":{"active":permits.len()}})];
        for (i, transfer) in transfers.iter().enumerate() {
            if let Some(result) = transfer.admit().now_or_never() {
                permits.push(result?);
            }
            trace.push(json!({"action":"join","args":[],"state":{"active":permits.len(),"queued":i+1-permits.len()}}));
        }
        if permits.len() == 16 {
            permits.pop();
            permits.push(
                tokio::time::timeout(std::time::Duration::from_secs(1), transfers[16].admit())
                    .await??,
            );
            trace.push(json!({"action":"release","args":[],"state":{"active":permits.len(),"queued":16-permits.len()}}));
        }
        crate::bep::conformance::trace_model("bep_0053_windows", 53, trace);
    }
    Ok(())
}
