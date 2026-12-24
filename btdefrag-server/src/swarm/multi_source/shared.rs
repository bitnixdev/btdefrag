//! One peer session per torrent. Files own cancellable subscriptions, never
//! the underlying sockets. Only a complete authenticated piece can be shared.
use super::DownloadSource;
use crate::bep::bep_0003::bitfield::Bitfield;
use crate::bep::bep_0003::piece::{BLOCK_SIZE, PartialPiece};
use crate::bep::bep_0009::PeerHints;
use crate::bep::bep_0012::{AnnounceList, TrackerTiers};
use crate::db::own::OwnDb;
use crate::storage::output::OutputFile;
use crate::swarm::accounting::Account;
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
// Target up to 8 MiB of block work per output, without allocating
// dozens of assemblies for large pieces.
fn piece_slots(size: u32) -> usize {
    (8usize << 20).div_ceil(size.max(1) as usize).clamp(4, 64)
}
// Per-peer windows still cap dispatch, including negotiated reqq.
const BLOCKS_PER_PIECE: usize = 64;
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
    port: Option<std::num::NonZeroU16>,
    sessions: HashMap<Scope, Weak<Session>>,
    web: Option<crate::bep::bep_0019::WebAccess>,
    empty_files: Arc<Semaphore>,
}

impl SwarmPool {
    pub(in crate::swarm) fn new(
        db: OwnDb,
        trackers: Arc<TrackerClient>,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        port: Option<std::num::NonZeroU16>,
    ) -> Self {
        Self {
            routes,
            trackers,
            db,
            peer_id,
            port,
            sessions: HashMap::new(),
            web: None,
            empty_files: Arc::new(Semaphore::new(OPEN_OUTPUTS)),
        }
    }

    pub(in crate::swarm) fn with_webseeds(self, web: crate::bep::bep_0019::WebAccess) -> Self {
        Self {
            web: Some(web),
            ..self
        }
    }

    pub(in crate::swarm) fn staged(&self, hash: &[u8], total: u32) -> Option<Bitfield> {
        let mut union = None;
        for session in self
            .sessions
            .iter()
            .filter(|(scope, _)| scope.primary == hash)
            .filter_map(|(_, session)| session.upgrade())
        {
            let bytes = union.get_or_insert_with(|| vec![0; total.div_ceil(8) as usize]);
            session.staged.include_in(bytes);
        }
        union.map(|bytes| Bitfield::from_wire(total, bytes))
    }

    pub(in crate::swarm) fn reap(&mut self) {
        self.sessions.retain(|_, s| s.strong_count() != 0);
    }

    pub(super) fn open(
        &mut self,
        sources: &[impl std::borrow::Borrow<DownloadSource>],
        job: i64,
    ) -> Transfer {
        let sessions: Vec<_> = sources
            .iter()
            .map(|source| source.borrow())
            .filter(|s| s.size > 0)
            .map(|s| Subscription {
                file: tokio::sync::OnceCell::new(),
                session: self.join(s),
                offset: s.file_offset,
                job,
            })
            .collect();
        // Live Arc allocations have a stable total order even when two
        // files list the same swarms in opposite preference order.
        let mut slots: Vec<_> = sessions.iter().map(|s| s.session.slots.clone()).collect();
        slots.sort_unstable_by_key(Arc::as_ptr);
        slots.dedup_by(|a, b| Arc::ptr_eq(a, b));
        if slots.is_empty() {
            slots.push(self.empty_files.clone());
        }
        Transfer { slots, sessions }
    }

    pub(in crate::swarm) fn supplement(&self, source: &DownloadSource) {
        let network = self.routes.network(source.identity.clone());
        self.existing(source, &network, &Scope::new(source, &network));
    }

    fn existing(
        &self,
        source: &DownloadSource,
        network: &crate::swarm::network::SwarmNetwork,
        key: &Scope,
    ) -> Option<Arc<Session>> {
        let session = self.sessions.get(key).and_then(Weak::upgrade)?;
        if network.allows_additional_trackers() {
            session
                .additions
                .send_if_modified(|contacts| contacts.include(source));
        }
        Some(session)
    }

    fn join(&mut self, source: &DownloadSource) -> Arc<Session> {
        let merkle = match &source.proof {
            super::PieceProof::Merkle(tree) => Some(tree.clone()),
            _ => None,
        };
        let network = self
            .routes
            .network(source.identity.clone())
            .with_merkle(merkle.clone());
        let key = Scope::new(source, &network);
        if let Some(session) = self.existing(source, &network, &key) {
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
            source.payload_size,
            events,
            stream,
            network.clone(),
        );
        let verified = swarm.verified.clone();
        let routes = self.routes.clone();
        let (reports, offers) = watch::channel(Bitfield::empty(source.proof.count()));
        let (additions, contacts) = Contacts::watch(source);
        let session = Arc::new(Session {
            demand: swarm.demand.clone(),
            staged: swarm.staged.clone(),
            merkle,
            web: self.web.as_ref().map(|access| Arc::new(access.for_swarm())),
            account: swarm.account.clone(),
            peers: swarm.peer_count.clone(),
            offers,
            verified: verified.clone(),
            requests,
            additions,
            slots: Arc::new(Semaphore::new(OPEN_OUTPUTS)),
        });
        tokio::spawn(async move {
            routes.register(&network, &incoming, false).await;
            swarm.run().await;
            routes.unregister(&incoming).await;
        });
        tokio::spawn(async move {
            let _cancel = cancel.drop_guard();
            tokio::select! {
                _ = Pieces::default().run(subscriptions, received, commands.clone(), verified, reports) => {},
                _ = contacts.forward(commands) => {},
            }
        });
        self.sessions.insert(key, Arc::downgrade(&session));
        session
    }
}

impl Scope {
    fn new(source: &DownloadSource, network: &crate::swarm::network::SwarmNetwork) -> Self {
        Self {
            primary: source.info_hash,
            tracker_topic: network.tracker_topic(),
            secondary: network.wire_hashes().nth(1),
            private_trackers: (!network.allows_additional_trackers())
                .then(|| source.tracker_url_tiers.clone()),
        }
    }
}

/// The watch retains the union across joins. Only previously unsent
/// endpoints enter the bounded command channel when it has room.
#[derive(Default)]
struct Contacts {
    last: Weak<Vec<Vec<String>>>,
    hints: Weak<PeerHints>,
    peers: Vec<(std::net::SocketAddr, [u8; 20])>,
    tiers: TrackerTiers,
}
impl Contacts {
    fn include(&mut self, source: &DownloadSource) -> bool {
        let mut changed = false;
        let latest = Arc::downgrade(&source.tracker_url_tiers);
        if !self.last.ptr_eq(&latest) {
            self.last = latest;
            changed = self.tiers.accept(&source.tracker_url_tiers);
        }
        if let Some(hints) = source.identity.initial_peers()
            && !self.hints.ptr_eq(&Arc::downgrade(&hints))
        {
            self.hints = Arc::downgrade(&hints);
            for contact in hints.contacts() {
                if self.peers.len() < 4096 && !self.peers.contains(&contact) {
                    self.peers.push(contact);
                    changed = true;
                }
            }
        }
        changed
    }

    fn watch(source: &DownloadSource) -> (tokio::sync::watch::Sender<Self>, ContactUpdates) {
        let mut initial = Self::default();
        initial.include(source);
        let peers = initial.peers.len();
        let tiers = initial.tiers.depth();
        let (tx, updates) = tokio::sync::watch::channel(initial);
        (
            tx,
            ContactUpdates {
                updates,
                peers,
                tiers,
            },
        )
    }
}

struct ContactUpdates {
    updates: tokio::sync::watch::Receiver<Contacts>,
    peers: usize,
    tiers: usize,
}

impl ContactUpdates {
    async fn forward(mut self, commands: mpsc::Sender<SwarmCommand>) {
        while self.updates.changed().await.is_ok() {
            let Ok(permit) = commands.reserve().await else {
                break;
            };
            let fresh = self.updates.borrow_and_update();
            permit.send(SwarmCommand::Contacts(
                fresh.peers[self.peers..].to_vec(),
                fresh.tiers.since(&mut self.tiers),
            ));
            self.peers = fresh.peers.len();
        }
    }
}

/// Dropping the last session closes the subscription channel, which stops
/// the swarm. Queued files hold a lease without opening a file or a socket.
struct Session {
    demand: watch::Sender<HashMap<i64, Bitfield>>,
    staged: super::staged::Staged,
    merkle: Option<crate::bep::bep_0030::MerkleTorrent>,
    web: Option<Arc<crate::bep::bep_0019::WebAccess>>,
    account: Account,
    peers: Arc<std::sync::atomic::AtomicUsize>,
    offers: watch::Receiver<Bitfield>,
    verified: VerifiedPieces,
    additions: tokio::sync::watch::Sender<Contacts>,
    requests: mpsc::Sender<Interest>,
    slots: Arc<Semaphore>,
}

struct Subscription {
    file: tokio::sync::OnceCell<Arc<std::fs::File>>,
    session: Arc<Session>,
    offset: i64,
    job: i64,
}
impl Drop for Subscription {
    fn drop(&mut self) {
        if self.file.initialized() {
            self.session.staged.revoke(self.job);
        }
        self.session
            .demand
            .send_if_modified(|jobs| jobs.remove(&self.job).is_some());
        self.session.account.close(self.offset, self.job);
    }
}

pub(super) struct Transfer {
    slots: Vec<Arc<Semaphore>>,
    sessions: Vec<Subscription>,
}

impl Transfer {
    #[cfg(test)]
    pub(super) fn subscriber(&self, origin: usize) -> super::staged::Subscription {
        self.sessions[origin].session.staged.subscribe(false)
    }

    /// A new selection can join a previously opened topic. Use the same
    /// proof cache that its already connected peers populate.
    pub(super) fn bind(&self, sources: Vec<DownloadSource>) -> Vec<Arc<DownloadSource>> {
        let mut sessions = self.sessions.iter();
        sources
            .into_iter()
            .map(|source| {
                let session = (source.size > 0)
                    .then(|| sessions.next().expect("every nonempty source has a lease"));
                match session.and_then(|s| s.session.merkle.as_ref()) {
                    Some(tree) => Arc::new(DownloadSource {
                        proof: super::PieceProof::Merkle(tree.clone()),
                        ..source
                    }),
                    None => Arc::new(source),
                }
            })
            .collect()
    }

    pub(super) fn peer_counters(&self) -> Vec<Arc<std::sync::atomic::AtomicUsize>> {
        self.sessions
            .iter()
            .map(|sub| sub.session.peers.clone())
            .collect()
    }

    pub(super) fn web_downloads(&self) -> super::web::WebDownloads {
        super::web::WebDownloads::new(
            self.sessions
                .iter()
                .map(|slot| slot.session.web.clone())
                .collect(),
        )
    }

    pub(super) fn web_payload(&self, origin: usize, count: u64) {
        self.sessions[origin].session.account.received(count);
    }
    pub(super) async fn offer(
        &self,
        origin: usize,
        source: &Arc<DownloadSource>,
        index: u32,
        output: &OutputFile,
        whole: Option<Arc<Vec<u8>>>,
    ) -> Result<()> {
        let sub = &self.sessions[origin];
        sub.session
            .demand
            .send_if_modified(|jobs| jobs.get_mut(&sub.job).is_some_and(|bits| bits.clear(index)));
        // Already complete at the first offer (restored or one-piece file):
        // publication owns the initial announcement. A transient HAVE here
        // would force legacy peers off unrelated in-flight file requests.
        if output.bytes_verified == source.size as u64 && !sub.file.initialized() {
            return Ok(());
        }
        let (range, _) = source.map.file_slice(index);
        let boundary = range.end - range.start != u64::from(source.map.piece_size(index));
        let whole = if boundary {
            // A restored/reused fragment alone is never a complete offer.
            let Some(bytes) = whole else {
                return Ok(());
            };
            Some(bytes)
        } else {
            None
        };
        let file = sub
            .file
            .get_or_try_init(|| async { output.upload_file().await.map(Arc::new) })
            .await?;
        sub.session
            .staged
            .offer(sub.job, index, source.clone(), file.clone(), whole);
        Ok(())
    }

    pub(super) fn verified(&self, origin: usize, count: u64) {
        let file = &self.sessions[origin];
        file.session.account.verified(file.offset, file.job, count);
    }
    pub(super) fn restored(&self, origin: usize, count: u64) {
        if let Some(file) = self.sessions.get(origin) {
            file.session.account.restored(file.offset, count);
        }
    }
    pub(super) fn published(&self, origin: usize, count: u64) {
        if let Some(file) = self.sessions.get(origin) {
            // A sibling version may keep this job alive. Its published
            // counterpart is now governed by the ordinary seed view.
            if file.file.initialized() {
                file.session.staged.revoke(file.job);
            }
            file.session.account.published(file.offset, count);
        }
    }
    pub(super) async fn admit(&self) -> Result<Vec<OwnedSemaphorePermit>> {
        let mut permits = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            permits.push(slot.clone().acquire_owned().await?);
        }
        Ok(permits)
    }
    pub(super) fn windows(
        &self,
        sources: &[Arc<DownloadSource>],
        files: &[OutputFile],
    ) -> Vec<Window> {
        self.sessions
            .iter()
            .zip(sources)
            .enumerate()
            .map(|(position, (subscription, source))| {
                let session = &subscription.session;
                let pieces = source.map.pieces();
                let mut wanted = Bitfield::empty(source.proof.count());
                for index in pieces.clone() {
                    if !files[position].covers(source.map.file_slice(index).0) {
                        wanted.mark(index);
                    }
                }
                session.demand.send_modify(|jobs| {
                    jobs.insert(subscription.job, wanted);
                });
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
                    deferred: VecDeque::new(),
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
    deferred: VecDeque<u32>,
    active: Vec<(u32, oneshot::Receiver<Result<Piece>>)>,
}

impl Window {
    pub(super) fn active_ranges(&self, source: &DownloadSource) -> Vec<Range<u64>> {
        self.active
            .iter()
            .map(|(index, _)| source.map.file_slice(*index).0)
            .filter(|range| !range.is_empty())
            .collect()
    }

    pub(super) async fn fill(
        &mut self,
        source: &Arc<DownloadSource>,
        file: &OutputFile,
        avoid: &[Range<u64>],
    ) -> Result<()> {
        let missing = |index| !file.covers(source.map.file_slice(index).0);
        let overlaps_avoid = |index: u32| {
            let slice = source.map.file_slice(index).0;
            avoid
                .iter()
                .any(|busy| slice.start < busy.end && busy.start < slice.end)
        };
        let next = {
            let offers = self.offers.borrow_and_update();
            if offers.has_changed() {
                let (first, last) = source.map.pieces().into_inner();
                self.remaining = (self.split..=last).chain(first..self.split);
                self.deferred.clear();
            }
            // Keep slow and partial pieces while a peer advertises them.
            // A verified boundary can also serve later files offline.
            let available = |index| offers.contains(index) || self.verified.contains(index);
            self.active.retain(|(index, reply)| {
                missing(*index) && (!reply.is_empty() || available(*index))
            });
            let needed = piece_slots(source.map.piece_size(*source.map.pieces().start()))
                .saturating_sub(self.active.len());
            if needed == 0 {
                Vec::new()
            } else {
                let mut picked = Vec::with_capacity(needed);
                let mut still_deferred = VecDeque::new();
                // 1. Re-check previously deferred overlapping pieces that may now be free.
                while let Some(index) = self.deferred.pop_front() {
                    if !available(index)
                        || !missing(index)
                        || self.active.iter().any(|(active, _)| *active == index)
                        || picked.contains(&index)
                    {
                        continue;
                    }
                    if picked.len() < needed && !overlaps_avoid(index) {
                        picked.push(index);
                    } else {
                        still_deferred.push_back(index);
                    }
                }
                // 2. Advance the O(1) amortized cursor without rescanning completed pieces.
                while picked.len() < needed {
                    let Some(index) = self.remaining.next() else {
                        break;
                    };
                    if !available(index)
                        || !missing(index)
                        || self.active.iter().any(|(active, _)| *active == index)
                        || picked.contains(&index)
                    {
                        continue;
                    }
                    if !overlaps_avoid(index) {
                        picked.push(index);
                    } else {
                        still_deferred.push_back(index);
                    }
                }
                // 3. Endgame fallback: only when no non-overlapping work is
                //    in flight (`self.active.is_empty()`) and none was picked,
                //    take a single overlapping piece so this swarm never stalls
                //    behind a slow peer while limiting duplicate bandwidth.
                if self.active.is_empty()
                    && picked.is_empty()
                    && let Some(index) = still_deferred.pop_front()
                {
                    picked.push(index);
                }
                self.deferred = still_deferred;
                picked
            }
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
            local_hints: Default::default(),
            web_seeds: Default::default(),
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
            std::num::NonZeroU16::new(6881),
        );
        let transfers: Vec<_> = (1..=17)
            .map(|id| {
                let mut sources = [source(id), source(18)];
                if reverse && id % 2 == 0 {
                    sources.reverse();
                }
                pool.open(&sources, 0)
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

#[tokio::test]
async fn busy_swarm_receives_new_public_contacts_once_in_join_order() -> Result<()> {
    use crate::bep::bep_0003::metainfo::FileEntry;
    use crate::torrent::{Metainfo, Verification};
    use futures::FutureExt;
    let source = |port: u16| {
        let meta = Metainfo {
            local_hints: Default::default(),
            web_seeds: Default::default(),
            info_hash: [42; 20],
            name: "file".into(),
            piece_length: 4,
            tracker_url_tiers: vec![vec![format!("http://127.0.0.1:{port}/announce")]],
            info_dict_bytes: b"de".to_vec(),
            file_metas: vec![FileEntry::new(0, "file".into(), 4, Default::default())],
            verification: Verification::V1(vec![[0; 20]]),
        };
        let peer = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        DownloadSource::select(&meta, 0)
            .unwrap()
            .with_direct(Some(Arc::new(PeerHints::from(([42; 20], vec![peer])))))
    };
    let (updates, contacts) = Contacts::watch(&source(1));
    let (commands, mut receive) = mpsc::channel(1);
    commands.send(SwarmCommand::Shutdown).await?;
    let forward = contacts.forward(commands);
    tokio::pin!(forward);
    for (port, new) in [(2, true), (3, true), (1, false), (2, false)] {
        let changed = updates.send_if_modified(|seen| seen.include(&source(port)));
        assert_eq!(changed, new);
        assert!(forward.as_mut().now_or_never().is_none());
    }
    assert!(matches!(receive.recv().await, Some(SwarmCommand::Shutdown)));
    assert!(forward.as_mut().now_or_never().is_none());
    let SwarmCommand::Contacts(peers, tiers) = receive.try_recv()? else {
        panic!("expected a discovery update")
    };
    assert_eq!(
        peers
            .iter()
            .map(|(addr, _)| addr.port())
            .collect::<Vec<_>>(),
        [2, 3]
    );
    assert_eq!(
        tiers.into_tiers(),
        [
            vec!["http://127.0.0.1:2/announce"],
            vec!["http://127.0.0.1:3/announce"]
        ]
    );
    assert!(receive.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn window_fill_avoids_other_swarm_inflight_ranges_and_falls_back_in_endgame() -> Result<()> {
    use crate::bep::bep_0003::metainfo::FileEntry;
    use crate::torrent::{Metainfo, Verification};

    let meta = Metainfo {
        local_hints: Default::default(),
        web_seeds: Default::default(),
        info_hash: [7; 20],
        name: "file".into(),
        piece_length: 4,
        tracker_url_tiers: Vec::new(),
        info_dict_bytes: b"de".to_vec(),
        file_metas: vec![FileEntry::new(0, "file".into(), 24, Default::default())],
        verification: Verification::V1(vec![[0; 20]; 6]),
    };
    let source = Arc::new(DownloadSource::select(&meta, 0)?);
    let dir = tempfile::tempdir()?;
    let target = dir.path().join("file.bin");
    let file = OutputFile::temporary(&target, 24).await?;

    let (tx, mut rx) = mpsc::channel(16);
    let all_available = Bitfield::from_indices(6, &[0, 1, 2, 3, 4, 5]);
    let (_offer_tx, offers) = watch::channel(all_available);
    let mut window = Window {
        offers,
        verified: VerifiedPieces::new(6),
        split: 0,
        sender: tx,
        remaining: (0..=5).chain(0..0),
        deferred: VecDeque::new(),
        active: Vec::new(),
    };

    // Another swarm is already downloading bytes [0..8) (pieces 0 and 1).
    // Window should pick non-overlapping pieces [2, 3, 4, 5] first!
    window.fill(&source, &file, &[0..4, 4..8]).await?;
    let mut requested = Vec::new();
    while let Ok(interest) = rx.try_recv() {
        requested.push(interest.index);
    }
    assert_eq!(requested, vec![2, 3, 4, 5]);

    // While non-overlapping work is still active, do NOT duplicate overlapping pieces.
    let mut file_endgame = OutputFile::temporary(&target, 24).await?;
    file_endgame.write(8, &[0u8; 16]).await?; // pieces 2..5 already verified
    let (_hold_tx, hold_rx) = oneshot::channel();
    window.active = vec![(0, hold_rx)];
    window.remaining = (0..=5).chain(0..0);
    window.deferred.clear();
    window.fill(&source, &file_endgame, &[0..4, 4..8]).await?;
    assert!(
        rx.try_recv().is_err(),
        "must not schedule overlapping piece while another piece is active"
    );

    // True endgame fallback: when `active` is empty and multiple remaining pieces
    // overlap `avoid` (both 0 and 1), schedule at most ONE overlapping piece at a time.
    window.active.clear();
    window.remaining = (0..=5).chain(0..0);
    window.deferred.clear();
    window.fill(&source, &file_endgame, &[0..4, 4..8]).await?;
    let mut endgame_first = Vec::new();
    while let Ok(interest) = rx.try_recv() {
        endgame_first.push(interest.index);
    }
    assert_eq!(endgame_first, vec![0]);

    // After the first overlapping piece completes, the second remains eligible.
    file_endgame.write(0, &[0u8; 4]).await?;
    window.active.clear();
    window.fill(&source, &file_endgame, &[0..4, 4..8]).await?;
    let mut endgame_second = Vec::new();
    while let Ok(interest) = rx.try_recv() {
        endgame_second.push(interest.index);
    }
    assert_eq!(endgame_second, vec![1]);
    Ok(())
}
