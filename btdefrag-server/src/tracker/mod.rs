//! Shared announce data and transport selection.
pub mod extra;
mod failures;
pub(crate) use failures::TrackerProblem;
pub use failures::sanitize_tracker_url;
use failures::{Cooldowns, FailedRound};

pub use extra::{
    DEFAULT_REFRESH_INTERVAL, ExtraTrackerSnapshot, ExtraTrackerSourceStatus, ExtraTrackers,
    HttpTrackerListFeed, ParsedTrackerList, TrackerListFeed, TrackerListUrl,
};

use crate::bep::bep_0003::http::{AnnounceQuery, HttpTrackerClient};
use crate::bep::bep_0007::AnnounceSources;
use crate::bep::bep_0012::AnnounceList;
use crate::bep::bep_0015::UdpTrackerClient;
use crate::bep::bep_0025::CacheLookup;
use crate::bep::bep_0027::{PeerScope, TrackerAccess};
use crate::bep::bep_0031::{RetryAt, RetryPolicy, TrackerQuery};
use crate::bep::bep_0037::AnonymousProxy;
use crate::bep::bep_0048::{Scrape, ScrapeReport};
use anyhow::Result;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::sync::watch;

const EXTRA_CONCURRENCY: usize = 8;
const EXTRA_ANNOUNCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AnnounceEvent {
    Started,
    Stopped,
    Completed,
    None,
    /// BEP 21: partial seed — sent on every announce while peer is upload-only.
    Paused,
}

impl AnnounceEvent {
    fn registered_only(self) -> bool {
        matches!(self, Self::Completed | Self::Stopped)
    }
}

#[derive(Debug)]
pub struct AnnounceRequest {
    pub tracker_url: String,
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: AnnounceEvent,
    pub compact: bool,
    /// BEP 7: 32-bit key for tracker correlation across address families.
    pub key: u32,
    /// Number of peers desired. `None` omits the parameter (tracker decides).
    pub numwant: Option<u32>,
}

/// Both counts come from the same tracker response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Population {
    pub seeders: u32,
    pub leechers: u32,
}

#[derive(Debug)]
pub struct AnnounceResponse {
    pub population: Option<Population>,
    pub interval: Option<std::num::NonZeroU32>,
    pub peers: Vec<SocketAddr>,
    pub identities: crate::bep::bep_0023::PeerIdentities,
    pub warning_message: Option<String>,
    pub tracker_id: Option<String>,
    pub external_ip: Option<IpAddr>,
}

/// A private change is delivered before the new tracker is contacted.
pub enum Announcement {
    TrackerChanged,
    Response {
        tier: usize,
        response: AnnounceResponse,
    },
}

/// One torrent's tracker identity and tier order, shared across announce rounds.
pub struct TrackerSession {
    client: Arc<TrackerClient>,
    list: AnnounceList,
    active: Option<(usize, String)>,
    active_original: Option<String>,
    cache: Option<SocketAddr>,
    extra_registered: HashMap<String, String>,
    access: TrackerAccess,
    peers: PeerScope,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    port: Option<std::num::NonZeroU16>,
    left: u64,
    /// BEP 7 correlation key, stable across rounds and address families.
    key: u32,
}

impl TrackerSession {
    pub fn observations(&self) -> crate::bep::bep_0024::ExternalIpConsensus {
        self.client.observations()
    }

    pub fn new(
        client: Arc<TrackerClient>,
        list: AnnounceList,
        access: TrackerAccess,
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        port: Option<std::num::NonZeroU16>,
        left: u64,
    ) -> Self {
        Self {
            // Keep one opaque ID through this tracker session, including stop.
            peer_id: if client.anonymous_mode() {
                rand::random()
            } else {
                peer_id
            },
            port: port.filter(|_| !client.anonymous_mode()),
            client,
            list,
            active: None,
            active_original: None,
            cache: None,
            extra_registered: HashMap::new(),
            peers: access.bind_inbound().unwrap_or_default(),
            access,
            info_hash,
            left,
            key: rand::random(),
        }
    }

    pub(crate) fn additional_trackers(&mut self, extra: crate::bep::bep_0012::TrackerTiers) {
        if self.access.allows_public_sources() {
            self.list.append(extra);
        }
    }

    pub fn url_count(&self) -> usize {
        self.list.url_count()
    }

    /// Bind a queued dial to the tracker that supplied its peer address.
    pub(crate) fn bind_outbound(&self) -> Option<PeerScope> {
        (!self.access.allows_public_sources()).then(|| self.peers.clone())
    }

    pub fn peer_task<F: Future>(
        &self,
        task: F,
    ) -> impl Future<Output = Option<F::Output>> + use<F> {
        let peers = self.peers.clone();
        async move { peers.run(task).await }
    }

    /// Explicit announces include metadata discovery and shutdown. Regular
    /// swarm announces are driven by TrackerSchedule without blocking peer I/O.
    pub fn announce(
        &mut self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
    ) -> impl futures::Stream<Item = Announcement> + '_ {
        let mut contacts = self.all_contacts(event, uploaded, downloaded, self.left);
        async_stream::stream! {
            use futures::StreamExt;
            while let Some(contact) = contacts.next().await {
                if let Some(notice) = self.apply(contact) {
                    yield notice;
                }
            }
        }
    }

    pub(crate) fn event(&self) -> AnnounceEvent {
        if self.active.is_some() {
            AnnounceEvent::None
        } else {
            AnnounceEvent::Started
        }
    }

    pub(crate) async fn stop(&mut self, uploaded: u64, downloaded: u64, left: Option<u64>) {
        self.notify(
            AnnounceEvent::Stopped,
            uploaded,
            downloaded,
            left.unwrap_or(self.left),
        )
        .await;
    }

    async fn notify(&self, event: AnnounceEvent, uploaded: u64, downloaded: u64, left: u64) {
        use futures::StreamExt;
        if self.active.is_none() && self.cache.is_none() && self.extra_registered.is_empty() {
            return;
        }
        let mut contacts = self.all_contacts(event, uploaded, downloaded, left);
        // Shutdown is best effort. A lost UDP reply must not hold a stopped
        // swarm through the full retransmission schedule.
        let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, async {
            while contacts.next().await.is_some() {}
        })
        .await;
    }

    fn apply(&mut self, contact: Contact) -> Option<Announcement> {
        Some(match contact {
            Contact::Wait(_) | Contact::Registering(_) => return None,
            Contact::Cache { address, response } => {
                self.cache = Some(address);
                Announcement::Response {
                    tier: self.list.url_count(),
                    response,
                }
            }
            Contact::ExtraAccepted {
                original,
                url,
                response,
            } => {
                if self.active_original.as_deref() != Some(original.as_str()) {
                    self.extra_registered.insert(original, url);
                }
                Announcement::Response {
                    tier: self.list.url_count(),
                    response,
                }
            }
            Contact::ExtraRetired(_) | Contact::ExtraObsolete(_) => return None,
            Contact::Changed(scope) => {
                self.peers = scope;
                self.active = None;
                self.active_original = None;
                Announcement::TrackerChanged
            }
            Contact::Accepted {
                tier,
                original,
                url,
                response,
            } => {
                self.list.succeeded(tier, &original);
                self.extra_registered.remove(&original);
                self.active = Some((tier, url));
                self.active_original = Some(original);
                Announcement::Response { tier, response }
            }
        })
    }

    /// Freeze this announce round's counters and identity before resolving
    /// destinations. The same request policy applies to trackers and caches.
    fn requests(
        &self,
        uploaded: u64,
        downloaded: u64,
        left: u64,
    ) -> impl Fn(String, AnnounceEvent) -> AnnounceRequest + use<> {
        let (info_hash, peer_id, port, key) = (
            self.info_hash,
            self.peer_id,
            self.port.map_or(0, std::num::NonZeroU16::get),
            self.key,
        );
        move |tracker_url, event| AnnounceRequest {
            tracker_url,
            info_hash,
            peer_id,
            port,
            uploaded,
            downloaded,
            left,
            event,
            compact: true,
            key,
            numwant: Some(200),
        }
    }

    /// Cache requests are a separate public discovery source. They never
    /// promote a URL into the torrent's tiers or inherit the tier's passkey.
    fn cache_contacts(
        &self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
    ) -> futures::stream::BoxStream<'static, Contact> {
        use futures::StreamExt;
        let client = self.client.clone();
        let last = self.cache;
        let request_for = self.requests(uploaded, downloaded, left);
        let info_hash = self.info_hash;
        async_stream::stream! {
            let address = if event.registered_only() {
                last
            } else {
                client.discover_cache().await
            };
            let Some(address) = address else {
                yield Contact::Wait(RetryAt::after(60));
                return;
            };
            // BEP 25 supplies an IP, with no path or port. Start a fresh
            // BEP 3 HTTP announce at that exact address, without redirects.
            let url = format!("http://{address}/announce");
            let query = client.retries.announce(&url, info_hash);
            if let Some(at) = query.deferred().await {
                yield Contact::Wait(at);
                return;
            }
            let event = match event {
                AnnounceEvent::Started | AnnounceEvent::None if Some(address) == last => {
                    AnnounceEvent::None
                }
                AnnounceEvent::Started | AnnounceEvent::None => AnnounceEvent::Started,
                other => other,
            };
            let request = request_for(url, event);
            let registration = Registration::from(event);
            if event == AnnounceEvent::Started {
                yield Contact::Registering(registration.clone());
            }
            yield match client.announce(&request, true, &query, &registration).await {
                Ok(response) => Contact::Cache { address, response },
                Err(_) => Contact::Wait(
                    query
                        .deferred()
                        .await
                        .unwrap_or_else(|| RetryAt::after(DEFAULT_INTERVAL)),
                ),
            };
        }
        .boxed()
    }

    fn cache_enabled(&self) -> bool {
        self.client.caches.is_some() && self.access.allows_public_sources()
    }

    fn extra_enabled(&self) -> bool {
        self.client.extra_trackers.is_some() && self.access.allows_public_sources()
    }

    /// True while BEP 12 owns announcements for `url`: either `url` is the currently active
    /// ordinary tracker, or an initial ordinary round is in flight and `url` is in tier 0.
    fn ordinary_covers(&self, url: &str, tiers_busy: bool) -> bool {
        if self.active_original.as_deref() == Some(url) {
            return true;
        }
        self.active_original.is_none() && tiers_busy && self.list.in_first_tier(url)
    }

    async fn stop_extra_urls(&self, urls: Vec<String>, uploaded: u64, downloaded: u64, left: u64) {
        use futures::StreamExt;
        if urls.is_empty() {
            return;
        }
        let client = self.client.clone();
        let request_for = self.requests(uploaded, downloaded, left);
        let info_hash = self.info_hash;
        let tasks = futures::stream::iter(urls.into_iter().map(move |url| {
            let client = client.clone();
            let request = request_for(url, AnnounceEvent::Stopped);
            async move {
                let query = client.retries.announce(&request.tracker_url, info_hash);
                if query.deferred().await.is_some() {
                    return;
                }
                let registration = Registration::default();
                let _ = client
                    .announce(&request, false, &query, &registration)
                    .await;
            }
        }))
        .buffer_unordered(EXTRA_CONCURRENCY);
        let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, tasks.for_each(|()| async {})).await;
    }

    /// Announce an explicit batch of pulled public tracker URLs concurrently (used by
    /// trackerless magnet discovery with per-batch time budgets).
    pub(crate) fn announce_extra_batch(
        &mut self,
        urls: Vec<String>,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
    ) -> impl futures::Stream<Item = Announcement> + '_ {
        let left = self.left;
        let futures: Vec<_> = urls
            .into_iter()
            .filter(|url| !self.list.contains(url))
            .map(|url| {
                let per_event = self.extra_event_for(&url, event);
                let registration = Registration::from(per_event);
                self.extra_endpoint_future(url, per_event, uploaded, downloaded, left, registration)
            })
            .collect();
        async_stream::stream! {
            use futures::StreamExt;
            let mut stream = futures::stream::iter(futures).buffer_unordered(EXTRA_CONCURRENCY);
            while let Some(outcome) = stream.next().await {
                if let ExtraOutcome::Accepted { original, url, response } = outcome
                    && let Some(notice) = self.apply(Contact::ExtraAccepted { original, url, response })
                {
                    yield notice;
                }
            }
        }
    }

    fn extra_event_for(&self, original: &str, event: AnnounceEvent) -> AnnounceEvent {
        let registered = self.extra_registered.contains_key(original);
        match event {
            AnnounceEvent::Started | AnnounceEvent::None if registered => AnnounceEvent::None,
            AnnounceEvent::Started | AnnounceEvent::None => AnnounceEvent::Started,
            other => other,
        }
    }

    /// Announce one pulled public tracker endpoint independently of BEP 12 tiers.
    fn extra_endpoint_future(
        &self,
        original: String,
        per_tracker_event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
        registration: Registration,
    ) -> futures::future::BoxFuture<'static, ExtraOutcome> {
        let client = self.client.clone();
        let request_for = self.requests(uploaded, downloaded, left);
        let info_hash = self.info_hash;
        let active_url = self.extra_registered.get(&original).cloned();
        Box::pin(async move {
            if per_tracker_event.registered_only() {
                let Some(url) = active_url else {
                    return ExtraOutcome::Failed {
                        original,
                        retry: RetryAt::after(DEFAULT_INTERVAL),
                    };
                };
                let query = client.retries.announce(&url, info_hash);
                if let Some(at) = query.deferred().await {
                    return ExtraOutcome::Failed {
                        original,
                        retry: at,
                    };
                }
                let request = request_for(url, per_tracker_event);
                return match client
                    .announce(&request, false, &query, &registration)
                    .await
                {
                    Ok(response) => ExtraOutcome::Accepted {
                        original,
                        url: request.tracker_url,
                        response,
                    },
                    Err(_) => ExtraOutcome::Failed {
                        original,
                        retry: query
                            .deferred()
                            .await
                            .unwrap_or_else(|| RetryAt::after(DEFAULT_INTERVAL)),
                    },
                };
            }

            if AnnounceQuery::try_from(original.as_str()).is_err() {
                return ExtraOutcome::Failed {
                    original,
                    retry: RetryAt::Never,
                };
            }
            let targets = client.endpoints(&original, false).await;
            let mut earliest = if targets.is_empty() {
                RetryAt::after(DEFAULT_INTERVAL)
            } else {
                RetryAt::Never
            };
            for tracker_url in targets {
                let query = client.retries.announce(&tracker_url, info_hash);
                if let Some(at) = query.deferred().await {
                    earliest = earliest.min(at);
                    continue;
                }
                let request = request_for(tracker_url, per_tracker_event);
                match client
                    .announce(&request, false, &query, &registration)
                    .await
                {
                    Ok(response) => {
                        return ExtraOutcome::Accepted {
                            original,
                            url: request.tracker_url,
                            response,
                        };
                    }
                    Err(_) => {
                        let retry = query
                            .deferred()
                            .await
                            .unwrap_or_else(|| RetryAt::after(DEFAULT_INTERVAL));
                        earliest = earliest.min(retry);
                    }
                }
            }
            ExtraOutcome::Failed {
                original,
                retry: earliest,
            }
        })
    }

    fn extra_contacts(
        &self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
    ) -> futures::stream::BoxStream<'static, Contact> {
        use futures::StreamExt;
        let urls: Vec<String> = if event.registered_only() {
            self.extra_registered
                .keys()
                .filter(|url| self.active_original.as_deref() != Some(url.as_str()))
                .cloned()
                .collect()
        } else if let Some(extra) = &self.client.extra_trackers {
            extra
                .tracker_urls()
                .into_iter()
                .filter(|url| self.active_original.as_deref() != Some(url.as_str()))
                .collect()
        } else {
            Vec::new()
        };
        let futures: Vec<_> = urls
            .into_iter()
            .map(|url| {
                let per_event = self.extra_event_for(&url, event);
                let registration = Registration::from(per_event);
                self.extra_endpoint_future(url, per_event, uploaded, downloaded, left, registration)
            })
            .collect();
        futures::stream::iter(futures)
            .buffer_unordered(EXTRA_CONCURRENCY)
            .filter_map(|outcome| async move {
                match outcome {
                    ExtraOutcome::Accepted {
                        original,
                        url,
                        response,
                    } => Some(Contact::ExtraAccepted {
                        original,
                        url,
                        response,
                    }),
                    ExtraOutcome::Failed { .. } => None,
                }
            })
            .boxed()
    }

    fn all_contacts(
        &self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
    ) -> futures::stream::BoxStream<'static, Contact> {
        use futures::StreamExt;
        let mut combined =
            self.contacts(event, uploaded, downloaded, left, 0, Cooldowns::default());
        if self.cache_enabled() && (!event.registered_only() || self.cache.is_some()) {
            combined = futures::stream::select(
                combined,
                self.cache_contacts(event, uploaded, downloaded, left),
            )
            .boxed();
        }
        if self.extra_enabled() && (!event.registered_only() || !self.extra_registered.is_empty()) {
            combined = futures::stream::select(
                combined,
                self.extra_contacts(event, uploaded, downloaded, left),
            )
            .boxed();
        }
        combined
    }

    fn contacts(
        &self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
        start: usize,
        cooldowns: Cooldowns,
    ) -> futures::stream::BoxStream<'static, Contact> {
        use futures::StreamExt;
        let access = self.access.clone();
        let client = self.client.clone();
        let mut peers = self.peers.clone();
        let endpoints = if event.registered_only() {
            self.active.iter().cloned().collect()
        } else {
            self.list.after(start)
        };
        let request_for = self.requests(uploaded, downloaded, left);
        let info_hash = self.info_hash;
        async_stream::stream! {
            let mut round = access.begin().await;
            let changed_elsewhere = round.participate(&mut peers);
            if changed_elsewhere {
                yield Contact::Changed(peers.clone());
            }
            // A concurrent private session already tried the alternatives.
            let current_only = changed_elsewhere || event.registered_only();
            let mut earliest = RetryAt::Never;
            let mut failures = FailedRound::default();
            for (tier, original) in round.candidates(endpoints, current_only) {
                // Reject conflicting metainfo parameters before DNS lookup or
                // expiring the private peer scope for this candidate.
                if AnnounceQuery::try_from(original.as_str()).is_err() {
                    continue;
                }
                let targets = client.endpoints(&original, round.is_private() || current_only).await;
                if targets.is_empty() {
                    earliest = earliest.min(RetryAt::after(DEFAULT_INTERVAL));
                }
                for tracker_url in targets {
                    let query = client.retries.announce(&tracker_url, info_hash);
                    if let Some(at) = cooldowns.deferred(&query).await {
                        earliest = earliest.min(at);
                        continue;
                    }
                    round.select(&tracker_url).await;
                    if round.participate(&mut peers) {
                        yield Contact::Changed(peers.clone());
                    }
                    let request = request_for(tracker_url, event);
                    let registration = Registration::from(event);
                    if event == AnnounceEvent::Started {
                        yield Contact::Registering(registration.clone());
                    }
                    let started = tokio::time::Instant::now();
                    match client.announce(&request, round.is_private(), &query, &registration).await {
                        Ok(response) => {
                            cooldowns.reset(&query);
                            failures.report(info_hash, event, Some(tier), earliest);
                            yield Contact::Accepted { tier, original, url: request.tracker_url, response };
                            return;
                        }
                        Err(error) => {
                            let elapsed = started.elapsed();
                            let retry = cooldowns.failed(&query).await;
                            earliest = earliest.min(retry);
                            failures.record(tier, &request.tracker_url, &error, retry, elapsed);
                            // A closing swarm may collect this reply but must
                            // never continue into another candidate.
                            if event == AnnounceEvent::Started {
                                yield Contact::Registering(Registration::default());
                            }
                        }
                    }
                }
            }
            failures.report(info_hash, event, None, earliest);
            yield Contact::Wait(earliest);
        }
        .boxed()
    }
}

pub(crate) const DEFAULT_INTERVAL: u32 = 1800;
const SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// One started request, shared by its network routes. A UDP connection ID
/// alone carries no torrent or peer identity and requires no terminal event.
#[derive(Clone, Default)]
pub(crate) struct Registration(Option<watch::Sender<Receipt>>);

#[derive(Default)]
struct Receipt {
    submitted: bool,
    accepted: bool,
    closing: bool,
}

impl Receipt {
    fn close(&mut self) -> bool {
        self.closing = self.submitted;
        self.closing
    }

    fn settled(&self) -> bool {
        self.closing && self.accepted
    }
}

impl From<AnnounceEvent> for Registration {
    fn from(event: AnnounceEvent) -> Self {
        Self((event == AnnounceEvent::Started).then(|| watch::channel(Receipt::default()).0))
    }
}

impl Registration {
    pub(crate) fn submitted(&self) {
        if let Some(start) = &self.0 {
            start.send_modify(|receipt| receipt.submitted = true);
        }
    }

    /// Preserve all route responses during a normal BEP 7 round. When a
    /// swarm closes, one successful started reply settles the registration,
    /// even if it arrived before shutdown and a sibling is still connecting.
    pub(crate) async fn route(
        &self,
        request: impl Future<Output = Result<AnnounceResponse>>,
    ) -> Result<AnnounceResponse> {
        let Some(start) = &self.0 else {
            return request.await;
        };
        let mut replies = start.subscribe();
        tokio::select! {
            biased;
            reply = request => {
                if reply.is_ok() {
                    start.send_modify(|receipt| receipt.accepted = true);
                }
                reply
            }
            _ = replies.wait_for(Receipt::settled) => {
                anyhow::bail!("another route acknowledged the tracker registration")
            }
        }
    }

    fn begin_settlement(self) -> bool {
        self.0
            .is_some_and(|start| start.send_if_modified(Receipt::close))
    }
}

/// A tracker switch is delivered before the next HTTP or UDP attempt.
/// Unlike a spawned task this stream cannot race ahead of swarm cleanup.
enum Contact {
    Registering(Registration),
    Wait(RetryAt),
    Changed(PeerScope),
    Cache {
        address: SocketAddr,
        response: AnnounceResponse,
    },
    ExtraAccepted {
        original: String,
        url: String,
        response: AnnounceResponse,
    },
    ExtraRetired(Vec<String>),
    ExtraObsolete(String),
    Accepted {
        tier: usize,
        original: String,
        url: String,
        response: AnnounceResponse,
    },
}

enum ExtraOutcome {
    Accepted {
        original: String,
        url: String,
        response: AnnounceResponse,
    },
    Failed {
        original: String,
        retry: RetryAt,
    },
}

/// A cache discovery or announce can be slow. Each schedule owns its
/// pending transport and deadline independently, across peer events.
#[derive(Default)]
pub(crate) struct TrackerSchedule {
    completed: bool,
    cooldowns: Cooldowns,
    tiers: Schedule,
    cache: Schedule,
    extra: ExtraSchedule,
}

impl TrackerSchedule {
    /// A fast transfer can finish while the tracker is acknowledging
    /// started. Drain only that exchange, never start a new announce.
    pub(crate) async fn settle(&mut self, session: &mut TrackerSession) {
        let (tier, cache, (extras, retired_originals, mut retired_urls)) = tokio::join!(
            self.tiers.receipt(),
            self.cache.receipt(),
            self.extra.settle(session),
        );
        for orig in retired_originals {
            if let Some(active_url) = session.extra_registered.remove(&orig) {
                retired_urls.push(active_url);
            }
        }
        for contact in [tier, cache].into_iter().flatten().chain(extras) {
            session.apply(contact);
        }
        if !retired_urls.is_empty() {
            session
                .stop_extra_urls(retired_urls, 0, 0, session.left)
                .await;
        }
    }

    /// Completion is an event, independent of the next periodic deadline.
    /// A pending private round can hold the selection lock. Release it
    /// before contacting the accepted endpoints with their same identity.
    pub(crate) async fn complete(
        &mut self,
        session: &mut TrackerSession,
        uploaded: u64,
        downloaded: u64,
    ) {
        if self.completed {
            return;
        }
        self.settle(session).await;
        if session.active.is_none()
            && session.cache.is_none()
            && session.extra_registered.is_empty()
        {
            return;
        }
        self.completed = true;
        for schedule in [&mut self.tiers, &mut self.cache] {
            if schedule.pending.take().is_some() {
                schedule.deadline = Some(RetryAt::after(DEFAULT_INTERVAL));
            }
        }
        self.extra.reset_running();
        session
            .notify(AnnounceEvent::Completed, uploaded, downloaded, 0)
            .await;
    }

    #[cfg(test)]
    pub(crate) async fn due(&mut self, session: &TrackerSession) {
        self.tiers.due(session, session.list.depth()).await;
    }

    pub(crate) async fn next(
        &mut self,
        session: &mut TrackerSession,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: Option<u64>,
    ) -> Option<Announcement> {
        let left = left.unwrap_or(session.left);
        loop {
            let tiers_busy = self.tiers.pending.is_some()
                || (self.tiers.deadline.is_none() && session.list.depth() > 0);
            let result = tokio::select! {
                value = self.tiers.next(session, session.list.depth(), |start| session.contacts(event, uploaded, downloaded, left, start, self.cooldowns.clone())) => value,
                value = self.cache.next(session, 0, |_| session.cache_contacts(event, uploaded, downloaded, left)), if session.cache_enabled() => value,
                value = self.extra.next(session, event, uploaded, downloaded, left, tiers_busy), if session.extra_enabled() => value,
            };
            match result {
                Some(Contact::ExtraRetired(originals)) => {
                    for orig in originals {
                        if let Some(active_url) = session.extra_registered.remove(&orig) {
                            self.extra.pending_stops.push(active_url);
                        }
                    }
                    continue;
                }
                Some(Contact::ExtraObsolete(url)) => {
                    self.extra.pending_stops.push(url);
                    continue;
                }
                other => return other.and_then(|contact| session.apply(contact)),
            }
        }
    }
}

struct RunningExtra {
    original: String,
    registration: Registration,
    future: futures::future::BoxFuture<'static, ExtraOutcome>,
}

/// Poll the first ready `RunningExtra` without moving ownership until completion.
async fn next_running(running: &mut Vec<RunningExtra>) -> Option<ExtraOutcome> {
    std::future::poll_fn(|cx| {
        for index in 0..running.len() {
            if let std::task::Poll::Ready(outcome) = running[index].future.as_mut().poll(cx) {
                running.swap_remove(index);
                return std::task::Poll::Ready(Some(outcome));
            }
        }
        if running.is_empty() {
            std::task::Poll::Ready(None)
        } else {
            std::task::Poll::Pending
        }
    })
    .await
}

/// Independent per-tracker schedule for operator-configured public tracker lists.
/// Holds all pending futures and retirement stops on the struct so `tokio::select!`
/// cancellation never drops submitted work or loses retirement stops.
#[derive(Default)]
struct ExtraSchedule {
    rx: Option<watch::Receiver<Arc<ExtraTrackerSnapshot>>>,
    sync_needed: bool,
    desired: HashSet<String>,
    deadlines: BTreeMap<String, RetryAt>,
    queued: VecDeque<String>,
    queued_urls: HashSet<String>,
    running: Vec<RunningExtra>,
    pending_stops: Vec<String>,
    stop_task: Option<futures::future::BoxFuture<'static, ()>>,
    #[cfg(test)]
    announce_timeout: Option<std::time::Duration>,
}

impl ExtraSchedule {
    fn is_running(&self, url: &str) -> bool {
        self.running.iter().any(|entry| entry.original == url)
    }

    fn slot_timeout(&self) -> std::time::Duration {
        #[cfg(test)]
        if let Some(custom) = self.announce_timeout {
            return custom;
        }
        EXTRA_ANNOUNCE_TIMEOUT
    }

    fn cancel_unsubmitted_removed(&mut self) {
        let desired = &self.desired;
        self.running.retain(|entry| {
            if desired.contains(&entry.original) {
                true
            } else {
                // Keep only already-submitted requests so their reply can be retired with Stopped;
                // drop unsubmitted requests immediately (e.g. before UDP announce is transmitted).
                entry.registration.clone().begin_settlement()
            }
        });
    }

    /// Reconcile the latest registry snapshot, stop polling unsubmitted requests, and drain
    /// only submitted `Started` exchanges plus pending retirement stops within `SHUTDOWN_TIMEOUT`.
    async fn settle(
        &mut self,
        session: &TrackerSession,
    ) -> (Vec<Contact>, Vec<String>, Vec<String>) {
        let retired = if self
            .rx
            .as_ref()
            .is_some_and(|rx| rx.has_changed().unwrap_or(false))
        {
            self.sync(session)
        } else {
            Vec::new()
        };
        self.running
            .retain(|entry| entry.registration.clone().begin_settlement());

        let mut settled = Vec::new();
        let mut stops = std::mem::take(&mut self.pending_stops);
        if let Some(stop_task) = self.stop_task.take() {
            let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, stop_task).await;
        }
        if !self.running.is_empty() {
            let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, async {
                while let Some(outcome) = next_running(&mut self.running).await {
                    match outcome {
                        ExtraOutcome::Accepted {
                            original,
                            url,
                            response,
                        } => {
                            if self.desired.contains(&original) {
                                if let Some(slot) = self.deadlines.get_mut(&original) {
                                    *slot = RetryAt::after(
                                        response
                                            .interval
                                            .map_or(DEFAULT_INTERVAL, std::num::NonZeroU32::get),
                                    );
                                }
                                settled.push(Contact::ExtraAccepted {
                                    original,
                                    url,
                                    response,
                                });
                            } else {
                                stops.push(url);
                            }
                        }
                        ExtraOutcome::Failed { original, retry } => {
                            if let Some(slot) = self.deadlines.get_mut(&original) {
                                *slot = retry;
                            }
                        }
                    }
                }
            })
            .await;
        }
        (settled, retired, stops)
    }

    /// Clear any remaining running futures after `settle()` without penalizing unsubmitted queued URLs.
    fn reset_running(&mut self) {
        for entry in self.running.drain(..) {
            if let Some(deadline) = self.deadlines.get_mut(&entry.original) {
                *deadline = RetryAt::after(DEFAULT_INTERVAL);
            }
        }
    }

    fn sync(&mut self, session: &TrackerSession) -> Vec<String> {
        let Some(rx) = self.rx.as_mut() else {
            return Vec::new();
        };
        let snapshot = rx.borrow_and_update().clone();
        self.desired = snapshot.trackers.iter().cloned().collect();
        self.deadlines.retain(|url, _| self.desired.contains(url));
        self.queued.retain(|url| self.desired.contains(url));
        self.queued_urls.retain(|url| self.desired.contains(url));
        self.cancel_unsubmitted_removed();
        for url in &snapshot.trackers {
            if !self.deadlines.contains_key(url) {
                self.deadlines.insert(url.clone(), RetryAt::after(0));
            }
        }
        self.sync_needed = false;
        session
            .extra_registered
            .keys()
            .filter(|url| {
                !self.desired.contains(*url)
                    && session.active_original.as_deref() != Some(url.as_str())
            })
            .cloned()
            .collect()
    }

    fn is_eligible(&self, session: &TrackerSession, url: &str, tiers_busy: bool) -> bool {
        !self.is_running(url)
            && !self.queued_urls.contains(url)
            && !session.ordinary_covers(url, tiers_busy)
    }

    fn enqueue_due(
        &mut self,
        session: &TrackerSession,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
        tiers_busy: bool,
    ) {
        let now = RetryAt::after(0);
        let due_urls: Vec<String> = self
            .deadlines
            .iter()
            .filter(|(url, deadline)| {
                **deadline <= now && self.is_eligible(session, url, tiers_busy)
            })
            .map(|(url, _)| url.clone())
            .collect();
        for url in due_urls {
            self.queued_urls.insert(url.clone());
            self.queued.push_back(url);
        }
        let slot_timeout = self.slot_timeout();
        while self.running.len() < EXTRA_CONCURRENCY {
            let Some(url) = self.queued.pop_front() else {
                break;
            };
            self.queued_urls.remove(&url);
            if !self.desired.contains(&url) || session.ordinary_covers(&url, tiers_busy) {
                continue;
            }
            let per_event = session.extra_event_for(&url, event);
            let registration = Registration::from(per_event);
            let original = url.clone();
            let inner = session.extra_endpoint_future(
                url.clone(),
                per_event,
                uploaded,
                downloaded,
                left,
                registration.clone(),
            );
            let bounded = Box::pin(async move {
                tokio::time::timeout(slot_timeout, inner)
                    .await
                    .unwrap_or_else(|_| ExtraOutcome::Failed {
                        original: url,
                        retry: RetryAt::after(DEFAULT_INTERVAL),
                    })
            });
            self.running.push(RunningExtra {
                original,
                registration,
                future: bounded,
            });
        }
    }

    fn next_waiting_deadline(&self, session: &TrackerSession, tiers_busy: bool) -> Option<RetryAt> {
        self.deadlines
            .iter()
            .filter(|(url, deadline)| {
                self.is_eligible(session, url, tiers_busy) && !matches!(deadline, RetryAt::Never)
            })
            .map(|(_, deadline)| *deadline)
            .min()
    }

    fn prepare_stop_task(
        &mut self,
        session: &TrackerSession,
        uploaded: u64,
        downloaded: u64,
        left: u64,
    ) {
        if self.stop_task.is_some() || self.pending_stops.is_empty() {
            return;
        }
        let urls = std::mem::take(&mut self.pending_stops);
        let client = session.client.clone();
        let request_for = session.requests(uploaded, downloaded, left);
        let info_hash = session.info_hash;
        self.stop_task = Some(Box::pin(async move {
            use futures::StreamExt;
            let tasks = futures::stream::iter(urls.into_iter().map(move |url| {
                let client = client.clone();
                let request = request_for(url, AnnounceEvent::Stopped);
                async move {
                    let query = client.retries.announce(&request.tracker_url, info_hash);
                    if query.deferred().await.is_some() {
                        return;
                    }
                    let registration = Registration::default();
                    let _ = client
                        .announce(&request, false, &query, &registration)
                        .await;
                }
            }))
            .buffer_unordered(EXTRA_CONCURRENCY);
            let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, tasks.for_each(|()| async {})).await;
        }));
    }

    async fn next(
        &mut self,
        session: &TrackerSession,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
        tiers_busy: bool,
    ) -> Option<Contact> {
        if self.rx.is_none() {
            self.rx = session
                .client
                .extra_trackers
                .as_ref()
                .map(ExtraTrackers::subscribe);
            self.sync_needed = true;
        }
        loop {
            if self.sync_needed
                || self
                    .rx
                    .as_ref()
                    .is_some_and(|rx| rx.has_changed().unwrap_or(false))
            {
                let retired = self.sync(session);
                if !retired.is_empty() {
                    return Some(Contact::ExtraRetired(retired));
                }
            }
            self.prepare_stop_task(session, uploaded, downloaded, left);
            self.enqueue_due(session, event, uploaded, downloaded, left, tiers_busy);

            let has_running = !self.running.is_empty();
            let has_stops = self.stop_task.is_some();
            let wake_deadline = (self.running.len() < EXTRA_CONCURRENCY)
                .then(|| self.next_waiting_deadline(session, tiers_busy))
                .flatten();

            let wait_for_deadline = async {
                match wake_deadline {
                    Some(at) => at.wait().await,
                    None => std::future::pending().await,
                }
            };
            let rx = self.rx.as_mut();
            let wait_for_update = async {
                match rx {
                    Some(rx) => rx.changed().await.is_ok(),
                    None => std::future::pending().await,
                }
            };
            let stop_fut = async {
                match self.stop_task.as_mut() {
                    Some(task) => task.await,
                    None => std::future::pending().await,
                }
            };

            tokio::select! {
                _ = stop_fut, if has_stops => {
                    self.stop_task = None;
                }
                Some(outcome) = next_running(&mut self.running), if has_running => {
                    match outcome {
                        ExtraOutcome::Accepted { original, url, response } => {
                            if !self.desired.contains(&original) {
                                return Some(Contact::ExtraObsolete(url));
                            }
                            if let Some(slot) = self.deadlines.get_mut(&original) {
                                *slot = RetryAt::after(
                                    response
                                        .interval
                                        .map_or(DEFAULT_INTERVAL, std::num::NonZeroU32::get),
                                );
                            }
                            return Some(Contact::ExtraAccepted { original, url, response });
                        }
                        ExtraOutcome::Failed { original, retry } => {
                            if let Some(slot) = self.deadlines.get_mut(&original) {
                                *slot = retry;
                            }
                        }
                    }
                }
                _ = wait_for_deadline, if wake_deadline.is_some() => {}
                updated = wait_for_update => {
                    if updated {
                        self.sync_needed = true;
                    } else {
                        self.rx = None;
                        if !has_running && !has_stops && wake_deadline.is_none() {
                            std::future::pending::<()>().await;
                        }
                    }
                }
            }
        }
    }
}

#[derive(Default)]
struct Schedule {
    registering: Registration,
    // A failed round can continue into newly supplied public tiers. The
    // snapshot depth also records which tiers an in-flight request covers.
    attempted: Option<usize>,
    deadline: Option<RetryAt>,
    pending: Option<futures::stream::BoxStream<'static, Contact>>,
}

impl Schedule {
    async fn receipt(&mut self) -> Option<Contact> {
        use futures::StreamExt;
        if !std::mem::take(&mut self.registering).begin_settlement() {
            return None;
        }
        let mut pending = self.pending.take()?;
        let reply = tokio::time::timeout(SHUTDOWN_TIMEOUT, pending.next())
            .await
            .ok()
            .flatten();
        self.received(reply)
    }

    async fn due(&mut self, session: &TrackerSession, depth: usize) -> usize {
        if let Some(at) = self.deadline {
            if let Some(done) = self.attempted
                && done < depth
                && at > RetryAt::after(0)
            {
                return done;
            }
            tokio::select! {
                _ = at.wait() => {},
                _ = session.peers.changed() => {},
            }
        }
        0
    }
    async fn next(
        &mut self,
        session: &TrackerSession,
        depth: usize,
        prepare: impl FnOnce(usize) -> futures::stream::BoxStream<'static, Contact>,
    ) -> Option<Contact> {
        use futures::StreamExt;
        if self.pending.is_none() {
            let start = self.due(session, depth).await;
            if start == 0 {
                self.deadline = None;
            }
            self.pending = Some(prepare(start));
            self.attempted = Some(depth);
        }
        let result = loop {
            match self.pending.as_mut().unwrap().next().await {
                Some(Contact::Registering(active)) => self.registering = active,
                reply => {
                    self.registering = Registration::default();
                    break reply;
                }
            }
        };
        self.received(result)
    }

    fn received(&mut self, result: Option<Contact>) -> Option<Contact> {
        let deadline = match &result {
            Some(
                Contact::Accepted { response, .. }
                | Contact::Cache { response, .. }
                | Contact::ExtraAccepted { response, .. },
            ) => {
                self.attempted = None;
                Some(RetryAt::after(
                    response
                        .interval
                        .map_or(DEFAULT_INTERVAL, std::num::NonZeroU32::get),
                ))
            }
            Some(Contact::Changed(_))
            | Some(Contact::ExtraRetired(_))
            | Some(Contact::ExtraObsolete(_)) => None,
            Some(Contact::Wait(at)) => Some(self.deadline.map_or(*at, |prior| prior.min(*at))),
            Some(Contact::Registering(_)) | None => Some(RetryAt::after(DEFAULT_INTERVAL)),
        };
        if let Some(at) = deadline {
            self.pending = None;
            self.deadline = Some(at);
        }
        result
    }
}

pub struct TrackerClient {
    proxy: Option<AnonymousProxy>,
    caches: Option<Arc<dyn CacheLookup>>,
    extra_trackers: Option<ExtraTrackers>,
    dns: Option<hickory_resolver::TokioResolver>,
    #[cfg(test)]
    loopback_txt: Option<Vec<u8>>,
    retries: RetryPolicy,
    sources: AnnounceSources,
    http: HttpTrackerClient,
    private_http: tokio::sync::OnceCell<HttpTrackerClient>,
    udp_client: tokio::sync::OnceCell<UdpTrackerClient>,
}

impl TrackerClient {
    pub fn anonymous(proxy: AnonymousProxy) -> Result<Self> {
        Self::routed(AnnounceSources::none(), Some(proxy))
    }

    pub fn anonymous_mode(&self) -> bool {
        self.proxy.is_some()
    }

    /// All additional BitTorrent HTTP consumers must share this policy.
    pub fn route_http(
        &self,
        builder: reqwest::ClientBuilder,
    ) -> reqwest::Result<reqwest::ClientBuilder> {
        match self.proxy {
            Some(proxy) => proxy.http(builder),
            None => Ok(builder),
        }
    }

    /// BEP 25 reveals public info hashes to another tracker. Explicit opt-in.
    pub fn with_cache_discovery(self, enabled: bool) -> Self {
        let caches = self
            .dns
            .as_ref()
            .filter(|_| enabled)
            .map(|resolver| Arc::new(resolver.clone()) as Arc<dyn CacheLookup>);
        Self { caches, ..self }
    }

    /// Operator-configured remote tracker lists announced alongside public swarms.
    pub fn with_extra_trackers(self, extra_trackers: ExtraTrackers) -> Self {
        Self {
            extra_trackers: Some(extra_trackers),
            ..self
        }
    }

    pub fn extra_trackers(&self) -> Option<&ExtraTrackers> {
        self.extra_trackers.as_ref()
    }

    async fn discover_cache(&self) -> Option<SocketAddr> {
        let lookup = self.caches.as_ref()?;
        let addresses = self.observations().confirmed();
        // At most one confirmed endpoint per family. A DNS name has at
        // most 127 labels and the deadline covers the complete search.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for external in addresses {
                if let Some(cache) = lookup.locate(external, &self.sources).await {
                    return Some(cache);
                }
            }
            None
        })
        .await
        .ok()
        .flatten()
    }

    #[cfg(test)]
    pub(crate) fn with_udp_client(self, client: UdpTrackerClient) -> Self {
        Self {
            udp_client: tokio::sync::OnceCell::new_with(Some(client)),
            ..self
        }
    }

    #[cfg(test)]
    pub(crate) fn with_loopback_txt(self, declaration: &str) -> Self {
        Self {
            loopback_txt: Some(declaration.as_bytes().to_vec()),
            ..self
        }
    }

    async fn endpoints(&self, original: &str, pinned: bool) -> Vec<String> {
        use crate::bep::bep_0034::TrackerPreferences;
        let Ok(url) = url::Url::parse(original) else {
            return Vec::new();
        };
        if !matches!(url.scheme(), "http" | "https" | "udp") || !url.has_host() {
            return Vec::new();
        }
        // Never perform BEP 34 TXT queries or protocol migration over SOCKS5.
        if let Some(proxy) = self.proxy {
            return proxy
                .permits(&url)
                .then(|| original.to_owned())
                .into_iter()
                .collect();
        }
        #[cfg(test)]
        if url.host_str() == Some("localhost")
            && let Some(txt) = &self.loopback_txt
        {
            return TrackerPreferences::records([txt.clone()]).routes(original, &url, pinned);
        }
        TrackerPreferences::lookup(self.dns.as_ref(), &url)
            .await
            .routes(original, &url, pinned)
    }

    pub fn with_retry_storage(self, db: Option<crate::db::own::OwnDb>) -> Self {
        Self {
            retries: RetryPolicy::new(db),
            ..self
        }
    }

    pub(crate) fn scrape_query(&self, tracker_url: &str, hashes: &[[u8; 20]]) -> TrackerQuery<'_> {
        self.retries.scrape(tracker_url, hashes)
    }

    pub fn observations(&self) -> crate::bep::bep_0024::ExternalIpConsensus {
        self.http.observations()
    }

    #[cfg(test)]
    pub fn new() -> Self {
        Self::from_sources(AnnounceSources::default()).unwrap()
    }

    pub fn for_listener(listener: &tokio::net::TcpListener, publish: &[IpAddr]) -> Result<Self> {
        Self::from_sources(AnnounceSources::for_listener(listener, publish)?)
    }

    pub(crate) fn from_sources(sources: AnnounceSources) -> Result<Self> {
        Self::routed(sources, None)
    }

    fn routed(sources: AnnounceSources, proxy: Option<AnonymousProxy>) -> Result<Self> {
        Ok(Self {
            proxy,
            http: match proxy {
                Some(proxy) => HttpTrackerClient::anonymous(proxy)?,
                None => HttpTrackerClient::public(sources.clone())?,
            },
            dns: if proxy.is_some() {
                None
            } else {
                hickory_resolver::TokioResolver::builder_tokio()
                    .ok()
                    .map(|builder| builder.build())
            },
            #[cfg(test)]
            loopback_txt: None,
            retries: RetryPolicy::default(),
            caches: None,
            extra_trackers: None,
            sources,
            private_http: tokio::sync::OnceCell::new(),
            udp_client: tokio::sync::OnceCell::new(),
        })
    }

    async fn udp(&self) -> Result<&UdpTrackerClient> {
        anyhow::ensure!(!self.anonymous_mode(), "UDP tracker unavailable via proxy");
        self.udp_client
            .get_or_try_init(|| async { UdpTrackerClient::from_sources(self.sources.clone()) })
            .await
    }

    pub(crate) async fn scrape(&self, request: Scrape) -> Result<ScrapeReport> {
        let mut result = Err(anyhow::anyhow!("no permitted tracker endpoint"));
        for endpoint in self.endpoints(request.as_ref().as_str(), false).await {
            let candidate = request.targeting(url::Url::parse(&endpoint)?)?;
            result = candidate.exchange(self).await;
            if result.is_ok() {
                break;
            }
        }
        result
    }

    pub(crate) async fn scrape_http(&self, url: &url::Url) -> Result<Vec<u8>> {
        self.non_redirecting().await?.scrape(url).await
    }

    async fn non_redirecting(&self) -> Result<&HttpTrackerClient> {
        if self.anonymous_mode() {
            return Ok(&self.http);
        }
        self.private_http
            .get_or_try_init(|| async {
                HttpTrackerClient::private(self.sources.clone())
                    .map(|client| client.observing(self.observations()))
            })
            .await
    }

    pub(crate) async fn scrape_udp(
        &self,
        url: &str,
        hashes: &[[u8; 20]],
    ) -> Result<Vec<([u8; 20], crate::bep::bep_0015::ScrapeResult)>> {
        self.udp().await?.scrape(url, hashes).await
    }

    async fn announce(
        &self,
        req: &AnnounceRequest,
        private: bool,
        query: &TrackerQuery<'_>,
        registration: &Registration,
    ) -> Result<AnnounceResponse> {
        if req
            .tracker_url
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("udp://"))
        {
            return self.udp().await?.announce_with(req, registration).await;
        }
        let http = if private {
            self.non_redirecting().await?
        } else {
            &self.http
        };
        registration.submitted();
        http.announce_with_policy(req, query, registration).await
    }
}

#[cfg(test)]
mod cache;
#[cfg(test)]
mod extra_session;
#[cfg(test)]
mod request;
