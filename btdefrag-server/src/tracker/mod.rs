//! Shared announce data and transport selection.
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
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::sync::watch;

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

#[derive(Debug)]
pub struct AnnounceResponse {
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
    cache: Option<SocketAddr>,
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
            cache: None,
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
        if self.active.is_none() && self.cache.is_none() {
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
            Contact::Changed(scope) => {
                self.peers = scope;
                self.active = None;
                Announcement::TrackerChanged
            }
            Contact::Accepted {
                tier,
                original,
                url,
                response,
            } => {
                self.list.succeeded(tier, &original);
                self.active = Some((tier, url));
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

    fn all_contacts(
        &self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
    ) -> futures::stream::BoxStream<'static, Contact> {
        use futures::StreamExt;
        let ordinary = self.contacts(event, uploaded, downloaded, left, 0);
        if self.cache_enabled() && (!event.registered_only() || self.cache.is_some()) {
            futures::stream::select(
                ordinary,
                self.cache_contacts(event, uploaded, downloaded, left),
            )
            .boxed()
        } else {
            ordinary
        }
    }

    fn contacts(
        &self,
        event: AnnounceEvent,
        uploaded: u64,
        downloaded: u64,
        left: u64,
        start: usize,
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
                    if let Some(at) = query.deferred().await {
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
                    match client.announce(&request, round.is_private(), &query, &registration).await {
                        Ok(response) => {
                            yield Contact::Accepted { tier, original, url: request.tracker_url, response };
                            return;
                        }
                        Err(_) => {
                            // A closing swarm may collect this reply but must
                            // never continue into another candidate.
                            if event == AnnounceEvent::Started {
                                yield Contact::Registering(Registration::default());
                            }
                            let retry = query.deferred().await
                                .unwrap_or_else(|| RetryAt::after(DEFAULT_INTERVAL));
                            earliest = earliest.min(retry);
                            log::warn!("tracker announce (tier {tier}) failed");
                        }
                    }
                }
            }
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
    Accepted {
        tier: usize,
        original: String,
        url: String,
        response: AnnounceResponse,
    },
}

/// A cache discovery or announce can be slow. Each schedule owns its
/// pending transport and deadline independently, across peer events.
#[derive(Default)]
pub(crate) struct TrackerSchedule {
    completed: bool,
    tiers: Schedule,
    cache: Schedule,
}

impl TrackerSchedule {
    /// A fast transfer can finish while the tracker is acknowledging
    /// started. Drain only that exchange, never start a new announce.
    pub(crate) async fn settle(&mut self, session: &mut TrackerSession) {
        let (tier, cache) = tokio::join!(self.tiers.receipt(), self.cache.receipt());
        for contact in [tier, cache].into_iter().flatten() {
            session.apply(contact);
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
        if session.active.is_none() && session.cache.is_none() {
            return;
        }
        self.completed = true;
        for schedule in [&mut self.tiers, &mut self.cache] {
            if schedule.pending.take().is_some() {
                schedule.deadline = Some(RetryAt::after(DEFAULT_INTERVAL));
            }
        }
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
        let result = tokio::select! {
            value = self.tiers.next(session, session.list.depth(), |start| session.contacts(event, uploaded, downloaded, left, start))=>value,
            value = self.cache.next(session, 0, |_| session.cache_contacts(event,uploaded,downloaded,left)), if session.cache_enabled()=>value,
        };
        result.and_then(|contact| session.apply(contact))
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
            Some(Contact::Accepted { response, .. } | Contact::Cache { response, .. }) => {
                self.attempted = None;
                Some(RetryAt::after(
                    response
                        .interval
                        .map_or(DEFAULT_INTERVAL, std::num::NonZeroU32::get),
                ))
            }
            Some(Contact::Changed(_)) => None,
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
mod request;
