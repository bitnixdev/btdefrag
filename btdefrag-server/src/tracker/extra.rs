//! Operator-configured remote tracker lists always announced on active public swarms.
//! Private (BEP 27) torrents never consume these endpoints.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use chrono::Utc;
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt};
use log::{info, warn};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, watch};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::bep::bep_0003::http::AnnounceQuery;
use crate::db::own::OwnDb;
use crate::web::events::{EventTx, StateEvent};

const SETTING_URLS: &str = "extra_tracker_list_urls";
const SETTING_CLI_SEED: &str = "extra_tracker_list_cli_seed";
const SETTING_CACHE: &str = "extra_tracker_list_cache";

const FETCH_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_FEED_BYTES: usize = 1024 * 1024;
const MAX_REDIRECTS: usize = 5;
const MAX_TRACKERS_PER_LIST: usize = 512;
const MAX_TOTAL_TRACKERS: usize = 512;
const FETCH_CONCURRENCY: usize = 4;

pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

/// Validated HTTP(S) URL pointing to a plain-text newline-delimited tracker list.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TrackerListUrl(String);

impl TrackerListUrl {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl FromStr for TrackerListUrl {
    type Err = anyhow::Error;

    fn from_str(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        ensure!(!trimmed.is_empty(), "tracker list URL must not be empty");
        ensure!(
            !trimmed.chars().any(char::is_control),
            "tracker list URL must not contain control characters"
        );
        let parsed = Url::parse(trimmed).with_context(|| format!("invalid URL: {trimmed}"))?;
        ensure!(
            matches!(parsed.scheme(), "http" | "https") && parsed.has_host(),
            "tracker list URL must use http:// or https:// with a host: {trimmed}"
        );
        Ok(Self(parsed.into()))
    }
}

impl fmt::Display for TrackerListUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Plain-text tracker list body parsed lazily into validated tracker announce URLs.
pub struct ParsedTrackerList {
    body: String,
    limit: usize,
}

impl ParsedTrackerList {
    pub fn new(body: impl Into<String>) -> Self {
        Self {
            body: body.into(),
            limit: MAX_TRACKERS_PER_LIST,
        }
    }

    pub fn with_limit(self, limit: usize) -> Self {
        Self { limit, ..self }
    }

    pub fn urls(&self) -> Vec<String> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for raw_line in self.body.lines() {
            if out.len() >= self.limit {
                break;
            }
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if !is_usable_tracker_url(line) {
                continue;
            }
            if seen.insert(line) {
                out.push(line.to_owned());
            }
        }
        out
    }
}

fn is_usable_tracker_url(candidate: &str) -> bool {
    let Ok(url) = Url::parse(candidate) else {
        return false;
    };
    if !url.has_host() {
        return false;
    }
    match url.scheme() {
        "http" | "https" => AnnounceQuery::try_from(candidate).is_ok(),
        "udp" => url.port().is_some_and(|p| p != 0),
        _ => false,
    }
}

/// Abstraction over fetching the raw text of a single remote tracker list URL.
pub trait TrackerListFeed: Send + Sync {
    fn fetch<'a>(&'a self, url: &'a TrackerListUrl) -> BoxFuture<'a, Result<String>>;
}

/// HTTP(S) implementation of `TrackerListFeed` sharing `TrackerClient`'s proxy policy.
pub struct HttpTrackerListFeed {
    client: reqwest::Client,
    max_bytes: usize,
}

impl HttpTrackerListFeed {
    pub fn new(client: reqwest::Client) -> Self {
        Self {
            client,
            max_bytes: MAX_FEED_BYTES,
        }
    }

    pub fn with_max_bytes(self, max_bytes: usize) -> Self {
        Self { max_bytes, ..self }
    }

    /// Build a feed client that respects `TrackerClient`'s anonymous proxy policy.
    /// Redirect policy is applied before `route_http` so `AnonymousProxy::http` keeps
    /// redirects disabled in anonymous mode.
    pub fn for_client(tracker_client: &crate::tracker::TrackerClient) -> Result<Self> {
        let builder = reqwest::Client::builder()
            .timeout(FETCH_TIMEOUT)
            .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS));
        let builder = tracker_client
            .route_http(builder)
            .context("failed to configure tracker list HTTP route")?;
        let client = builder
            .build()
            .context("failed to build tracker list HTTP client")?;
        Ok(Self::new(client))
    }

    #[cfg(test)]
    pub fn from_builder(builder: reqwest::ClientBuilder) -> Result<Self> {
        let client = builder
            .timeout(FETCH_TIMEOUT)
            .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS))
            .build()
            .context("failed to build tracker list HTTP client")?;
        Ok(Self::new(client))
    }
}

impl TrackerListFeed for HttpTrackerListFeed {
    fn fetch<'a>(&'a self, url: &'a TrackerListUrl) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let mut response = self
                .client
                .get(url.as_str())
                .send()
                .await
                .with_context(|| format!("request failed for {url}"))?;
            ensure!(
                response.status().is_success(),
                "HTTP {} fetching {url}",
                response.status()
            );

            let mut buf = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .with_context(|| format!("failed reading response body from {url}"))?
            {
                if buf.len().saturating_add(chunk.len()) > self.max_bytes {
                    bail!("tracker list exceeded {} byte limit", self.max_bytes);
                }
                buf.extend_from_slice(&chunk);
            }
            String::from_utf8(buf).with_context(|| format!("tracker list from {url} is not UTF-8"))
        })
    }
}

/// Per-source fetch status surfaced in the web UI and diagnostics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExtraTrackerSourceStatus {
    pub url: String,
    pub tracker_count: usize,
    pub last_error: Option<String>,
    pub last_fetched_at: Option<String>,
}

/// Immutable snapshot of configured tracker list URLs and active merged public trackers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExtraTrackerSnapshot {
    pub urls: Vec<String>,
    pub trackers: Vec<String>,
    pub sources: Vec<ExtraTrackerSourceStatus>,
    pub last_refreshed_at: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StoredSourceCache {
    url: String,
    trackers: Vec<String>,
    last_fetched_at: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StoredTrackerCache {
    sources: Vec<StoredSourceCache>,
    last_refreshed_at: Option<String>,
}

struct ExtraTrackersInner {
    feed: Arc<dyn TrackerListFeed>,
    db: Option<OwnDb>,
    events: Option<EventTx>,
    lock: Mutex<()>,
    cache: Mutex<HashMap<String, StoredSourceCache>>,
    tx: watch::Sender<Arc<ExtraTrackerSnapshot>>,
}

/// Live, shareable registry of operator-configured public tracker lists.
#[derive(Clone)]
pub struct ExtraTrackers(Arc<ExtraTrackersInner>);

impl ExtraTrackers {
    pub fn new(feed: Arc<dyn TrackerListFeed>, db: Option<OwnDb>, events: Option<EventTx>) -> Self {
        let (tx, _) = watch::channel(Arc::new(ExtraTrackerSnapshot::default()));
        Self(Arc::new(ExtraTrackersInner {
            feed,
            db,
            events,
            lock: Mutex::new(()),
            cache: Mutex::new(HashMap::new()),
            tx,
        }))
    }

    #[cfg(test)]
    pub(crate) fn static_trackers(trackers: Vec<String>) -> Self {
        let registry = Self::new(Arc::new(FakeTrackerListFeed::default()), None, None);
        registry.0.tx.send_replace(Arc::new(ExtraTrackerSnapshot {
            urls: vec![],
            trackers,
            sources: vec![],
            last_refreshed_at: None,
        }));
        registry
    }

    pub fn snapshot(&self) -> Arc<ExtraTrackerSnapshot> {
        self.0.tx.borrow().clone()
    }

    pub fn tracker_urls(&self) -> Vec<String> {
        self.0.tx.borrow().trackers.clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<ExtraTrackerSnapshot>> {
        self.0.tx.subscribe()
    }

    /// Restore configured URLs and cached trackers from SQLite, reconciling CLI seed changes.
    pub async fn load(&self, cli_urls: &[TrackerListUrl]) -> Result<()> {
        let _guard = self.0.lock.lock().await;
        let cli_strings = dedup_strings(cli_urls.iter().map(|u| u.as_str().to_owned()));

        let (effective_urls, stored_cache) = if let Some(db) = &self.0.db {
            let saved_urls = load_json_setting::<Vec<String>>(db, SETTING_URLS).await?;
            let saved_cli_seed = load_json_setting::<Vec<String>>(db, SETTING_CLI_SEED).await?;
            let stored_cache = load_json_setting::<StoredTrackerCache>(db, SETTING_CACHE)
                .await?
                .unwrap_or_default();

            let effective = resolve_startup_urls(&cli_strings, saved_urls, saved_cli_seed);
            let seed_json = serde_json::to_string(&cli_strings)?;
            let urls_json = serde_json::to_string(&effective)?;
            db.set_settings_atomic(&[
                (SETTING_CLI_SEED, seed_json.as_str()),
                (SETTING_URLS, urls_json.as_str()),
            ])
            .await
            .context("failed to persist reconciled tracker list settings")?;
            (effective, stored_cache)
        } else {
            (cli_strings, StoredTrackerCache::default())
        };

        let mut cache_map = self.0.cache.lock().await;
        cache_map.clear();
        for entry in stored_cache.sources {
            if effective_urls.contains(&entry.url) {
                cache_map.insert(entry.url.clone(), entry);
            }
        }

        let snapshot = build_snapshot(
            &effective_urls,
            &cache_map,
            &HashMap::new(),
            stored_cache.last_refreshed_at,
        );
        self.publish(snapshot);
        Ok(())
    }

    /// Fetch all configured URLs, preserving cached trackers for any temporarily failing source.
    pub async fn refresh(&self) -> ExtraTrackerSnapshot {
        let _guard = self.0.lock.lock().await;
        let urls = self.0.tx.borrow().urls.clone();
        self.refresh_locked(urls).await
    }

    /// Validate, persist, and immediately fetch a replacement set of tracker list URLs.
    /// Publishes the committed URL list before awaiting remote fetches so cancellation
    /// never splits persisted and live configuration.
    pub async fn set_urls(&self, raw_urls: Vec<String>) -> Result<ExtraTrackerSnapshot> {
        let validated = parse_url_inputs(raw_urls)?;
        let _guard = self.0.lock.lock().await;
        if let Some(db) = &self.0.db {
            save_json_setting(db, SETTING_URLS, &validated)
                .await
                .context("failed to save tracker list URLs")?;
        }
        {
            let mut cache = self.0.cache.lock().await;
            cache.retain(|url, _| validated.contains(url));
            let prior_refreshed = self.0.tx.borrow().last_refreshed_at.clone();
            let committed = build_snapshot(&validated, &cache, &HashMap::new(), prior_refreshed);
            self.publish(committed);
        }
        Ok(self.refresh_locked(validated).await)
    }

    /// Spawn a background task that refreshes immediately on startup and periodically thereafter.
    pub fn spawn_refresh_loop(&self, interval: Duration, cancel: CancellationToken) {
        let registry = self.clone();
        tokio::spawn(async move {
            let initial = registry.snapshot();
            if !initial.urls.is_empty() {
                let updated = registry.refresh().await;
                info!(
                    "loaded {} extra public tracker(s) from {} list(s)",
                    updated.trackers.len(),
                    updated.urls.len()
                );
            }
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // consume immediate tick
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        if registry.snapshot().urls.is_empty() {
                            continue;
                        }
                        let updated = registry.refresh().await;
                        info!(
                            "refreshed {} extra public tracker(s) from {} list(s)",
                            updated.trackers.len(),
                            updated.urls.len()
                        );
                    }
                }
            }
        });
    }

    async fn refresh_locked(&self, urls: Vec<String>) -> ExtraTrackerSnapshot {
        let parsed_urls: Vec<TrackerListUrl> = urls
            .iter()
            .filter_map(|raw| TrackerListUrl::from_str(raw).ok())
            .collect();

        let feed = self.0.feed.clone();
        let results: Vec<(String, Result<Vec<String>>)> = stream::iter(parsed_urls)
            .map(move |url| {
                let feed = feed.clone();
                async move {
                    let raw = url.as_str().to_owned();
                    let outcome = feed
                        .fetch(&url)
                        .await
                        .map(|body| ParsedTrackerList::new(body).urls());
                    (raw, outcome)
                }
            })
            .buffer_unordered(FETCH_CONCURRENCY)
            .collect()
            .await;

        let now = Utc::now().to_rfc3339();
        let mut errors = HashMap::new();
        let mut cache = self.0.cache.lock().await;
        cache.retain(|url, _| urls.contains(url));

        for (url, outcome) in results {
            match outcome {
                Ok(trackers) => {
                    cache.insert(
                        url.clone(),
                        StoredSourceCache {
                            url,
                            trackers,
                            last_fetched_at: Some(now.clone()),
                        },
                    );
                }
                Err(err) => {
                    warn!("failed to fetch tracker list {url}: {err:#}");
                    errors.insert(url, format!("{err:#}"));
                }
            }
        }

        let refreshed_at = (!urls.is_empty()).then_some(now);
        let snapshot = build_snapshot(&urls, &cache, &errors, refreshed_at.clone());
        if let Some(db) = &self.0.db {
            let stored = StoredTrackerCache {
                sources: urls.iter().filter_map(|u| cache.get(u).cloned()).collect(),
                last_refreshed_at: refreshed_at,
            };
            if let Err(err) = save_json_setting(db, SETTING_CACHE, &stored).await {
                warn!("failed to persist tracker list cache: {err:#}");
            }
        }
        drop(cache);

        self.publish(snapshot.clone());
        snapshot
    }

    fn publish(&self, snapshot: ExtraTrackerSnapshot) {
        self.0.tx.send_replace(Arc::new(snapshot));
        if let Some(events) = &self.0.events {
            let _ = events.send(StateEvent::DataChanged);
        }
    }
}

fn parse_url_inputs(raw_urls: Vec<String>) -> Result<Vec<String>> {
    let mut validated = Vec::new();
    let mut seen = HashSet::new();
    for raw in raw_urls {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = TrackerListUrl::from_str(trimmed)?;
        let normalized = parsed.into_string();
        if seen.insert(normalized.clone()) {
            validated.push(normalized);
        }
    }
    Ok(validated)
}

fn dedup_strings(iter: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in iter {
        if seen.insert(item.clone()) {
            out.push(item);
        }
    }
    out
}

/// Preserve Web UI edits across restarts with unchanged CLI flags, while honoring CLI additions,
/// changes, and removals (including removing the final CLI/env URL).
fn resolve_startup_urls(
    cli_urls: &[String],
    saved_urls: Option<Vec<String>>,
    saved_cli_seed: Option<Vec<String>>,
) -> Vec<String> {
    let sanitize = |urls: Vec<String>| {
        dedup_strings(urls.into_iter().filter_map(|u| {
            TrackerListUrl::from_str(&u)
                .ok()
                .map(TrackerListUrl::into_string)
        }))
    };
    match saved_urls {
        None => cli_urls.to_vec(),
        Some(saved) => {
            let saved = sanitize(saved);
            if saved_cli_seed.as_deref() == Some(cli_urls) {
                return saved;
            }
            let removed: HashSet<&str> = saved_cli_seed
                .iter()
                .flatten()
                .map(String::as_str)
                .filter(|old| !cli_urls.iter().any(|new| new == old))
                .collect();
            let mut merged = cli_urls.to_vec();
            for url in saved {
                if !removed.contains(url.as_str()) {
                    merged.push(url);
                }
            }
            dedup_strings(merged)
        }
    }
}

fn build_snapshot(
    urls: &[String],
    cache: &HashMap<String, StoredSourceCache>,
    errors: &HashMap<String, String>,
    last_refreshed_at: Option<String>,
) -> ExtraTrackerSnapshot {
    let mut merged = Vec::new();
    let mut seen = HashSet::new();
    let mut sources = Vec::with_capacity(urls.len());

    for url in urls {
        let cached = cache.get(url);
        let trackers = cached.map(|c| c.trackers.as_slice()).unwrap_or(&[]);
        for endpoint in trackers {
            if merged.len() >= MAX_TOTAL_TRACKERS {
                break;
            }
            if seen.insert(endpoint.as_str()) {
                merged.push(endpoint.clone());
            }
        }
        sources.push(ExtraTrackerSourceStatus {
            url: url.clone(),
            tracker_count: trackers.len(),
            last_error: errors.get(url).cloned(),
            last_fetched_at: cached.and_then(|c| c.last_fetched_at.clone()),
        });
    }

    ExtraTrackerSnapshot {
        urls: urls.to_vec(),
        trackers: merged,
        sources,
        last_refreshed_at,
    }
}

async fn load_json_setting<T: serde::de::DeserializeOwned>(
    db: &OwnDb,
    key: &str,
) -> Result<Option<T>> {
    let Some(raw) = db.get_setting(key).await? else {
        return Ok(None);
    };
    match serde_json::from_str(&raw) {
        Ok(value) => Ok(Some(value)),
        Err(err) => {
            warn!("ignoring malformed setting '{key}': {err}");
            Ok(None)
        }
    }
}

async fn save_json_setting<T: Serialize>(db: &OwnDb, key: &str, value: &T) -> Result<()> {
    let json = serde_json::to_string(value)?;
    db.set_setting(key, &json).await
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct FakeTrackerListFeed {
    responses: std::sync::Mutex<HashMap<String, Result<String, String>>>,
}

#[cfg(test)]
impl FakeTrackerListFeed {
    pub(crate) fn with_body(self, url: &str, body: impl Into<String>) -> Self {
        self.set_body(url, body);
        self
    }

    pub(crate) fn set_body(&self, url: &str, body: impl Into<String>) {
        self.responses
            .lock()
            .unwrap()
            .insert(url.to_owned(), Ok(body.into()));
    }

    pub(crate) fn set_error(&self, url: &str, message: impl Into<String>) {
        self.responses
            .lock()
            .unwrap()
            .insert(url.to_owned(), Err(message.into()));
    }
}

#[cfg(test)]
impl TrackerListFeed for FakeTrackerListFeed {
    fn fetch<'a>(&'a self, url: &'a TrackerListUrl) -> BoxFuture<'a, Result<String>> {
        let reply = self
            .responses
            .lock()
            .unwrap()
            .get(url.as_str())
            .cloned()
            .unwrap_or_else(|| Err(format!("no stubbed response for {url}")));
        Box::pin(async move { reply.map_err(anyhow::Error::msg) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::get};
    use tokio::net::TcpListener;

    #[test]
    fn tracker_list_url_validates_scheme_and_host() {
        let valid: TrackerListUrl =
            "https://raw.githubusercontent.com/ngosang/trackerslist/refs/heads/master/trackers_best.txt"
                .parse()
                .unwrap();
        assert!(
            valid
                .as_str()
                .starts_with("https://raw.githubusercontent.com/")
        );

        for bad in [
            "",
            "   ",
            "udp://tracker.example:6969/announce",
            "file:///etc/passwd",
            "ftp://example.com/list.txt",
            "https://",
            "https://example.com/a\nb",
        ] {
            assert!(
                TrackerListUrl::from_str(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn parsed_tracker_list_filters_comments_unsupported_schemes_and_duplicates() {
        let body = "\
            # comment line\n\
            \n\
            udp://tracker.opentrackr.org:1337/announce\n\
            \r\n\
            https://tracker.example.com:443/announce\n\
            http://tracker.example.org/announce?token=ok\n\
            udp://tracker.opentrackr.org:1337/announce\n\
            wss://tracker.openwebtorrent.com\n\
            udp://no-port.example/announce\n\
            udp://zero-port.example:0/announce\n\
            http://bad.example/announce?info_hash=override\n\
            not a url\n\
        ";
        let urls = ParsedTrackerList::new(body).urls();
        assert_eq!(
            urls,
            vec![
                "udp://tracker.opentrackr.org:1337/announce",
                "https://tracker.example.com:443/announce",
                "http://tracker.example.org/announce?token=ok",
            ]
        );
    }

    #[test]
    fn parsed_tracker_list_enforces_limit_and_order() {
        let body = (1..=10)
            .map(|i| format!("udp://t{i}.example:6969/announce"))
            .collect::<Vec<_>>()
            .join("\n");
        let urls = ParsedTrackerList::new(body).with_limit(3).urls();
        assert_eq!(
            urls,
            vec![
                "udp://t1.example:6969/announce",
                "udp://t2.example:6969/announce",
                "udp://t3.example:6969/announce",
            ]
        );
    }

    #[tokio::test]
    async fn refresh_preserves_cached_trackers_on_fetch_error_and_prunes_removed_urls() -> Result<()>
    {
        let db = OwnDb::connect_in_memory().await?;
        let url_a = "https://lists.example/a.txt";
        let url_b = "https://lists.example/b.txt";
        let feed = Arc::new(
            FakeTrackerListFeed::default()
                .with_body(
                    url_a,
                    "udp://a1.example:1337/announce\nhttps://shared.example/announce\n",
                )
                .with_body(
                    url_b,
                    "https://shared.example/announce\nudp://b1.example:6969/announce\n",
                ),
        );

        let registry = ExtraTrackers::new(feed.clone(), Some(db.clone()), None);
        let snap = registry.set_urls(vec![url_a.into(), url_b.into()]).await?;
        assert_eq!(
            snap.trackers,
            vec![
                "udp://a1.example:1337/announce",
                "https://shared.example/announce",
                "udp://b1.example:6969/announce",
            ]
        );
        assert!(snap.sources.iter().all(|s| s.last_error.is_none()));

        // Transient failure on url_a keeps its cached trackers and records the error.
        feed.set_error(url_a, "network timeout");
        let degraded = registry.refresh().await;
        assert_eq!(degraded.trackers, snap.trackers);
        assert!(
            degraded.sources[0]
                .last_error
                .as_deref()
                .unwrap()
                .contains("network timeout")
        );
        assert_eq!(degraded.sources[0].tracker_count, 2);
        assert!(degraded.sources[1].last_error.is_none());

        // Removing url_a prunes its trackers immediately.
        let pruned = registry.set_urls(vec![url_b.into()]).await?;
        assert_eq!(
            pruned.trackers,
            vec![
                "https://shared.example/announce",
                "udp://b1.example:6969/announce",
            ]
        );

        // Fresh instance restores URLs and cached trackers from SQLite immediately on load().
        let restored = ExtraTrackers::new(feed, Some(db), None);
        restored.load(&[]).await?;
        assert_eq!(restored.snapshot().urls, vec![url_b]);
        assert_eq!(restored.snapshot().trackers, pruned.trackers);
        Ok(())
    }

    #[tokio::test]
    async fn cli_seed_preserves_ui_edits_until_cli_changes() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let url_a: TrackerListUrl = "https://lists.example/a.txt".parse()?;
        let url_b: TrackerListUrl = "https://lists.example/b.txt".parse()?;
        let url_c: TrackerListUrl = "https://lists.example/c.txt".parse()?;

        let feed = Arc::new(
            FakeTrackerListFeed::default()
                .with_body(url_a.as_str(), "udp://a.example:1337/announce")
                .with_body(url_b.as_str(), "udp://b.example:1337/announce")
                .with_body(url_c.as_str(), "udp://c.example:1337/announce"),
        );

        // First startup with CLI url_a.
        let r1 = ExtraTrackers::new(feed.clone(), Some(db.clone()), None);
        r1.load(std::slice::from_ref(&url_a)).await?;
        assert_eq!(r1.snapshot().urls, vec![url_a.as_str()]);

        // User edits via UI to [url_a, url_b].
        r1.set_urls(vec![url_a.as_str().into(), url_b.as_str().into()])
            .await?;

        // Restart with SAME CLI url_a -> UI edit [url_a, url_b] is preserved.
        let r2 = ExtraTrackers::new(feed.clone(), Some(db.clone()), None);
        r2.load(std::slice::from_ref(&url_a)).await?;
        assert_eq!(r2.snapshot().urls, vec![url_a.as_str(), url_b.as_str()]);

        // Restart with NO CLI flags -> removed CLI seed url_a is dropped, UI-added url_b stays.
        let r3 = ExtraTrackers::new(feed.clone(), Some(db.clone()), None);
        r3.load(&[]).await?;
        assert_eq!(r3.snapshot().urls, vec![url_b.as_str()]);

        // Restart again with NO CLI flags -> UI-only url_b is still preserved.
        let r4 = ExtraTrackers::new(feed.clone(), Some(db.clone()), None);
        r4.load(&[]).await?;
        assert_eq!(r4.snapshot().urls, vec![url_b.as_str()]);

        // Restart with NEW CLI url_c -> url_c is added alongside UI-added url_b.
        let r5 = ExtraTrackers::new(feed.clone(), Some(db.clone()), None);
        r5.load(std::slice::from_ref(&url_c)).await?;
        assert_eq!(r5.snapshot().urls, vec![url_c.as_str(), url_b.as_str()]);

        // Fresh DB with CLI url_a only -> removing CLI flag drops url_a completely.
        let db2 = OwnDb::connect_in_memory().await?;
        let r6 = ExtraTrackers::new(feed.clone(), Some(db2.clone()), None);
        r6.load(std::slice::from_ref(&url_a)).await?;
        assert_eq!(r6.snapshot().urls, vec![url_a.as_str()]);
        let r7 = ExtraTrackers::new(feed.clone(), Some(db2.clone()), None);
        r7.load(&[]).await?;
        assert!(r7.snapshot().urls.is_empty());

        // Atomic persistence: failing the second setting write rolls back the CLI seed write too.
        let db3 = OwnDb::connect_in_memory().await?;
        let r8 = ExtraTrackers::new(feed.clone(), Some(db3.clone()), None);
        r8.load(std::slice::from_ref(&url_a)).await?;
        db3.execute_raw(
            "CREATE TRIGGER abort_urls BEFORE UPDATE ON settings
             WHEN NEW.key = 'extra_tracker_list_urls'
             BEGIN SELECT RAISE(ABORT, 'injected write fault'); END;",
        )
        .await?;
        let r9 = ExtraTrackers::new(feed.clone(), Some(db3.clone()), None);
        assert!(r9.load(&[]).await.is_err());
        // Drop trigger and restart with empty CLI: prior seed [url_a] is still intact, so
        // removing CLI still drops url_a cleanly on the recovered restart.
        db3.execute_raw("DROP TRIGGER abort_urls").await?;
        let r10 = ExtraTrackers::new(feed, Some(db3), None);
        r10.load(&[]).await?;
        assert!(r10.snapshot().urls.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn http_feed_fetches_text_and_rejects_oversized_responses() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let app = Router::new()
            .route(
                "/best.txt",
                get(|| async { "udp://a.example:1337/announce\n" }),
            )
            .route(
                "/redirect",
                get(|| async { axum::response::Redirect::temporary("/best.txt") }),
            )
            .route("/huge.txt", get(|| async { "x".repeat(256) }));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let feed = HttpTrackerListFeed::for_client(&crate::tracker::TrackerClient::new())?
            .with_max_bytes(128);
        let ok_url: TrackerListUrl = format!("http://{addr}/best.txt").parse()?;
        assert_eq!(
            feed.fetch(&ok_url).await?,
            "udp://a.example:1337/announce\n"
        );

        // Direct client follows redirects.
        let redir_url: TrackerListUrl = format!("http://{addr}/redirect").parse()?;
        assert_eq!(
            feed.fetch(&redir_url).await?,
            "udp://a.example:1337/announce\n"
        );

        // Non-redirecting policy (as applied by AnonymousProxy::http) rejects 3xx as fetch error.
        let no_redirect_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let strict_feed = HttpTrackerListFeed::new(no_redirect_client);
        assert!(strict_feed.fetch(&redir_url).await.is_err());

        let huge_url: TrackerListUrl = format!("http://{addr}/huge.txt").parse()?;
        assert!(feed.fetch(&huge_url).await.is_err());

        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn anonymous_feed_builder_preserves_proxy_no_redirect_policy() -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy_addr = proxy_listener.local_addr()?;
        let proxy_task = tokio::spawn(async move {
            let (mut sock, _) = proxy_listener.accept().await.unwrap();
            let mut greet = [0u8; 3];
            sock.read_exact(&mut greet).await.unwrap();
            sock.write_all(&[5, 0]).await.unwrap();
            let mut hdr = [0u8; 4];
            sock.read_exact(&mut hdr).await.unwrap();
            match hdr[3] {
                1 => {
                    let mut rest = [0u8; 6];
                    sock.read_exact(&mut rest).await.unwrap();
                }
                3 => {
                    let mut len = [0u8; 1];
                    sock.read_exact(&mut len).await.unwrap();
                    let mut rest = vec![0u8; len[0] as usize + 2];
                    sock.read_exact(&mut rest).await.unwrap();
                }
                _ => unreachable!(),
            }
            sock.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 80])
                .await
                .unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf).await.unwrap();
            sock.write_all(
                b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/best.txt\r\nContent-Length: 0\r\n\r\n",
            )
            .await
            .unwrap();
        });

        let proxy: crate::bep::bep_0037::AnonymousProxy = proxy_addr.to_string().parse().unwrap();
        let tracker_client = crate::tracker::TrackerClient::anonymous(proxy)?;
        let feed = HttpTrackerListFeed::for_client(&tracker_client)?;
        let url: TrackerListUrl = "http://lists.example/redirect".parse()?;
        let err = feed.fetch(&url).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("302"),
            "expected unfollowed 302 error, got: {err:#}"
        );
        proxy_task.await?;
        Ok(())
    }

    #[test]
    fn parsed_tracker_list_properties_across_seeded_inputs() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x5eed_7ac4);
        let schemes = ["udp", "http", "https", "wss", "ftp", "javascript", ""];
        let hosts = [
            "tracker.opentrackr.org",
            "open.stealth.si",
            "127.0.0.1",
            "[::1]",
            "",
        ];
        let queries = [
            "",
            "?token=abc",
            "?info_hash=bad",
            "?event=started",
            "?compact=1&compact=0",
        ];

        for case in 0..64 {
            let line_count = rng.random_range(0..40);
            let limit = rng.random_range(1..30);
            let mut lines = Vec::with_capacity(line_count);
            for _ in 0..line_count {
                match rng.random_range(0..5) {
                    0 => lines.push(String::new()),
                    1 => lines.push("  # comment tracker udp://ignored:1337/announce".to_owned()),
                    _ => {
                        let scheme = schemes[rng.random_range(0..schemes.len())];
                        let host = hosts[rng.random_range(0..hosts.len())];
                        let port = match rng.random_range(0..4) {
                            0 => String::new(),
                            1 => ":0".to_owned(),
                            2 => ":1337".to_owned(),
                            _ => ":6969".to_owned(),
                        };
                        let query = queries[rng.random_range(0..queries.len())];
                        let pad = if rng.random_bool(0.3) { "  " } else { "" };
                        let entry = format!("{pad}{scheme}://{host}{port}/announce{query}{pad}");
                        lines.push(entry.clone());
                        if rng.random_bool(0.25) {
                            // Inject duplicate line to verify deduplication invariant.
                            lines.push(entry);
                        }
                    }
                }
            }
            let body = lines.join("\n");
            let parsed = ParsedTrackerList::new(body).with_limit(limit).urls();

            // Invariant 1: result never exceeds limit.
            assert!(parsed.len() <= limit, "case {case} exceeded limit");

            // Invariant 2: all outputs are unique, trimmed, and usable tracker URLs.
            let unique: HashSet<&String> = parsed.iter().collect();
            assert_eq!(unique.len(), parsed.len(), "case {case} emitted duplicates");
            for url in &parsed {
                assert_eq!(url.trim(), url, "case {case} emitted untrimmed URL");
                assert!(
                    is_usable_tracker_url(url),
                    "case {case} emitted unusable URL {url}"
                );
            }

            // Invariant 3: re-parsing formatted output is idempotent.
            let reparsed = ParsedTrackerList::new(parsed.join("\n"))
                .with_limit(limit)
                .urls();
            assert_eq!(parsed, reparsed, "case {case} was not idempotent");
        }
    }
}
