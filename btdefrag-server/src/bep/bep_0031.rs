//! BEP 31 failure retry hints. The request identity stays stable when the
//! peer's key, event, counters or source address change (BEPs 3 and 7).

use crate::{bep::bep_0003::bencode::Bencoded, db::own::OwnDb};
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fmt, sync::Mutex, time::Duration};
use tokio::time::{self, Instant};

/// Natural order chooses the first endpoint available to a tier and the
/// strongest restriction when concurrent replies for one endpoint disagree.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum RetryAt {
    At(Instant),
    Never,
}

impl RetryAt {
    pub(crate) fn after(seconds: u32) -> Self {
        Self::At(Instant::now() + Duration::from_secs(u64::from(seconds)))
    }

    pub(crate) async fn wait(self) {
        match self {
            Self::At(at) if at > Instant::now() => time::sleep_until(at).await,
            Self::At(_) => {}
            Self::Never => std::future::pending().await,
        }
    }
}

/// Only a failure can defer a query. The spec describes an integer, while
/// its PHP example emits a decimal byte string. Accept both on the wire.
#[derive(Debug)]
pub(crate) struct TrackerFailure(RetryAt);

impl TrackerFailure {
    pub(crate) fn from_body(body: &[u8]) -> Option<Self> {
        let dictionary = Bencoded::new(body);
        let retry = Bencoded::new(dictionary.dictionary_value(b"retry in").ok()??);
        let reason = Bencoded::new(dictionary.dictionary_value(b"failure reason").ok()??);
        dictionary.validate().ok()?;
        reason.byte_string().ok()?;

        let minutes: u64 = if let Ok(number) = retry.integer() {
            number.try_into().ok()?
        } else {
            let bytes = retry.byte_string().ok()?;
            if bytes == b"never" {
                return Some(Self(RetryAt::Never));
            }
            if !bytes.iter().all(u8::is_ascii_digit) {
                return None;
            }
            std::str::from_utf8(bytes).ok()?.parse().ok()?
        };
        if minutes == 0 {
            return None;
        }
        let duration = Duration::from_secs(minutes.checked_mul(60)?);
        Some(Self(RetryAt::At(Instant::now().checked_add(duration)?)))
    }
}

impl fmt::Display for TrackerFailure {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(match self.0 {
            RetryAt::At(_) => "tracker requested a retry delay",
            RetryAt::Never => "tracker declined further queries",
        })
    }
}
impl std::error::Error for TrackerFailure {}

/// Shared by all announce sessions, addresses and HTTP scrapes of one client.
/// Permanent refusals survive daemon restarts. Finite timers use monotonic
/// time so wall clock corrections cannot trigger an early retry.
#[derive(Default)]
pub(crate) struct RetryPolicy {
    database: Option<OwnDb>,
    timers: Mutex<HashMap<[u8; 32], RetryAt>>,
}

impl RetryPolicy {
    pub(crate) fn new(database: Option<OwnDb>) -> Self {
        Self {
            database,
            ..Self::default()
        }
    }

    pub(crate) fn announce(&self, url: &str, hash: [u8; 20]) -> TrackerQuery<'_> {
        self.query(b"announce", url, &[hash])
    }

    pub(crate) fn scrape(&self, url: &str, hashes: &[[u8; 20]]) -> TrackerQuery<'_> {
        let mut hashes = hashes.to_vec();
        hashes.sort_unstable();
        hashes.dedup();
        self.query(b"scrape", url, &hashes)
    }

    fn query(&self, operation: &[u8], url: &str, hashes: &[[u8; 20]]) -> TrackerQuery<'_> {
        // Include the passkey in the identity but keep it out of logs and
        // storage. A fragment does not reach the server.
        let parsed = url::Url::parse(url).ok();
        let endpoint = parsed
            .as_ref()
            .map_or(url, |url| &url[..url::Position::AfterQuery]);
        let mut digest = Sha256::new();
        digest.update(operation);
        digest.update((endpoint.len() as u64).to_be_bytes());
        digest.update(endpoint);
        digest.update(hashes.as_flattened());
        TrackerQuery {
            policy: self,
            key: digest.finalize().into(),
            http: parsed.is_some_and(|url| matches!(url.scheme(), "http" | "https")),
        }
    }
}

pub(crate) struct TrackerQuery<'a> {
    policy: &'a RetryPolicy,
    key: [u8; 32],
    http: bool,
}

impl TrackerQuery<'_> {
    /// Reuse the canonical, credential-sensitive identity for local pacing.
    pub(crate) fn identity(&self) -> [u8; 32] {
        self.key
    }

    fn marker(&self) -> String {
        format!("bep31.never.{}", hex::encode(self.key))
    }

    /// Check before a private tracker switch so a prohibited request cannot
    /// displace the current tracker or disconnect any peers.
    pub(crate) async fn deferred(&self) -> Option<RetryAt> {
        if !self.http {
            return None;
        }
        if let Some(db) = &self.policy.database {
            match db.get_setting(&self.marker()).await {
                Ok(Some(_)) => return Some(RetryAt::Never),
                Ok(None) => {}
                Err(_) => {
                    log::warn!("failed to check tracker retry policy");
                    return Some(RetryAt::after(60));
                }
            }
        }
        let now = RetryAt::At(Instant::now());
        self.policy
            .timers
            .lock()
            .expect("tracker retry timers poisoned")
            .get(&self.key)
            .copied()
            .filter(|at| *at > now)
    }

    async fn defer(&self, at: RetryAt) {
        if at == RetryAt::Never
            && let Some(db) = &self.policy.database
        {
            // Every writer persists the same permanent marker. Shorter
            // delays never overwrite it, even across simultaneous sessions.
            if db.set_setting(&self.marker(), "1").await.is_ok() {
                return;
            }
            log::warn!("failed to persist tracker refusal, retaining in memory");
        }
        let mut timers = self
            .policy
            .timers
            .lock()
            .expect("tracker retry timers poisoned");
        let now = RetryAt::At(Instant::now());
        timers.retain(|_, deadline| *deadline > now);
        let deadline = timers.entry(self.key).or_insert(at);
        *deadline = (*deadline).max(at);
    }

    /// Observe each HTTP response before BEP 7 merges successes, which can
    /// otherwise hide a refusal received on a different address.
    pub(crate) async fn observe<T>(&self, request: impl Future<Output = Result<T>>) -> Result<T> {
        let result = request.await;
        if let Err(error) = &result
            && let Some(failure) = error.downcast_ref::<TrackerFailure>()
        {
            self.defer(failure.0).await;
        }
        result
    }

    pub(crate) async fn send<T>(&self, request: impl Future<Output = Result<T>>) -> Result<T> {
        if let Some(at) = self.deferred().await {
            return Err(TrackerFailure(at).into());
        }
        self.observe(request).await
    }
}

#[cfg(test)]
mod observations;
