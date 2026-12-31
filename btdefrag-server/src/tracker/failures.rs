//! Scheduled announces retry each endpoint independently. A successful
//! fallback sets the round interval but cannot erase the primary's delay.
use super::{AnnounceEvent, DEFAULT_INTERVAL, RetryAt, TrackerQuery};
use crate::bep::bep_0031::TrackerFailure;
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
};

const MAX_DELAY: u32 = 8 * 60 * 60;

struct Cooldown {
    seconds: u32,
    until: RetryAt,
}

/// Owned by the live schedule. The pending contact stream retains a handle
/// while the swarm processes other events. Never persist transport outages.
#[derive(Clone, Default)]
pub(super) struct Cooldowns(Arc<Mutex<HashMap<[u8; 32], Cooldown>>>);

impl Cooldowns {
    pub(super) async fn deferred(&self, query: &TrackerQuery<'_>) -> Option<RetryAt> {
        let local = self
            .0
            .lock()
            .unwrap()
            .get(&query.identity())
            .map(|c| c.until);
        if local.is_some_and(|at| at > RetryAt::after(0)) {
            return local;
        }
        // A different route or session may have received a BEP 31 refusal.
        query.deferred().await
    }

    pub(super) fn reset(&self, query: &TrackerQuery<'_>) {
        self.0.lock().unwrap().remove(&query.identity());
    }

    pub(super) async fn failed(&self, query: &TrackerQuery<'_>) -> RetryAt {
        if let Some(at) = query.deferred().await {
            // Tracker instructions, including "never", take precedence.
            self.reset(query);
            return at;
        }
        let mut entries = self.0.lock().unwrap();
        let key = query.identity();
        let seconds = entries
            .get(&key)
            .map_or(DEFAULT_INTERVAL, |c| (c.seconds * 2).min(MAX_DELAY));
        let until = RetryAt::after(seconds);
        entries.insert(key, Cooldown { seconds, until });
        until
    }
}

/// Build from an allowlist of URL components. Paths, userinfo and query
/// strings can all contain passkeys, even on otherwise public trackers.
pub fn sanitize_tracker_url(raw: &str) -> Option<String> {
    let url = url::Url::parse(raw).ok()?;
    let host = url.host_str()?;
    Some(match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    })
}

/// Transport errors may carry untrusted tracker text or an authenticated URL.
/// Only these categories, status numbers and OS error kinds can reach logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrackerProblem {
    Dns,
    AddressFamily,
    Http(u16),
    Rejected,
    Timeout,
    Connect,
    Io(std::io::ErrorKind),
    InvalidResponse,
    Other,
}

impl fmt::Display for TrackerProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(status) => write!(f, "HTTP_{status}"),
            Self::Io(kind) => write!(f, "IO_{kind:?}"),
            other => write!(f, "{other:?}"),
        }
    }
}

impl std::error::Error for TrackerProblem {}

impl TrackerProblem {
    fn classify(error: &anyhow::Error) -> Self {
        if let Some(problem) = error.downcast_ref::<Self>() {
            return *problem;
        }
        if error.is::<TrackerFailure>() {
            return Self::Rejected;
        }
        if let Some(http) = error.downcast_ref::<reqwest::Error>() {
            if http.is_timeout() {
                return Self::Timeout;
            }
        }
        if let Some(io) = error
            .chain()
            .find_map(|source| source.downcast_ref::<std::io::Error>())
        {
            return Self::Io(io.kind());
        }
        if error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_connect)
        {
            return Self::Connect;
        }
        Self::Other
    }
}

struct Delay(RetryAt);

impl fmt::Display for Delay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            RetryAt::Never => f.write_str("never"),
            RetryAt::At(at) => {
                let remaining = at.saturating_duration_since(tokio::time::Instant::now());
                write!(f, "{}s", remaining.as_millis().div_ceil(1000))
            }
        }
    }
}

#[derive(Default)]
pub(super) struct FailedRound {
    count: usize,
    examples: Vec<String>,
}

impl FailedRound {
    pub(super) fn record(
        &mut self,
        tier: usize,
        url: &str,
        error: &anyhow::Error,
        retry: RetryAt,
        elapsed: std::time::Duration,
    ) {
        self.count += 1;
        let endpoint = sanitize_tracker_url(url).filter(|s| s.len() <= 300);
        let detail = format!(
            "tier={tier} tracker={} cause={} elapsed_ms={} retry={}",
            endpoint.as_deref().unwrap_or("<invalid>"),
            TrackerProblem::classify(error),
            elapsed.as_millis(),
            Delay(retry)
        );
        if self.examples.len() < 5 {
            self.examples.push(detail);
        } else {
            log::debug!("tracker announce failed {detail}");
        }
    }

    pub(super) fn report(
        &self,
        hash: [u8; 20],
        event: AnnounceEvent,
        accepted: Option<usize>,
        earliest: RetryAt,
    ) {
        if self.count == 0 {
            return;
        }
        let swarm = hex::encode(&hash[..6]);
        let count = self.count;
        if let Some(tier) = accepted {
            log::debug!(
                "tracker failover swarm={swarm} event={event:?} accepted_tier={tier} failed={count} [{}]",
                self.examples.join(", ")
            );
        } else if event.registered_only() {
            log::debug!(
                "tracker notification failed swarm={swarm} event={event:?} [{}]",
                self.examples.join(", ")
            );
        } else {
            log::warn!(
                "tracker announce failed swarm={swarm} event={event:?} failed={count} next={} [{}]",
                Delay(earliest),
                self.examples.join(", ")
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0031::RetryPolicy;
    use tokio::time::{Duration, advance};

    #[tokio::test(start_paused = true)]
    async fn cooldowns_are_scoped_to_the_wire_endpoint_and_reset_on_success() {
        let policy = RetryPolicy::default();
        let cool = Cooldowns::default();
        for scheme in ["https", "udp"] {
            let url = format!("{scheme}://tracker.test:6969/a?token=1");
            let query = policy.announce(&url, [1; 20]);
            let same = policy.announce(&format!("{url}#ignored"), [1; 20]);
            let other = policy.announce(&format!("{url}2"), [1; 20]);
            let torrent = policy.announce(&url, [2; 20]);
            for secs in [1800, 3600, 7200, 14400, 28800, 28800] {
                let until = cool.failed(&query).await;
                assert_eq!(until, RetryAt::after(secs));
                assert_eq!(cool.deferred(&other).await, None);
                assert_eq!(cool.deferred(&torrent).await, None);
                advance(Duration::from_secs(u64::from(secs)) - Duration::from_millis(1)).await;
                assert_eq!(cool.deferred(&same).await, Some(until));
                advance(Duration::from_millis(1)).await;
                assert_eq!(cool.deferred(&query).await, None);
            }
            cool.reset(&query);
            assert_eq!(cool.failed(&query).await, RetryAt::after(1800));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn explicit_retry_hints_supersede_local_backoff() {
        let policy = RetryPolicy::default();
        let cool = Cooldowns::default();
        let query = policy.announce("https://tracker.test/a", [1; 20]);
        cool.failed(&query).await;
        advance(Duration::from_secs(1800)).await;
        for (hint, expected) in [("i1e", RetryAt::after(60)), ("5:never", RetryAt::Never)] {
            let body = format!("d14:failure reason4:busy8:retry in{hint}e");
            let error = TrackerFailure::from_body(body.as_bytes()).unwrap();
            let result: anyhow::Result<()> = query.observe(async { Err(error.into()) }).await;
            assert_eq!(
                TrackerProblem::classify(&result.unwrap_err()),
                TrackerProblem::Rejected
            );
            assert_eq!(cool.failed(&query).await, expected);
            assert_eq!(cool.deferred(&query).await, Some(expected));
            advance(Duration::from_secs(60)).await;
        }
        advance(Duration::from_secs(2 * 86400)).await;
        assert_eq!(cool.deferred(&query).await, Some(RetryAt::Never));
    }

    #[tokio::test(start_paused = true)]
    async fn one_round_bounds_examples_and_never_reports_credentials_or_tracker_text() {
        let mut round = FailedRound::default();
        let url = "https://user:secret@[::1]:9090/path-token/announce?passkey=secret#private";
        for tier in 0..20 {
            let cause = if tier == 0 {
                TrackerProblem::Http(503)
            } else {
                TrackerProblem::Rejected
            };
            let error = anyhow::Error::new(cause).context("refused secret\nforged warning");
            round.record(
                tier,
                url,
                &error,
                RetryAt::after(1800),
                Duration::from_millis(25),
            );
        }
        assert_eq!(round.count, 20);
        assert_eq!(round.examples.len(), 5);
        assert_eq!(
            round.examples[0],
            "tier=0 tracker=https://[::1]:9090 cause=HTTP_503 elapsed_ms=25 retry=1800s"
        );
        for (tier, detail) in round.examples.iter().enumerate().skip(1) {
            assert_eq!(
                detail,
                &format!(
                    "tier={tier} tracker=https://[::1]:9090 cause=Rejected elapsed_ms=25 retry=1800s"
                )
            );
        }
        assert_eq!(
            TrackerProblem::classify(&anyhow::anyhow!("secret")),
            TrackerProblem::Other
        );
    }
}
