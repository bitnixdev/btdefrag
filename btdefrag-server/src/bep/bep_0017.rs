//! BEP 17. A script serves a piece, or concatenates inclusive ranges
//! within that piece. Every script owns its own retry clock.
use super::{
    bep_0003::{bencode::Bencoded, http::url_encode_bytes},
    bep_0027::Discovery,
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, StatusCode};
use std::{
    collections::HashSet,
    fmt::Write,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;
use url::Url;

const MAX_BODY: u32 = 64 * 1024 * 1024;
const MAX_RANGES: usize = 256;
const MAX_URL: usize = 8192;

#[derive(Default)]
pub struct HttpSeeds(Vec<Url>);

impl HttpSeeds {
    /// Optional malformed fields do not displace other working sources.
    pub fn from_metainfo(bytes: &[u8]) -> Self {
        Self::read(Bencoded::new(bytes)).unwrap_or_default()
    }

    fn read(meta: Bencoded<'_>) -> Result<Self> {
        meta.validate_metainfo()?;
        let info = meta.dictionary_value(b"info")?.context("missing info")?;
        ensure!(
            Discovery::try_from(info)?.allows_exchange()
                && Bencoded::new(info)
                    .dictionary_value(b"root hash")?
                    .is_none(),
            "ineligible HTTP seed"
        );
        let Some(list) = meta.dictionary_value(b"httpseeds")? else {
            return Ok(Self::default());
        };
        // Tolerate a singleton byte string. Walk the validated list lazily
        // so malformed or excessive entries never fill an unbounded Vec.
        let mut rest = list
            .strip_prefix(b"l")
            .and_then(|items| items.strip_suffix(b"e"))
            .unwrap_or(list);
        let items = std::iter::from_fn(|| {
            if rest.is_empty() {
                return None;
            }
            let len = Bencoded::new(rest).value_len().ok()?;
            let (item, tail) = rest.split_at(len);
            rest = tail;
            Some(item)
        });
        Ok(Self::from_urls(items.filter_map(|item| {
            let raw = Bencoded::new(item).byte_string().ok()?;
            if raw.len() > MAX_URL {
                return None;
            }
            std::str::from_utf8(raw).ok().map(str::to_owned)
        })))
    }

    /// Recheck persisted URLs under the same rules as new metadata.
    pub fn from_urls(urls: impl IntoIterator<Item = String>) -> Self {
        let mut seen = HashSet::new();
        Self(
            urls.into_iter()
                .filter(|url| url.len() <= MAX_URL && !url.chars().any(char::is_control))
                .filter_map(|s| Url::parse(&s).ok())
                .map(|mut url| {
                    url.set_fragment(None);
                    url
                })
                .filter(|url| {
                    url.as_str().len() <= MAX_URL
                        && matches!(url.scheme(), "http" | "https")
                        && url.has_host()
                        && url.port() != Some(0)
                        && url.username().is_empty()
                        && url.password().is_none()
                        && !url.query_pairs().any(|(key, _)| {
                            matches!(key.as_ref(), "info_hash" | "piece" | "ranges")
                        })
                        && seen.insert(url.clone())
                })
                .take(1024)
                .collect(),
        )
    }
}

impl IntoIterator for HttpSeeds {
    type Item = Url;
    type IntoIter = std::vec::IntoIter<Url>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

struct ByteRanges(Vec<Range<u32>>);
impl ByteRanges {
    fn size(&self) -> Result<u32> {
        ensure!(
            (1..=MAX_RANGES).contains(&self.0.len()),
            "invalid HTTP seed range count"
        );
        self.0.iter().try_fold(0u32, |total, r| {
            ensure!(
                !r.is_empty() && r.end - r.start <= MAX_BODY - total,
                "invalid HTTP seed range length"
            );
            Ok(total + (r.end - r.start))
        })
    }
}

struct SeedQuery {
    hash: [u8; 20],
    piece: u32,
    ranges: Option<ByteRanges>,
}
impl SeedQuery {
    fn target(&self, script: &Url) -> Url {
        let mut url = script.clone();
        let mut query = url.query().unwrap_or_default().to_owned();
        if !query.is_empty() && !query.ends_with('&') {
            query.push('&');
        }
        write!(
            query,
            "info_hash={}&piece={}",
            url_encode_bytes(&self.hash),
            self.piece
        )
        .unwrap();
        if let Some(ranges) = &self.ranges {
            query.push_str("&ranges=");
            for (n, span) in ranges.0.iter().enumerate() {
                if n > 0 {
                    query.push(',');
                }
                write!(query, "{}-{}", span.start, span.end - 1).unwrap();
            }
        }
        url.set_query(Some(&query));
        url
    }
}

#[derive(Clone)]
pub struct HttpSeed(Arc<Script>);

struct Script {
    url: Url,
    slot: tokio::sync::Mutex<()>,
    retry: Mutex<Retry>,
}

impl HttpSeed {
    pub fn new(url: Url) -> Self {
        Self(Arc::new(Script {
            url,
            slot: Default::default(),
            retry: Mutex::new(Retry {
                due: Instant::now(),
                failures: 0,
                corruptions: 0,
            }),
        }))
    }
    pub fn ready_at(&self) -> Instant {
        self.0.retry.lock().unwrap().due
    }

    /// Piece authentication is performed by the same verifier as peer data.
    pub fn corrupt(&self) {
        let mut retry = self.0.retry.lock().unwrap();
        retry.corruptions = retry.corruptions.saturating_add(1);
        let failures = retry.corruptions;
        retry.back_off(failures);
    }
    pub fn verified(&self) {
        self.0.retry.lock().unwrap().corruptions = 0;
    }

    pub async fn fetch(
        &self,
        client: &Client,
        hash: [u8; 20],
        index: u32,
        size: u32,
    ) -> Result<Vec<u8>> {
        self.request(
            client,
            SeedQuery {
                hash,
                piece: index,
                ranges: None,
            },
            size,
        )
        .await
    }

    pub async fn fetch_ranges(
        &self,
        client: &Client,
        hash: [u8; 20],
        index: u32,
        ranges: &[Range<u32>],
    ) -> Result<Vec<u8>> {
        ensure!(ranges.len() <= MAX_RANGES, "too many HTTP seed ranges");
        let ranges = ByteRanges(ranges.to_owned());
        let size = ranges.size()?;
        self.request(
            client,
            SeedQuery {
                hash,
                piece: index,
                ranges: Some(ranges),
            },
            size,
        )
        .await
    }

    async fn request(&self, client: &Client, query: SeedQuery, size: u32) -> Result<Vec<u8>> {
        ensure!(
            (1..=MAX_BODY).contains(&size),
            "invalid HTTP seed piece size"
        );
        // Serialize a script across files. Check the deadline *after* admission
        // so a queued request cannot race a 503 on another file.
        let _slot = self.0.slot.lock().await;
        ensure!(self.ready_at() <= Instant::now(), "HTTP seed deferred");
        let reply = self.0.exchange(client, &query, size).await;
        self.0.retry.lock().unwrap().observe(reply)
    }
}

enum Reply {
    Data(Vec<u8>),
    Retry(Instant),
}

impl Script {
    async fn exchange(&self, client: &Client, query: &SeedQuery, size: u32) -> Result<Reply> {
        let target = query.target(&self.url);
        let mut response = client
            .get(target.clone())
            .header(reqwest::header::ACCEPT_ENCODING, "identity")
            .timeout(Duration::from_secs(60))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        ensure!(response.url() == &target, "unexpected HTTP seed redirect");
        ensure!(
            response
                .headers()
                .get_all(reqwest::header::CONTENT_ENCODING)
                .iter()
                .all(|value| value.as_bytes().eq_ignore_ascii_case(b"identity")),
            "unexpected HTTP seed encoding"
        );
        let status = response.status();
        let limit = match status {
            StatusCode::OK => size as usize,
            StatusCode::SERVICE_UNAVAILABLE => 128,
            _ => bail!("HTTP seed returned {status}"),
        };
        let length = response.content_length().unwrap_or(0);
        ensure!(length <= limit as u64, "oversized HTTP seed reply");
        let mut body = Vec::with_capacity(length as usize);
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            ensure!(
                chunk.len() <= limit - body.len(),
                "oversized HTTP seed reply"
            );
            body.extend_from_slice(&chunk);
        }
        if status == StatusCode::OK {
            ensure!(body.len() == limit, "short HTTP seed reply");
            return Ok(Reply::Data(body));
        }
        let digits = body.trim_ascii();
        ensure!(
            digits.iter().all(u8::is_ascii_digit),
            "invalid HTTP seed retry"
        );
        let seconds = std::str::from_utf8(digits)?.parse()?;
        let due = Instant::now()
            .checked_add(Duration::from_secs(seconds))
            .context("HTTP seed retry too long")?;
        Ok(Reply::Retry(due))
    }
}

struct Retry {
    due: Instant,
    failures: u8,
    corruptions: u8,
}

impl Retry {
    fn observe(&mut self, outcome: Result<Reply>) -> Result<Vec<u8>> {
        match outcome {
            Ok(Reply::Data(bytes)) => {
                self.failures = 0;
                Ok(bytes)
            }
            Ok(Reply::Retry(due)) => {
                self.due = self.due.max(due);
                bail!("HTTP seed temporarily busy")
            }
            Err(e) => {
                self.failures = self.failures.saturating_add(1);
                self.back_off(self.failures);
                Err(e)
            }
        }
    }

    fn back_off(&mut self, count: u8) {
        // The BEP 17 prototype starts at thirty seconds and lengthens
        // the delay after three retries. Bound the local delay at 30 min.
        let seconds = (30u64 << count.saturating_sub(3).min(6)).min(1800);
        self.due = self.due.max(Instant::now() + Duration::from_secs(seconds));
    }
}

mod server;
pub use server::HttpSeedOrigin;
pub(crate) use server::Publication;

#[cfg(test)]
mod tests;
