//! GetRight-style mirrors. Only the outer torrent envelope supplies URLs.
//! Each URL owns its own connection pool and failure policy. The shared
//! transfer path also supports BEP 17 scripts, with their distinct retries.
mod ranges;
mod route;
use super::{
    bep_0003::{bencode::Bencoded, piece_map::PieceMap},
    bep_0017::{HttpSeed, HttpSeeds},
    bep_0027::Discovery,
};
use crate::torrent::Metainfo;
use anyhow::Result;
use ranges::{Files, Interrupted};
use reqwest::Client;
pub(crate) use route::WebAccess;
use serde::{Deserialize, Serialize};
use serde_bencode::value::Value;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{collections::HashSet, ops::Range, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};
use url::Url;

const RETRY: Duration = Duration::from_secs(30);
const MAX_URL: usize = 8192;
const MAX_PIECE: i64 = 64 * 1024 * 1024;

/// Persist the two kinds separately. A script's info_hash query must
/// never be applied to an ordinary mirror, including after a restart.
#[derive(Default, Serialize, Deserialize)]
pub struct WebSeeds {
    #[serde(rename = "url-list")]
    roots: Vec<String>,
    httpseeds: Vec<String>,
}

impl WebSeeds {
    pub(crate) fn from_metainfo(bytes: &[u8]) -> Self {
        // The caller already validated the entire torrent envelope.
        let list = Bencoded::new(bytes)
            .dictionary_value(b"url-list")
            .ok()
            .flatten()
            .and_then(|raw| serde_bencode::from_bytes::<Value>(raw).ok());
        let entries = match list {
            Some(Value::List(items)) => items,
            Some(value @ Value::Bytes(_)) => vec![value],
            _ => Vec::new(),
        };
        let roots = entries.into_iter().filter_map(|item| match item {
            Value::Bytes(bytes) => String::from_utf8(bytes).ok(),
            _ => None,
        });
        Self {
            roots: Self::mirrors(roots).map(String::from).collect(),
            httpseeds: HttpSeeds::from_metainfo(bytes)
                .into_iter()
                .map(String::from)
                .collect(),
        }
    }

    // Retain unsupported, well-formed URL hints in the catalog. Only
    // approved transports can bind a request to a live endpoint.
    fn mirrors(urls: impl IntoIterator<Item = String>) -> impl Iterator<Item = Url> {
        let mut seen = HashSet::new();
        urls.into_iter()
            .filter(|raw| raw.len() <= MAX_URL && !raw.chars().any(char::is_control))
            .filter_map(|raw| Url::parse(&raw).ok())
            .map(|mut url| {
                url.set_fragment(None);
                url
            })
            .filter(move |url| {
                url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.port() != Some(0)
                    && url.as_str().len() <= MAX_URL
                    && seen.insert(url.clone())
            })
            .take(1024)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.roots.is_empty() && self.httpseeds.is_empty()
    }

    fn permits(info: &[u8]) -> Result<bool> {
        Ok(Discovery::try_from(info)?.allows_exchange()
            && Bencoded::new(info)
                .dictionary_value(b"root hash")?
                .is_none())
    }

    pub(crate) fn bind(
        &self,
        meta: &Metainfo,
        positions: &[(i64, usize)],
    ) -> Result<Option<Arc<WebTorrent>>> {
        if self.is_empty()
            || !(1..=MAX_PIECE).contains(&meta.piece_length)
            || !Self::permits(&meta.info_dict_bytes)?
        {
            return Ok(None);
        }
        let mirrors = Self::mirrors(self.roots.iter().cloned())
            .filter(|url| matches!(url.scheme(), "http" | "https"))
            .map(Endpoint::Root);
        let scripts = HttpSeeds::from_urls(self.httpseeds.iter().cloned())
            .into_iter()
            .map(Endpoint::Script);
        let endpoints: Vec<_> = mirrors.chain(scripts).collect();
        if endpoints.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(WebTorrent {
            files: Files::new(meta, positions)?,
            endpoints,
            cursor: AtomicUsize::new(0),
        })))
    }
}

pub(crate) struct WebTorrent {
    files: Files,
    endpoints: Vec<Endpoint>,
    cursor: AtomicUsize,
}

pub(crate) struct Batch {
    pub(crate) payload: u64,
    pub(crate) pieces: Vec<(u32, Vec<u8>)>,
}

impl Batch {
    fn discarded(payload: u64) -> Self {
        Self {
            payload,
            pieces: Vec::new(),
        }
    }
}

enum Attempt {
    Retired,
    Wait(Instant),
    Reply(Batch),
}

impl WebTorrent {
    /// A cooling script never blocks an available mirror. The only wait
    /// between attempts is the earliest surviving endpoint's deadline.
    pub(crate) async fn download(
        &self,
        access: &WebAccess,
        map: PieceMap,
        gap: Range<u64>,
        authenticate: impl Fn(u32, &[u8]) -> Result<bool>,
    ) -> Result<Option<Batch>> {
        // Successive requests rotate across all URLs, including BEP 17
        // scripts. Count skipped endpoints so a busy first mirror cannot
        // give the script behind it two consecutive turns.
        let count = self.endpoints.len();
        let first = self.cursor.fetch_add(1, Ordering::Relaxed) % count;
        let mut earliest: Option<Instant> = None;
        for turn in 0..count {
            let mirror = access.lease(&self.endpoints[(first + turn) % count]);
            match mirror
                .attempt(access, &self.files, map, gap.clone(), &authenticate)
                .await?
            {
                Attempt::Retired => {}
                Attempt::Wait(until) => earliest = Some(earliest.map_or(until, |t| t.min(until))),
                Attempt::Reply(batch) => {
                    self.cursor.fetch_add(turn, Ordering::Relaxed);
                    return Ok(Some(batch));
                }
            }
        }
        let Some(deadline) = earliest else {
            return Ok(None);
        };
        tokio::time::sleep_until(deadline).await;
        // Peers may have filled the old gap during the cooldown.
        // Re-enter selection before scheduling another request.
        Ok(Some(Batch::discarded(0)))
    }
}

/// A script and a file mirror may use the same URL. Their wire requests,
/// limits and retry policies are independent. Keep opaque query tokens.
#[derive(Clone, Eq, Hash, PartialEq)]
enum Endpoint {
    Root(Url),
    Script(Url),
}

impl Endpoint {
    fn open(&self) -> Mirror {
        match self {
            Self::Root(url) => Mirror::new(url.clone(), None),
            Self::Script(url) => Mirror::new(url.clone(), Some(HttpSeed::new(url.clone()))),
        }
    }
}

struct Mirror {
    base: Url,
    script: Option<HttpSeed>,
    session: Mutex<Session>,
}

struct Session {
    due: Option<Instant>,
    client: Option<Client>,
}

impl Mirror {
    fn new(base: Url, script: Option<HttpSeed>) -> Self {
        Self {
            base,
            script,
            session: Mutex::new(Session {
                due: Some(Instant::now()),
                client: None,
            }),
        }
    }

    async fn attempt(
        &self,
        access: &WebAccess,
        files: &Files,
        map: PieceMap,
        gap: Range<u64>,
        authenticate: &impl Fn(u32, &[u8]) -> Result<bool>,
    ) -> Result<Attempt> {
        // Hold one lease from the transport decision through authentication.
        // Other selections in this swarm cannot race a corrupt reply.
        let mut session = self.session.lock().await;
        let Some(due) = session.due else {
            return Ok(Attempt::Retired);
        };
        if due > Instant::now() {
            return Ok(Attempt::Wait(due));
        }
        let _permit = access.admit().await?;
        let client = match &session.client {
            Some(client) => client,
            None => match access.client(&self.base) {
                Ok(client) => session.client.insert(client),
                Err(_) => {
                    session.due = None;
                    return Ok(Attempt::Retired);
                }
            },
        };
        let run = files.request(map, gap, self.script.is_some());
        let result = match &self.script {
            Some(script) => files
                .script(client, script, &run)
                .await
                .map_err(|_| Interrupted(0)),
            None => files.fetch(client, &self.base, &run).await,
        };
        let (bytes, payload) = match result {
            Ok(batch) => batch,
            Err(Interrupted(payload)) => {
                let now = Instant::now();
                let deadline = self.script.as_ref().map_or(now + RETRY, |s| {
                    s.ready_at().max(now + Duration::from_secs(1))
                });
                session.due = Some(deadline);
                return Ok(if payload == 0 {
                    Attempt::Wait(deadline)
                } else {
                    Attempt::Reply(Batch::discarded(payload))
                });
            }
        };

        for (part, bytes) in bytes.chunks(run.piece_length).enumerate() {
            let index = run.first + part as u32;
            if !authenticate(index, bytes)? {
                // BEP 19 requires closing the connection and discarding
                // the URL. BEP 17 scripts have a separate backoff policy.
                session.client = None;
                session.due = self.script.as_ref().map(|seed| {
                    seed.corrupt();
                    seed.ready_at()
                });
                return Ok(Attempt::Reply(Batch::discarded(payload)));
            }
        }
        let pieces = if bytes.len() <= run.piece_length {
            vec![(run.first, bytes)]
        } else {
            bytes
                .chunks(run.piece_length)
                .enumerate()
                .map(|(part, chunk)| (run.first + part as u32, chunk.to_vec()))
                .collect()
        };
        if let Some(script) = &self.script {
            script.verified();
        }
        Ok(Attempt::Reply(Batch { payload, pieces }))
    }
}
#[cfg(test)]
mod tests;
