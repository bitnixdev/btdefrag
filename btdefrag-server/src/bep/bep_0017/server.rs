//! A dedicated HTTP seed listener exposes only approved active swarms.
//! Piece data stays separate from the administrative web UI.
use super::{ByteRanges, MAX_RANGES, MAX_URL, SeedQuery};
use crate::{
    bep::{bep_0003::bencode::Bencoded, bep_0009::MetadataSource},
    storage::verification::PieceChecks,
    swarm::{inbound::SwarmRoutes, network::SwarmNetwork, seeding::SeedView},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    extract::{RawQuery, State},
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;
use percent_encoding::percent_decode_str;
use std::{num::NonZeroU32, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, OwnedMutexGuard, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

/// The peer route also owns authorization for an optional HTTP listener.
/// Never keep an active seed alive on behalf of an HTTP request.
#[derive(Clone)]
pub(crate) struct Publication {
    view: watch::Receiver<Arc<SeedView>>,
    stop: CancellationToken,
    checks: Arc<PieceChecks>,
    uploads: watch::Sender<u64>,
}

impl Publication {
    pub(crate) fn for_swarm(
        network: &SwarmNetwork,
        info: Option<&Arc<Vec<u8>>>,
        checks: Option<Arc<PieceChecks>>,
        selective: bool,
        contents: &watch::Sender<Arc<SeedView>>,
        stop: &CancellationToken,
        uploads: watch::Sender<u64>,
    ) -> Option<Self> {
        if selective || !network.allows_exchange() {
            return None;
        }
        let info = info?;
        if Bencoded::new(info)
            .dictionary_value(b"root hash")
            .ok()?
            .is_some()
        {
            return None;
        }
        MetadataSource::verified(network.wire_hashes().next()?, Some(info.clone())).size()?;
        Some(Self {
            checks: checks?,
            view: contents.subscribe(),
            stop: stop.clone(),
            uploads,
        })
    }

    fn current(&self, initial: &Arc<SeedView>) -> bool {
        !self.stop.is_cancelled()
            && self.view.has_changed().is_ok()
            && Arc::ptr_eq(initial, &self.view.borrow())
    }
}

impl TryFrom<&str> for SeedQuery {
    type Error = anyhow::Error;
    fn try_from(query: &str) -> Result<Self> {
        ensure!(query.len() <= MAX_URL, "HTTP seed query too long");
        let mut hash = None;
        let mut piece = None;
        let mut ranges = None;
        // Form parsing through strings would replace non-UTF8 hash bytes.
        for field in query.split('&') {
            let (key, value) = field.split_once('=').unwrap_or((field, ""));
            let key = percent_decode_str(key).decode_utf8()?;
            let value = value.replace('+', " ");
            let decoded = percent_decode_str(&value);
            match key.as_ref() {
                "info_hash" => {
                    ensure!(hash.is_none(), "duplicate info hash");
                    hash = Some(
                        decoded
                            .collect::<Vec<u8>>()
                            .try_into()
                            .ok()
                            .context("invalid info hash length")?,
                    );
                }
                "piece" => {
                    ensure!(piece.is_none(), "duplicate piece");
                    let digits = decoded.decode_utf8()?;
                    ensure!(digits.bytes().all(|v| v.is_ascii_digit()), "invalid piece");
                    piece = Some(digits.parse()?);
                }
                "ranges" => {
                    ensure!(ranges.is_none(), "duplicate ranges");
                    let mut spans = Vec::new();
                    for range in decoded.decode_utf8()?.split(',') {
                        ensure!(spans.len() < MAX_RANGES, "too many HTTP seed ranges");
                        let (left, right) = range.split_once('-').context("invalid range")?;
                        ensure!(
                            left.bytes()
                                .chain(right.bytes())
                                .all(|c| c.is_ascii_digit()),
                            "invalid bound"
                        );
                        let end = right
                            .parse::<u32>()?
                            .checked_add(1)
                            .context("range overflow")?;
                        spans.push(left.parse()?..end);
                    }
                    let requested = ByteRanges(spans);
                    requested.size()?;
                    ranges = Some(requested);
                }
                _ => {}
            }
        }
        Ok(Self {
            hash: hash.context("missing info hash")?,
            piece: piece.context("missing piece")?,
            ranges,
        })
    }
}

/// Hold the permit while the response is queued, so a slow reader
/// cannot force multiple large pieces to be buffered simultaneously.
struct Upload {
    contents: Vec<u8>,
    uploads: watch::Sender<u64>,
    _permit: OwnedMutexGuard<Instant>,
}

impl AsRef<[u8]> for Upload {
    fn as_ref(&self) -> &[u8] {
        &self.contents
    }
}

enum Rejection {
    Malformed,
    Missing,
    Busy(u64),
}

impl IntoResponse for Rejection {
    fn into_response(self) -> Response {
        match self {
            Self::Malformed => StatusCode::BAD_REQUEST.into_response(),
            Self::Missing => StatusCode::NOT_FOUND.into_response(),
            Self::Busy(seconds) => {
                (StatusCode::SERVICE_UNAVAILABLE, seconds.to_string()).into_response()
            }
        }
    }
}

#[derive(Clone)]
pub struct HttpSeedOrigin {
    routes: SwarmRoutes,
    bytes_per_second: NonZeroU32,
    next: Arc<Mutex<Instant>>,
}

impl HttpSeedOrigin {
    pub fn new(routes: SwarmRoutes, bytes_per_second: NonZeroU32) -> Self {
        Self {
            routes,
            bytes_per_second,
            next: Arc::new(Mutex::new(Instant::now())),
        }
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/seed", get(Self::request))
            .with_state(self)
    }

    async fn request(
        State(server): State<Self>,
        RawQuery(raw): RawQuery,
        method: Method,
    ) -> Result<impl IntoResponse, Rejection> {
        let query = SeedQuery::try_from(raw.as_deref().unwrap_or_default())
            .map_err(|_| Rejection::Malformed)?;
        let body = server.serve(query).await?;
        // Only GET hands a payload to HTTP. Account the returned ranges,
        // not the whole verified piece or the rate limiter's disk charge.
        if method == Method::GET {
            body.uploads.send_modify(|total| {
                *total = total.saturating_add(body.contents.len() as u64);
            });
        }
        Ok((
            [(header::CACHE_CONTROL, "no-store")],
            Bytes::from_owner(body),
        ))
    }

    async fn serve(&self, query: SeedQuery) -> Result<Upload, Rejection> {
        let source = self
            .routes
            .http_seed(&query.hash)
            .await
            .ok_or(Rejection::Missing)?;
        let view = source.view.borrow().clone();
        if !source.current(&view) {
            return Err(Rejection::Missing);
        }
        let layout = view.source_for(query.piece).ok_or(Rejection::Missing)?;
        let full = layout
            .piece_size(query.piece)
            .map_err(|_| Rejection::Missing)?;
        let length = source
            .checks
            .size(query.hash, query.piece, full)
            .ok_or(Rejection::Missing)?;
        let ranges = query.ranges.unwrap_or_else(|| ByteRanges(vec![0..length]));
        let requested = ranges.size().map_err(|_| Rejection::Malformed)?;
        if ranges.0.iter().any(|r| r.end > length) {
            return Err(Rejection::Malformed);
        }
        let mut permit = self
            .next
            .clone()
            .try_lock_owned()
            .map_err(|_| Rejection::Busy(1))?;
        let now = Instant::now();
        if *permit > now {
            return Err(Rejection::Busy((*permit - now).as_secs_f64().ceil() as u64));
        }
        // A partial request still reads and verifies a full piece. Charge
        // the larger of disk and wire bytes, including failed reads.
        let nanos = (u64::from(requested.max(full)) * 1_000_000_000)
            .div_ceil(u64::from(self.bytes_per_second.get()));
        *permit = now + Duration::from_nanos(nanos);
        let piece = layout
            .read_piece(query.piece)
            .await
            .map_err(|_| Rejection::Busy(1))?;
        let checks = source.checks.clone();
        let contents = tokio::task::spawn_blocking(move || {
            if !checks.verify(query.piece, &piece) {
                return Err(Rejection::Missing);
            }
            if ranges.0.as_slice() == [0..full] {
                return Ok(piece);
            }
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(requested as usize)
                .map_err(|_| Rejection::Busy(1))?;
            for span in ranges.0 {
                bytes.extend_from_slice(&piece[span.start as usize..span.end as usize]);
            }
            Ok(bytes)
        })
        .await
        .map_err(|_| Rejection::Busy(1))??;
        if !source.current(&view) {
            return Err(Rejection::Missing);
        }
        Ok(Upload {
            contents,
            uploads: source.uploads,
            _permit: permit,
        })
    }
}

#[cfg(test)]
mod tests;
