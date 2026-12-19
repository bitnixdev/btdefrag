//! BEP 48. A scrape is an explicit read, independent of swarm registration.
//! Both transports answer in the caller's order, with one entry for each
//! distinct twenty-byte wire identity. Missing rows do not imply zero peers.
mod grpc;

use crate::bep::{
    bep_0003::{bencode::Bencoded, http::url_encode_bytes},
    bep_0015::ScrapeResult,
    bep_0021::IncompletePeers,
};
use crate::tracker::TrackerClient;
use anyhow::{Context, Result, bail, ensure};
use serde_bencode::value::Value;
use std::collections::{HashMap, HashSet};
use url::Url;

type Topic = [u8; 20];

/// Operator-supplied URL. Preserve any passkey in the path or query.
/// Use only the last literal occurrence of "announce" in the path.
struct Tracker(Url);

impl TryFrom<Url> for Tracker {
    type Error = anyhow::Error;
    fn try_from(mut url: Url) -> Result<Self> {
        ensure!(
            url.has_host() && url.port() != Some(0),
            "invalid tracker authority"
        );
        url.set_fragment(None);
        match url.scheme() {
            "udp" => ensure!(url.port().is_some(), "UDP requires a tracker port"),
            "http" | "https" => {
                ensure!(
                    url.path().contains("announce"),
                    "HTTP tracker must contain announce in its path"
                );
                ensure!(
                    !url.query_pairs()
                        .any(|(key, _)| matches!(key.as_ref(), "info_hash" | "peer_id" | "event")),
                    "tracker URL already contains swarm parameters"
                );
            }
            _ => bail!("expected HTTP, HTTPS or UDP tracker"),
        }
        Ok(Self(url))
    }
}

impl Tracker {
    fn endpoint(&self) -> Result<Url> {
        let mut url = self.0.clone();
        let mut path = url.path().to_owned();
        let offset = path.rfind("announce").context("missing announce path")?;
        path.replace_range(offset..offset + "announce".len(), "scrape");
        url.set_path(&path);
        Ok(url)
    }
}

/// Bound a single RPC separately from transport batches. Even under maximal
/// escaping 64 HTTP topics add less than 4.5 KiB to a tracker URL.
pub(crate) struct Scrape {
    tracker: Tracker,
    hashes: Vec<Topic>,
}

impl TryFrom<(&str, &[String])> for Scrape {
    type Error = anyhow::Error;
    fn try_from((url, topics): (&str, &[String])) -> Result<Self> {
        ensure!(
            (1..=1024).contains(&topics.len()),
            "expected 1 to 1024 info hashes"
        );
        let tracker = Tracker::try_from(Url::parse(url).context("invalid tracker URL")?)?;
        let mut seen = HashSet::new();
        let mut hashes = Vec::new();
        for topic in topics {
            ensure!(
                matches!(topic.len(), 40 | 64),
                "expected a 40 or 64 digit hexadecimal info hash"
            );
            let mut digest = [0; 32];
            hex::decode_to_slice(topic, &mut digest[..topic.len() / 2])
                .context("invalid hexadecimal info hash")?;
            let hash = *digest.first_chunk::<20>().unwrap();
            if seen.insert(hash) {
                hashes.push(hash);
            }
        }
        Ok(Self { tracker, hashes })
    }
}

impl AsRef<Url> for Scrape {
    fn as_ref(&self) -> &Url {
        &self.tracker.0
    }
}

impl Scrape {
    /// Revalidate a replacement transport selected by DNS preferences.
    pub(crate) fn targeting(&self, url: Url) -> Result<Self> {
        Ok(Self {
            tracker: Tracker::try_from(url)?,
            hashes: self.hashes.clone(),
        })
    }

    pub(crate) async fn exchange(&self, client: &TrackerClient) -> Result<ScrapeReport> {
        if self.as_ref().scheme() == "udp" {
            let rows = client
                .scrape_udp(self.as_ref().as_str(), &self.hashes)
                .await?;
            return Ok(ScrapeReport(
                rows.into_iter()
                    .map(|(hash, counts)| (hash, Some(counts.into())))
                    .collect(),
            ));
        }
        let endpoint = self.tracker.endpoint()?;
        let mut rows = Vec::with_capacity(self.hashes.len());
        for hashes in self.hashes.chunks(64) {
            let mut request = endpoint.clone();
            let mut query = endpoint.query().unwrap_or_default().to_owned();
            for hash in hashes {
                if !query.is_empty() && !query.ends_with('&') {
                    query.push('&');
                }
                query.push_str("info_hash=");
                query.push_str(&url_encode_bytes(hash));
            }
            request.set_query(Some(&query));
            let body = client
                .scrape_query(endpoint.as_str(), hashes)
                .send(client.scrape_http(&request))
                .await?;
            let mut files = Files::try_from(body.as_slice())?;
            // A tracker can omit unknown entries or return data for other
            // swarms. Never expose rows which were not requested.
            rows.extend(hashes.iter().map(|hash| (*hash, files.0.remove(hash))));
        }
        Ok(ScrapeReport(rows))
    }
}

pub(crate) struct ScrapeReport(Vec<(Topic, Option<Counts>)>);

struct Files(HashMap<Topic, Counts>);

impl TryFrom<&[u8]> for Files {
    type Error = anyhow::Error;
    fn try_from(bytes: &[u8]) -> Result<Self> {
        Bencoded::new(bytes).validate()?;
        let Value::Dict(mut envelope) = serde_bencode::from_bytes(bytes)? else {
            bail!("expected scrape dictionary")
        };
        // A refusal takes precedence even if the tracker also supplied rows.
        ensure!(
            !envelope.contains_key(b"failure reason".as_slice()),
            "tracker declined scrape"
        );
        let Some(Value::Dict(files)) = envelope.remove(b"files".as_slice()) else {
            bail!("missing scrape files dictionary")
        };
        let mut rows = HashMap::with_capacity(files.len());
        for (hash, row) in files {
            let topic = hash
                .try_into()
                .map_err(|_| anyhow::anyhow!("expected 20-byte scrape key"))?;
            rows.insert(topic, Counts::try_from(row)?);
        }
        Ok(Self(rows))
    }
}

struct Counts {
    complete: u64,
    downloaded: u64,
    incomplete: u64,
    downloaders: Option<u64>,
    partial_seeds: Option<u64>,
}

impl TryFrom<Value> for Counts {
    type Error = anyhow::Error;
    fn try_from(row: Value) -> Result<Self> {
        let Value::Dict(counters) = row else {
            bail!("expected scrape row dictionary")
        };
        let count = |name: &[u8]| -> Result<u64> {
            let Some(Value::Int(n)) = counters.get(name) else {
                bail!("missing or invalid scrape counter")
            };
            u64::try_from(*n).context("negative scrape counter")
        };
        let incomplete = count(b"incomplete")?;
        let downloaders = counters
            .contains_key(b"downloaders".as_slice())
            .then(|| count(b"downloaders"))
            .transpose()?;
        let partial_seeds = IncompletePeers::try_from((incomplete, downloaders))?.partial_seeds();
        Ok(Self {
            complete: count(b"complete")?,
            downloaded: count(b"downloaded")?,
            incomplete,
            downloaders,
            partial_seeds,
        })
    }
}

impl From<ScrapeResult> for Counts {
    fn from(row: ScrapeResult) -> Self {
        let (seeders, completed, leechers) = row.into();
        Self {
            complete: seeders.into(),
            downloaded: completed.into(),
            incomplete: leechers.into(),
            downloaders: None,
            partial_seeds: None,
        }
    }
}

#[cfg(test)]
mod tests;
