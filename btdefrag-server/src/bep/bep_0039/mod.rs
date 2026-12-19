//! BEP 39. The local torrent explicitly chosen for a subscription pins its
//! publisher. BEP 35 covers info and the publisher's optional signed info.
//! A response's outer dictionary must not add network destinations.
mod subscriptions;
pub use subscriptions::Updates;

use super::{
    bep_0003::bencode::Bencoded, bep_0027::Discovery, bep_0035::PinnedOriginator,
    bep_0036::FeedClient,
};
use crate::torrent::{Metainfo, Verification};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};
use url::Url;

/// A publisher-supplied HTTP(S) endpoint. Only the subscriber can add
/// the current info hash, exactly once and after the existing query.
pub(crate) struct UpdateUrl(Url);

impl TryFrom<&[u8]> for UpdateUrl {
    type Error = anyhow::Error;
    fn try_from(raw: &[u8]) -> Result<Self> {
        ensure!(raw.len() <= 8192, "update URL too long");
        let mut url = Url::parse(std::str::from_utf8(raw)?)?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
                && url.port() != Some(0)
                && !url
                    .query_pairs()
                    .any(|(key, _)| key.eq_ignore_ascii_case("info_hash")),
            "invalid or ambiguous update URL"
        );
        url.set_fragment(None);
        Ok(Self(url))
    }
}

impl UpdateUrl {
    fn for_topic(mut self, topic: &str) -> Url {
        self.0.query_pairs_mut().append_pair("info_hash", topic);
        self.0
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        String::from(self.0).into_bytes()
    }
}

/// A real torrent, with the complete envelope retained for signature checks.
struct Publication {
    encoded: Vec<u8>,
    meta: Metainfo,
}

impl TryFrom<Vec<u8>> for Publication {
    type Error = anyhow::Error;
    fn try_from(encoded: Vec<u8>) -> Result<Self> {
        let meta = Metainfo::parse(&encoded)?;
        ensure!(
            Discovery::try_from(meta.info_dict_bytes.as_slice())?.allows_exchange(),
            "private torrents cannot participate in an update feed"
        );
        Ok(Self { encoded, meta })
    }
}

impl Publication {
    // The BEP 39 parameter is a hex info hash. Truncation of pure v2
    // hashes applies to the peer wire and trackers. Hybrids also have v1.
    fn topic(&self) -> String {
        match &self.meta.verification {
            Verification::V2(v2) => hex::encode(v2.identity_bytes()),
            _ => hex::encode(self.meta.info_hash),
        }
    }

    fn field(&self, key: &[u8]) -> Result<Option<&[u8]>> {
        Bencoded::new(&self.meta.info_dict_bytes)
            .dictionary_value(key)?
            .map(|raw| Bencoded::new(raw).byte_string())
            .transpose()
    }

    fn issuer(&self) -> Result<PinnedOriginator> {
        PinnedOriginator::from_der(
            self.field(b"originator")?
                .context("automatic updates require an originator certificate")?,
        )
    }

    fn request(&self, signed: Option<&[u8]>) -> Result<Option<Url>> {
        let raw = match signed {
            Some(override_url) => override_url,
            None => match self.field(b"update-url")? {
                Some(url) => url,
                None => return Ok(None),
            },
        };
        Ok(Some(UpdateUrl::try_from(raw)?.for_topic(&self.topic())))
    }

    /// An explicitly selected file can supply an ordinary feed URL even
    /// without a signature. Only its originator can override that URL.
    fn initial(&self) -> Result<Url> {
        let signed = self
            .issuer()
            .ok()
            .and_then(|issuer| issuer.verify(&self.encoded).ok())
            .map(|proof| proof.signed_bytes(b"update-url"))
            .transpose()?
            .flatten();
        self.request(signed)?.context("torrent has no update URL")
    }

    fn download(self, authorized: &HashSet<String>) -> Result<Metainfo> {
        // Rebuild the envelope from authenticated data, preserving only
        // trackers already approved in the local torrent and still listed.
        let layers = self
            .meta
            .rooted_files()
            .filter_map(|(_, root, bytes)| bytes.map(|layer| (root.to_vec(), layer.to_vec())))
            .collect();
        let mut tiers = self.meta.tracker_url_tiers;
        for tier in &mut tiers {
            tier.retain(|url| authorized.contains(url));
        }
        tiers.retain(|tier| !tier.is_empty());
        // Parsed local hints can only select candidates for piece verification.
        // Keep the original envelope's unsigned network destinations out.
        Ok(Metainfo {
            local_hints: self.meta.local_hints,
            ..Metainfo::restore(&self.meta.info_dict_bytes, layers, tiers)?
        })
    }
}

/// Store retirement with the original hash, including the terminal state.
/// A restart with the same subscription cannot resurrect an obsolete URL.
#[derive(Serialize, Deserialize)]
struct Cursor {
    visited: BTreeSet<String>,
    request: Option<String>,
}

impl Cursor {
    fn advance(&self, topic: String, request: Option<Url>) -> Self {
        let mut visited = self.visited.clone();
        visited.insert(topic);
        Self {
            request: request.map(Into::into).filter(|_| visited.len() < 4096),
            visited,
        }
    }
}

struct Subscription {
    key: String,
    issuer: PinnedOriginator,
    pin: Vec<u8>,
    trackers: HashSet<String>,
    cursor: Cursor,
}

impl Subscription {
    fn from_source(source: Publication) -> Result<Self> {
        let topic = source.topic();
        let key = format!("bep39:{topic}");
        let pin = source
            .field(b"originator")?
            .context("automatic updates require an originator certificate")?
            .to_vec();
        let issuer = PinnedOriginator::from_der(&pin)?;
        let cursor = Cursor {
            visited: BTreeSet::from([topic]),
            request: Some(source.initial()?.into()),
        };
        Ok(Self {
            key,
            issuer,
            pin,
            trackers: source
                .meta
                .tracker_url_tiers
                .into_iter()
                .flatten()
                .collect(),
            cursor,
        })
    }

    /// The local pin signs this result. A different originator declaration
    /// cannot transfer future download authority without a new opt-in.
    fn successor(
        &self,
        received: Publication,
        client: &FeedClient,
    ) -> Result<Option<(Metainfo, Cursor)>> {
        let topic = received.topic();
        if self.cursor.visited.contains(&topic) {
            return Ok(None);
        }
        let proof = self.issuer.verify(&received.encoded)?;
        // A changed or malformed originator, or an invalid continuation,
        // ends this subscription. The authenticated files remain usable.
        let same_origin = match received.field(b"originator") {
            Ok(None) => true,
            Ok(Some(cert)) => cert == self.pin,
            Err(_) => false,
        };
        let next = if same_origin {
            proof
                .signed_bytes(b"update-url")
                .and_then(|url| received.request(url))
                .unwrap_or_default()
        } else {
            None
        };
        // Keep a valid signed edition even when the client would always
        // reject its continuation. Transient DNS and HTTP failures can retry.
        let cursor = self
            .cursor
            .advance(topic, next.filter(|url| client.check_endpoint(url).is_ok()));
        Ok(Some((received.download(&self.trackers)?, cursor)))
    }
}
