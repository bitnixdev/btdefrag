//! Parse the original exact topics and retain ordered extension parameters.
//! Tracker URLs may contain passkeys. Never display the original magnet in errors.
use super::MetadataIdentity;
use anyhow::{Context, Result, bail, ensure};
use data_encoding::BASE32_NOPAD;
use url::{Host, Url};

/// Persist the discovery topic even when only tracker peers are allowed.
/// A v2-only seed need not recognize a hybrid torrent's v1 hash.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct PeerHints {
    swarm: [u8; 20],
    peers: Vec<std::net::SocketAddr>,
}

impl PeerHints {
    pub(crate) fn for_swarm(
        self: std::sync::Arc<Self>,
        primary: [u8; 20],
        secondary: Option<[u8; 20]>,
        public: bool,
    ) -> Option<std::sync::Arc<Self>> {
        if self.swarm != primary && Some(self.swarm) != secondary {
            return None;
        }
        if self.swarm == primary && (self.peers.is_empty() || !public) {
            return None;
        }
        if !public && !self.peers.is_empty() {
            return Some(std::sync::Arc::new(Self {
                swarm: self.swarm,
                peers: Vec::new(),
            }));
        }
        Some(self)
    }

    pub(crate) fn on_secondary(&self, hash: [u8; 20]) -> bool {
        self.swarm == hash
    }

    pub(crate) fn topic(&self) -> [u8; 20] {
        self.swarm
    }
    pub(crate) fn contacts(&self) -> impl Iterator<Item = (std::net::SocketAddr, [u8; 20])> + '_ {
        self.peers.iter().take(64).copied().map(|p| (p, self.swarm))
    }
}

impl From<([u8; 20], Vec<std::net::SocketAddr>)> for PeerHints {
    fn from((swarm, peers): ([u8; 20], Vec<std::net::SocketAddr>)) -> Self {
        Self { swarm, peers }
    }
}

pub struct Magnet {
    identity: MetadataIdentity,
    parameters: Vec<(String, String)>,
    had_trackers: bool,
}

impl Magnet {
    /// An embedded link can constrain the exact topic and file selection.
    /// Only the user can supply direct peers or other discovery overrides.
    pub(crate) fn in_feed(&self, permits_tracker: impl Fn(&str) -> bool) -> Self {
        Self {
            identity: self.identity,
            had_trackers: self.had_trackers,
            parameters: self
                .parameters
                .iter()
                .filter(|(name, value)| match name.as_str() {
                    "xt" | "so" | "dn" => true,
                    "tr" => permits_tracker(value),
                    _ => false,
                })
                .cloned()
                .collect(),
        }
    }

    pub fn is_trackerless(&self) -> bool {
        !self.had_trackers && self.trackers().next().is_none()
    }

    pub fn identity(&self) -> MetadataIdentity {
        self.identity
    }

    pub fn wire_hash(&self) -> [u8; 20] {
        self.identity.wire_hash()
    }

    pub fn parameters<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.parameters
            .iter()
            .filter_map(move |(key, value)| (key == name).then_some(value.as_str()))
    }

    pub fn peers(&self) -> impl Iterator<Item = &str> {
        self.parameters("x.pe")
    }

    pub fn trackers(&self) -> impl Iterator<Item = &str> {
        self.parameters("tr")
    }
}

impl TryFrom<&str> for Magnet {
    type Error = anyhow::Error;

    fn try_from(text: &str) -> Result<Self> {
        let uri = Url::parse(text).context("invalid magnet URI")?;
        ensure!(
            uri.scheme() == "magnet" && uri.cannot_be_a_base() && uri.path().is_empty(),
            "expected magnet URI"
        );
        let mut parameters = Vec::new();
        let mut v1 = None;
        let mut v2 = None;
        for (name, value) in uri.query_pairs() {
            let mut value = value.into_owned();
            match name.as_ref() {
                "xt" => {
                    let Some((namespace, hash)) = value.rsplit_once(':') else {
                        continue;
                    };
                    if namespace.eq_ignore_ascii_case("urn:btih") {
                        let decoded = match hash.len() {
                            40 => hex::decode(hash).context("invalid btih hex")?,
                            32 => BASE32_NOPAD
                                .decode(hash.to_ascii_uppercase().as_bytes())
                                .context("invalid btih base32")?,
                            _ => bail!("invalid btih length"),
                        };
                        let hash: [u8; 20] = decoded
                            .try_into()
                            .map_err(|_| anyhow::anyhow!("invalid btih"))?;
                        ensure!(
                            v1.replace(hash).is_none_or(|prior| prior == hash),
                            "conflicting btih topics"
                        );
                    } else if namespace.eq_ignore_ascii_case("urn:btmh") {
                        // SHA2-256 multihash code 0x12 and digest length 0x20.
                        let Some(hex) = hash.strip_prefix("1220") else {
                            bail!("unsupported btmh multihash")
                        };
                        let mut hash = [0; 32];
                        hex::decode_to_slice(hex, &mut hash).context("invalid btmh digest")?;
                        ensure!(
                            v2.replace(hash).is_none_or(|prior| prior == hash),
                            "conflicting btmh topics"
                        );
                    }
                }
                "x.pe" => {
                    let (host, port) = value.rsplit_once(':').context("missing peer port")?;
                    ensure!(
                        !host.is_empty()
                            && !host.contains('%')
                            && port.bytes().all(|b| b.is_ascii_digit()),
                        "invalid peer address"
                    );
                    let host = Host::parse(host).context("invalid peer hostname")?;
                    let port = port
                        .parse::<std::num::NonZeroU16>()
                        .context("invalid peer port")?;
                    value = format!("{host}:{port}");
                }
                "tr" => {
                    let tracker = Url::parse(&value).context("invalid magnet tracker")?;
                    ensure!(tracker.has_host(), "missing tracker address");
                }
                _ => {}
            }
            parameters.push((name.into_owned(), value));
        }
        let identity = match (v1, v2) {
            (Some(v1), Some(v2)) => MetadataIdentity::Hybrid { v1, v2 },
            (Some(v1), None) => MetadataIdentity::V1(v1),
            (None, Some(v2)) => MetadataIdentity::V2(v2),
            _ => bail!("magnet requires a btih or btmh exact topic"),
        };
        let had_trackers = parameters.iter().any(|(name, _)| name == "tr");
        Ok(Self {
            identity,
            parameters,
            had_trackers,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base32_and_hex_identify_the_same_swarm() {
        for base in 0..=255u8 {
            let hash: [u8; 20] = std::array::from_fn(|i| base.wrapping_add(i as u8));
            let hex = hex::encode_upper(hash);
            let base32 = BASE32_NOPAD.encode(&hash).to_ascii_lowercase();
            for text in [hex, base32] {
                let value = format!("magnet:?xt=urn:btih:{text}");
                let magnet = Magnet::try_from(value.as_str()).unwrap();
                assert_eq!(magnet.identity(), MetadataIdentity::V1(hash));
                assert_eq!(magnet.wire_hash(), hash);
            }
        }
    }

    #[test]
    fn preserve_full_hash_order_and_decoded_extension_values() {
        let topic = format!("urn:btmh:1220{}", hex::encode([7; 32]));
        let uri = format!(
            "magnet:?xt=urn:unknown:4&xt={topic}&dn=Some+File&so=0%2C3-4&tr=https%3A%2F%2Fa.test%2F%3Fa%3D1%26b%3D2&tr=udp://b.test:2&x.pe=Host.Test:1&x.pe=127.0.0.1:42&x.pe=%5B%3A%3A1%5D%3A3"
        );
        let magnet = Magnet::try_from(uri.as_str()).unwrap();
        assert_eq!(magnet.identity(), MetadataIdentity::V2([7; 32]));
        assert_eq!(magnet.wire_hash(), [7; 20]);
        assert!(magnet.parameters("dn").eq(["Some File"]));
        assert!(magnet.parameters("so").eq(["0,3-4"]));
        assert!(
            magnet
                .trackers()
                .eq(["https://a.test/?a=1&b=2", "udp://b.test:2"])
        );
        assert!(
            magnet
                .peers()
                .eq(["host.test:1", "127.0.0.1:42", "[::1]:3"])
        );

        let hybrid = format!("{uri}&xt=urn%3Abtih%3A{}", hex::encode([9; 20]));
        let magnet = Magnet::try_from(hybrid.as_str()).unwrap();
        assert_eq!(
            magnet.identity(),
            MetadataIdentity::Hybrid {
                v1: [9; 20],
                v2: [7; 32]
            }
        );
        assert_eq!(magnet.wire_hash(), [9; 20]);
    }

    #[test]
    fn malformed_and_conflicting_topics_or_peer_addresses_fail_closed() {
        for bad in [
            "https://example.test",
            "magnet:?",
            "magnet:?xt=urn:btih:xyz",
            "magnet:?xt=urn:btmh:1220abcd",
            "magnet:?xt=urn:btih:00000000000000000000000000000000",
            "magnet:?xt=urn:btmh:1200123456",
        ] {
            assert!(Magnet::try_from(bad).is_err());
        }
        let valid = format!("magnet:?xt=urn:btih:{}", hex::encode([1; 20]));
        for extra in [
            "xt=urn:btih:0000000000000000000000000000000000000000",
            "x.pe=:1",
            "x.pe=h:0",
            "x.pe=host:65536",
            "x.pe=user@host:1",
            "x.pe=::1:1",
            "x.pe=host/path:2",
            "x.pe=host:-3",
            "x.pe=host",
            "tr=not-a-url",
        ] {
            assert!(
                Magnet::try_from(format!("{valid}&{extra}").as_str()).is_err(),
                "{extra}"
            );
        }
    }
}
