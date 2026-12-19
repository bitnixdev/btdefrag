//! BEP 34. A BITTORRENT TXT record declares the *only* permitted tracker
//! ports. Other TXT records and unknown words carry no tracker authority.
use hickory_resolver::TokioResolver;
use std::{collections::HashSet, num::NonZeroU16, time::Duration};
use url::{Host, Url};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Endpoint {
    Tcp(NonZeroU16),
    Udp(NonZeroU16),
}

impl TryFrom<&[u8]> for Endpoint {
    type Error = ();
    fn try_from(word: &[u8]) -> Result<Self, ()> {
        let (prefix, number) = word.split_at_checked(4).ok_or(())?;
        if !number.iter().all(u8::is_ascii_digit) {
            return Err(());
        }
        let port = std::str::from_utf8(number)
            .map_err(|_| ())?
            .parse()
            .map_err(|_| ())?;
        match prefix {
            b"TCP:" => Ok(Self::Tcp(port)),
            b"UDP:" => Ok(Self::Udp(port)),
            _ => Err(()),
        }
    }
}

impl Endpoint {
    fn matches(self, url: &Url) -> bool {
        match self {
            Self::Tcp(port) => {
                matches!(url.scheme(), "http" | "https")
                    && url.port_or_known_default() == Some(port.get())
            }
            Self::Udp(port) => url.scheme() == "udp" && url.port() == Some(port.get()),
        }
    }

    fn repair(self, url: &Url, host: &str) -> Option<String> {
        // The URL crate does not switch a special URL such as HTTP to
        // non-special UDP in place. Rebuild only the already checked authority
        // and the generic path. Never copy opaque fields into a new origin.
        let (scheme, port) = match (self, url.scheme()) {
            (Self::Tcp(p), "https") => ("https", p),
            (Self::Tcp(p), _) => ("http", p),
            (Self::Udp(_), "https") => return None,
            (Self::Udp(p), _) => ("udp", p),
        };
        let path = match (url.scheme(), url.path(), scheme) {
            ("udp", "" | "/", "http") => "/announce",
            (_, path, _) => path,
        };
        let target = Url::parse(&format!("{scheme}://{host}:{port}{path}")).ok()?;
        Some(target.into())
    }
}

/// Absence of a policy differs from a marker with zero recognized ports.
/// A host can publish more than one TXT RR. The ports must be permitted
/// by each declaration, so an explicit denial always wins.
#[derive(Default)]
pub(crate) struct TrackerPreferences(Option<Vec<Endpoint>>);

impl TrackerPreferences {
    pub(crate) fn records(records: impl IntoIterator<Item = Vec<u8>>) -> Self {
        let mut allowed: Option<Vec<Endpoint>> = None;
        for txt in records {
            let mut words = txt.split(|b| *b == b' ');
            if words.next() != Some(b"BITTORRENT".as_slice()) {
                continue;
            }
            let mut seen = HashSet::new();
            let ports = words
                .filter_map(|word| Endpoint::try_from(word).ok())
                .filter(|port| seen.insert(*port))
                .collect::<Vec<_>>();
            if let Some(list) = &mut allowed {
                list.retain(|port| seen.contains(port));
            } else {
                allowed = Some(ports);
            }
        }
        Self(allowed)
    }

    /// Absolute queries avoid disclosing tracker names to search suffixes.
    /// Timeouts, NXDOMAIN and unavailable system DNS supply no policy. Normal
    /// name resolution is still required to contact the original tracker.
    pub(crate) async fn lookup(resolver: Option<&TokioResolver>, url: &Url) -> Self {
        let (Some(dns), Some(Host::Domain(host))) = (resolver, url.host()) else {
            return Self::default();
        };
        // UDP is a non-special URL scheme, so literal addresses can arrive as
        // opaque domains. Query only ordinary DNS hosts, never onion names.
        let Ok(Host::Domain(name)) = Host::parse(host) else {
            return Self::default();
        };
        let name = name.trim_end_matches('.');
        if name == "onion" || name.ends_with(".onion") || name.is_empty() {
            return Self::default();
        }
        let name = format!("{name}.");
        let Ok(Ok(reply)) =
            tokio::time::timeout(Duration::from_secs(2), dns.txt_lookup(name)).await
        else {
            return Self::default();
        };
        // A single TXT RR may be split across multiple 255-byte strings.
        Self::records(reply.iter().map(|txt| txt.txt_data().concat()))
    }

    pub(crate) fn routes(self, original: &str, url: &Url, pinned: bool) -> Vec<String> {
        let Some(allowed) = self.0 else {
            return vec![original.to_owned()];
        };
        if allowed.iter().any(|entry| entry.matches(url)) {
            return vec![original.to_owned()];
        }
        // A private metainfo URL and the destination of a stop are pinned.
        // DNS is not a delegation of credentials, path tokens or passkeys.
        if pinned
            || url.query().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || !matches!(url.path(), "" | "/" | "/announce" | "/scrape")
        {
            return Vec::new();
        }
        let Some(Host::Domain(host)) = url.host() else {
            return Vec::new();
        };
        if !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
        {
            return Vec::new();
        }
        allowed
            .into_iter()
            .filter_map(|endpoint| endpoint.repair(url, host))
            .take(8)
            .collect()
    }
}

#[cfg(test)]
mod observations;
