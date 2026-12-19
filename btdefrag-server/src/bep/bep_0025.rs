//! BEP 25. Discover a cache by reverse lookup of the externally observed IP
//! and an iterative A/AAAA lookup. Never use an interface or private address.
use crate::bep::{bep_0007::AnnounceSources, bep_0024::PublicAddress};
use futures::future::BoxFuture;
use hickory_resolver::{Name, TokioResolver};
use std::net::{IpAddr, SocketAddr};

/// Native DNS names preserve label boundaries even for escaped punctuation.
/// Absolute candidates must not acquire a local resolver search suffix.
struct Candidates(Name);

impl Iterator for Candidates {
    type Item = Name;

    fn next(&mut self) -> Option<Name> {
        while !self.0.is_root() {
            let suffix = std::mem::replace(&mut self.0, Name::root());
            self.0 = suffix.base_name();
            if self.0.is_root() {
                let tld = suffix.iter().next()?;
                // Only country-code top-level domains may be queried directly.
                if tld.len() != 2 || !tld.iter().all(u8::is_ascii_alphabetic) {
                    return None;
                }
            }
            let prefix = Name::from_ascii("bittorrent-tracker").expect("fixed DNS label");
            // Prepending may exceed the 255-byte limit on a long PTR.
            if let Ok(host) = prefix.append_domain(&suffix) {
                return Some(host);
            }
        }
        None
    }
}

/// A resolver provides only the target address. It cannot supply a path,
/// credentials, redirects, or query parameters to the HTTP transport.
pub(crate) trait CacheLookup: Send + Sync {
    fn locate<'a>(
        &'a self,
        external: IpAddr,
        sources: &'a AnnounceSources,
    ) -> BoxFuture<'a, Option<SocketAddr>>;
}

impl CacheLookup for TokioResolver {
    fn locate<'a>(
        &'a self,
        external: IpAddr,
        sources: &'a AnnounceSources,
    ) -> BoxFuture<'a, Option<SocketAddr>> {
        Box::pin(async move {
            PublicAddress::try_from(external).ok()?;
            let reverse = self.reverse_lookup(external).await.ok()?;
            let host = reverse.iter().next()?.0.clone();
            for name in Candidates(host) {
                let (v4, v6) = tokio::join!(self.ipv4_lookup(name.clone()), self.ipv6_lookup(name));
                let a = v4
                    .as_ref()
                    .ok()
                    .into_iter()
                    .flat_map(|answers| answers.iter().map(|v| IpAddr::V4(v.0)));
                let aaaa = v6
                    .as_ref()
                    .ok()
                    .into_iter()
                    .flat_map(|answers| answers.iter().map(|v| IpAddr::V6(v.0)));
                let mut ips = a.chain(aaaa).peekable();
                if ips.peek().is_some() {
                    // The closest zone wins, even if none of its records are
                    // eligible here. Resolve only once, then pin the address.
                    let selected = ips.map(|ip| ip.to_canonical()).find(|ip| {
                        PublicAddress::try_from(*ip).is_ok()
                            && sources
                                .into_iter()
                                .any(|source| source.is_ipv4() == ip.is_ipv4())
                    })?;
                    return Some(SocketAddr::new(selected, 80));
                }
                // An outage is not proof a child has no tracker.
                for error in [v4.err(), v6.err()].into_iter().flatten() {
                    if !(error.is_no_records_found() || error.is_nx_domain()) {
                        return None;
                    }
                }
            }
            None
        })
    }
}

#[cfg(test)]
mod observations;
