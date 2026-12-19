//! Untrusted feed and enclosure addresses use only explicit HTTP(S)
//! routes. Filter the addresses actually dialed, without a second lookup.
use crate::{bep::bep_0024::PublicAddress, tracker::TrackerClient};
use anyhow::{Context, Result, ensure};
use reqwest::{
    Client, StatusCode,
    dns::{Addrs, Name, Resolve, Resolving},
};
use std::{sync::Arc, time::Duration};
use url::{Host, Url};

struct PublicNames;

impl Resolve for PublicNames {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let routes = tokio::net::lookup_host((name.as_str().to_owned(), 0))
                .await?
                .filter(|addr| PublicAddress::try_from(addr.ip()).is_ok());
            Ok(Box::new(routes) as Addrs)
        })
    }
}

/// The publisher may name public trackers after an explicit user opt-in.
/// Metadata-only traversal has no need to resolve arbitrary tracker names.
#[derive(Clone, Copy)]
pub(crate) enum FeedContacts {
    PublicIps,
    TrustedNames,
    #[cfg(test)]
    Loopback,
}

impl FeedContacts {
    fn check_host(&self, url: &Url) -> Result<()> {
        ensure!(
            url.username().is_empty() && url.password().is_none() && url.port() != Some(0),
            "invalid feed URL"
        );
        // UDP is a non-special URL scheme. Parse its opaque authority with
        // the same numeric and case normalization used for HTTP(S) hosts.
        let host = Host::parse(url.host_str().context("missing feed host")?)?;
        let addr: Option<std::net::IpAddr> = match host {
            Host::Ipv4(v4) => Some(v4.into()),
            Host::Ipv6(v6) => Some(v6.into()),
            Host::Domain(name) => {
                let host = name.trim_end_matches('.');
                ensure!(
                    !matches!(self, Self::PublicIps)
                        && host.contains('.')
                        && !host.ends_with(".localhost")
                        && !host.ends_with(".local"),
                    "non-public feed name"
                );
                None
            }
        };
        if let Some(ip) = addr {
            #[cfg(test)]
            let local = matches!(self, Self::Loopback) && ip.is_loopback();
            #[cfg(not(test))]
            let local = false;
            ensure!(
                local || PublicAddress::try_from(ip).is_ok(),
                "non-public feed address"
            );
        }
        Ok(())
    }

    // Embedded metadata can supply tracker URLs. Never accept private literals, local
    // hostnames or embedded credentials, even when links are trusted.
    pub(crate) fn permits_tracker(&self, address: &str) -> bool {
        Url::parse(address).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https" | "udp") && self.check_host(&url).is_ok()
        })
    }
}

pub(crate) struct FeedClient {
    http: Client,
    contacts: FeedContacts,
}

impl FeedClient {
    fn new(http: Client, contacts: FeedContacts) -> Self {
        Self { http, contacts }
    }

    pub(crate) fn for_tracker(tracker: &TrackerClient) -> Result<Self> {
        let builder = Client::builder()
            .no_proxy()
            .referer(false)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30));
        let builder = if tracker.anonymous_mode() {
            // The SOCKS proxy owns DNS. Never resolve an anonymous name here.
            builder
        } else {
            builder.dns_resolver(Arc::new(PublicNames))
        };
        Ok(Self::new(
            tracker.route_http(builder)?.build()?,
            FeedContacts::TrustedNames,
        ))
    }

    #[cfg(test)]
    pub(crate) fn loopback(self) -> Self {
        Self {
            contacts: FeedContacts::Loopback,
            ..self
        }
    }

    pub(crate) async fn get(&self, url: &Url) -> Result<Vec<u8>> {
        self.read(url, 16 * 1024 * 1024).await
    }

    pub(super) fn permits_tracker(&self, address: &str) -> bool {
        self.contacts.permits_tracker(address)
    }

    /// Check the endpoint without DNS. Only an actual request resolves names.
    pub(crate) fn check_endpoint(&self, url: &Url) -> Result<()> {
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "expected HTTP(S) feed"
        );
        self.contacts.check_host(url)
    }

    pub(super) async fn read(&self, url: &Url, limit: usize) -> Result<Vec<u8>> {
        self.check_endpoint(url)?;
        let mut response = self
            .http
            .get(url.clone())
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(reqwest::Error::without_url)?;
        ensure!(
            response.status() == StatusCode::OK,
            "unexpected feed response status"
        );
        ensure!(
            response.content_length().is_none_or(|n| n <= limit as u64),
            "feed response too large"
        );
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            ensure!(
                chunk.len() <= limit - bytes.len(),
                "feed response too large"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}
