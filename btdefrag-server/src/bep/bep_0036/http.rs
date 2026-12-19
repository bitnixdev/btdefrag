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

pub(crate) struct FeedClient {
    http: Client,
    #[cfg(test)]
    allow_loopback: bool,
}

impl FeedClient {
    pub(crate) fn new(tracker: &TrackerClient) -> Result<Self> {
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
        Ok(Self {
            http: tracker.route_http(builder)?.build()?,
            #[cfg(test)]
            allow_loopback: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn loopback(self) -> Self {
        Self {
            allow_loopback: true,
            ..self
        }
    }

    pub(crate) async fn get(&self, url: &Url) -> Result<Vec<u8>> {
        self.read(url, 16 * 1024 * 1024).await
    }

    fn check_host(&self, url: &Url) -> Result<()> {
        ensure!(
            url.username().is_empty() && url.password().is_none() && url.port() != Some(0),
            "invalid feed URL"
        );
        let addr: Option<std::net::IpAddr> = match url.host().context("missing feed host")? {
            Host::Ipv4(v4) => Some(v4.into()),
            Host::Ipv6(v6) => Some(v6.into()),
            Host::Domain(name) => {
                let host = name.trim_end_matches('.');
                ensure!(
                    host.contains('.')
                        && !host.ends_with(".localhost")
                        && !host.ends_with(".local"),
                    "non-public feed name"
                );
                None
            }
        };
        if let Some(ip) = addr {
            #[cfg(test)]
            let local = self.allow_loopback && ip.is_loopback();
            #[cfg(not(test))]
            let local = false;
            ensure!(
                local || PublicAddress::try_from(ip).is_ok(),
                "non-public feed address"
            );
        }
        Ok(())
    }

    // RSS can add tracker URLs. Never accept private literals, local
    // hostnames or embedded credentials, even when links are trusted.
    pub(super) fn permits_tracker(&self, address: &str) -> bool {
        Url::parse(address).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https" | "udp") && self.check_host(&url).is_ok()
        })
    }

    pub(super) async fn read(&self, url: &Url, limit: usize) -> Result<Vec<u8>> {
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "expected HTTP(S) feed"
        );
        self.check_host(url)?;
        let mut response = self
            .http
            .get(url.clone())
            .send()
            .await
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
