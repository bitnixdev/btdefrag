//! Metainfo comes from the network. Route every connection through the
//! same proxy policy as trackers and never follow redirects off a mirror.
use super::{Endpoint, Mirror};
use crate::{bep::bep_0024::PublicAddress, tracker::TrackerClient};
use anyhow::{Context, Result, ensure};
use reqwest::{
    Client,
    dns::{Addrs, Name, Resolve, Resolving},
};
use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Semaphore, SemaphorePermit};
use url::{Host, Url};

/// The resolver supplies the filtered addresses directly to the connector.
/// A second DNS lookup would let a hostname switch to a private destination.
struct PublicResolver;
impl Resolve for PublicResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|address| PublicAddress::try_from(address.ip()).is_ok())
                .collect::<Vec<_>>();
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

pub(crate) struct WebAccess {
    routes: Arc<TrackerClient>,
    permits: Arc<Semaphore>,
    mirrors: Mutex<HashMap<Endpoint, Arc<Mirror>>>,
    #[cfg(test)]
    loopback: bool,
}
impl WebAccess {
    pub(crate) fn new(routes: Arc<TrackerClient>) -> Self {
        Self {
            routes,
            permits: Arc::new(Semaphore::new(8)),
            mirrors: Mutex::default(),
            #[cfg(test)]
            loopback: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn loopback(routes: Arc<TrackerClient>) -> Self {
        Self {
            loopback: true,
            ..Self::new(routes)
        }
    }

    /// Keep the global route and concurrency budget. A live swarm owns
    /// every endpoint it has attempted until its last subscription ends.
    pub(crate) fn for_swarm(&self) -> Self {
        Self {
            routes: self.routes.clone(),
            permits: self.permits.clone(),
            mirrors: Mutex::default(),
            #[cfg(test)]
            loopback: self.loopback,
        }
    }

    pub(super) fn lease(&self, endpoint: &Endpoint) -> Arc<Mirror> {
        self.mirrors
            .lock()
            .expect("webseed leases poisoned")
            .entry(endpoint.clone())
            .or_insert_with(|| Arc::new(endpoint.open()))
            .clone()
    }

    pub(super) async fn admit(&self) -> Result<SemaphorePermit<'_>> {
        Ok(self.permits.acquire().await?)
    }

    fn allows(&self, address: IpAddr) -> bool {
        #[cfg(test)]
        if self.loopback {
            return address.is_loopback();
        }
        PublicAddress::try_from(address).is_ok()
    }

    pub(super) fn client(&self, url: &Url) -> Result<Client> {
        let valid = match url.host().context("webseed needs a host")? {
            Host::Ipv4(ip) => self.allows(ip.into()),
            Host::Ipv6(ip) => self.allows(ip.into()),
            Host::Domain(name) => {
                #[cfg(test)]
                ensure!(!self.loopback, "expected loopback literal");
                let host = name.trim_end_matches('.');
                host.contains('.') && !host.ends_with(".local") && !host.ends_with(".localhost")
            }
        };
        ensure!(valid, "non-public webseed address");
        let mut builder = Client::builder()
            .no_proxy()
            .referer(false)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60));
        // SOCKS5h requests must leave DNS resolution to the configured proxy.
        if !self.routes.anonymous_mode() {
            builder = builder.dns_resolver(Arc::new(PublicResolver));
        }
        Ok(self.routes.route_http(builder)?.build()?)
    }
}
