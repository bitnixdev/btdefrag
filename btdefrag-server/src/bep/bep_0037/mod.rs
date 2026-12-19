//! BEP 37. Only outbound SOCKS5 CONNECT is supported. The proxy itself
//! must be a literal socket address, so bringing it up never requires DNS.
use hyper::Uri;
use hyper_util::client::legacy::connect::{HttpConnector, proxy::SocksV5};
use std::{io, net::SocketAddr, str::FromStr};
use tokio::net::TcpStream;
use tower_service::Service;

#[derive(Clone, Copy, Debug)]
pub struct AnonymousProxy(SocketAddr);

impl FromStr for AnonymousProxy {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let address = value
            .parse::<SocketAddr>()
            .map_err(|_| "expected SOCKS5 IP:PORT")?;
        let ip = address.ip().to_canonical();
        if address.port() == 0
            || ip.is_unspecified()
            || ip.is_multicast()
            || matches!(ip, std::net::IpAddr::V4(ip) if ip.is_broadcast())
            || matches!(address, SocketAddr::V6(v6) if v6.scope_id() != 0)
        {
            return Err("expected a unicast SOCKS5 address and nonzero port");
        }
        Ok(Self(address))
    }
}

impl AnonymousProxy {
    pub(crate) fn http(
        self,
        builder: reqwest::ClientBuilder,
    ) -> reqwest::Result<reqwest::ClientBuilder> {
        let proxy = reqwest::Proxy::all(format!("socks5h://{}", self.0))?;
        Ok(builder
            .use_rustls_tls()
            .no_proxy()
            .proxy(proxy)
            .referer(false)
            .redirect(reqwest::redirect::Policy::none()))
    }

    /// Do not let a metainfo URL override an identity or supply an IP hint.
    /// Reject the endpoint instead of rewriting a potentially signed query.
    pub(crate) fn permits(self, url: &url::Url) -> bool {
        matches!(url.scheme(), "http" | "https")
            && !url.query_pairs().any(|(key, _)| {
                matches!(
                    key.to_ascii_lowercase().as_str(),
                    "ip" | "ipv4" | "ipv6" | "port" | "peer_id" | "key"
                )
            })
    }

    pub(crate) async fn connect(
        self,
        target: hyper::http::uri::Authority,
    ) -> io::Result<TcpStream> {
        let proxy = format!("http://{}", self.0)
            .parse::<Uri>()
            .map_err(io::Error::other)?;
        let mut tunnel = SocksV5::new(proxy, HttpConnector::new()).local_dns(false);
        let stream = tunnel
            .call(Uri::from(target))
            .await
            .map_err(io::Error::other)?;
        Ok(stream.into_inner())
    }
}

impl From<AnonymousProxy> for SocketAddr {
    fn from(proxy: AnonymousProxy) -> Self {
        proxy.0
    }
}

#[cfg(test)]
pub(crate) mod tests;
