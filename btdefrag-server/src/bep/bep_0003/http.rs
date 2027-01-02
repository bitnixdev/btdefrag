//! BEP 3 HTTP tracker announce + BEP 7 IPv6 tracker extension.

use anyhow::{Context, Result, bail};
use log::warn;
use std::net::IpAddr;
#[cfg(test)]
use std::net::SocketAddr;

use crate::bep::bep_0007::{AnnounceSources, TrackerAddresses};
use crate::bep::bep_0031::{TrackerFailure, TrackerQuery};
use crate::bep::{bep_0003::bencode::Bencoded, bep_0023::TrackerPeers};
use crate::tracker::{
    AnnounceEvent, AnnounceRequest, AnnounceResponse, Registration, TrackerProblem,
};

impl AnnounceEvent {
    fn as_str(&self) -> Option<&'static str> {
        match self {
            Self::Started => Some("started"),
            Self::Stopped => Some("stopped"),
            Self::Completed => Some("completed"),
            Self::None => None,
            Self::Paused => Some("paused"),
        }
    }
}

use crate::bep::bep_0024::{ExternalIpConsensus, PackedIp};

pub(crate) struct HttpTrackerClient {
    tunnel: Option<reqwest::Client>,
    observations: ExternalIpConsensus,
    sources: AnnounceSources,
    clients: std::collections::HashMap<IpAddr, reqwest::Client>,
}

impl HttpTrackerClient {
    pub(crate) fn observations(&self) -> ExternalIpConsensus {
        self.observations.clone()
    }
    pub(crate) fn observing(self, observations: ExternalIpConsensus) -> Self {
        Self {
            observations,
            ..self
        }
    }

    pub(crate) fn public(sources: AnnounceSources) -> Result<Self> {
        // Never follow a redirect to an origin outside BEP 34's checked
        // authority. This also prevents HTTPS downgrades and port changes.
        Self::with_policy(sources, || {
            reqwest::redirect::Policy::custom(|attempt| {
                let chain = attempt.previous();
                if chain.len() <= 3
                    && chain
                        .first()
                        .is_some_and(|from| from.origin() == attempt.url().origin())
                {
                    attempt.follow()
                } else {
                    attempt.stop()
                }
            })
        })
    }

    pub(crate) fn anonymous(proxy: crate::bep::bep_0037::AnonymousProxy) -> Result<Self> {
        let client = proxy
            .http(reqwest::Client::builder())?
            .timeout(std::time::Duration::from_secs(30))
            .build()?;
        Ok(Self {
            tunnel: Some(client),
            sources: AnnounceSources::none(),
            clients: Default::default(),
            observations: Default::default(),
        })
    }

    /// BEP 27 limits the tracker to a URL supplied by the metainfo.
    pub(crate) fn private(sources: AnnounceSources) -> Result<Self> {
        Self::with_policy(sources, reqwest::redirect::Policy::none)
    }

    fn with_policy(
        sources: AnnounceSources,
        policy: impl Fn() -> reqwest::redirect::Policy,
    ) -> Result<Self> {
        let mut clients = std::collections::HashMap::new();
        for source in &sources {
            let bound = reqwest::Client::builder()
                .redirect(policy())
                .local_address(source)
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .context("failed to build tracker client")?;
            clients.insert(source, bound);
        }
        Ok(Self {
            tunnel: None,
            sources,
            clients,
            observations: ExternalIpConsensus::default(),
        })
    }

    #[cfg(test)]
    pub(crate) async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse> {
        let policy = crate::bep::bep_0031::RetryPolicy::default();
        self.announce_with_policy(
            req,
            &policy.announce(&req.tracker_url, req.info_hash),
            &Registration::default(),
        )
        .await
    }

    /// Keep the hostname for TLS and virtual hosting. Only reuse connections
    /// with the same local bind, including multiple sources in one family.
    pub(crate) async fn announce_with_policy(
        &self,
        req: &AnnounceRequest,
        query: &TrackerQuery<'_>,
        registration: &Registration,
    ) -> Result<AnnounceResponse> {
        if let Some(client) = &self.tunnel {
            return query.observe(self.announce_with(req, client)).await;
        }
        TrackerAddresses::http(&req.tracker_url)
            .await?
            .announce(&self.sources, |source, _| {
                registration.route(query.observe(self.announce_with(req, &self.clients[&source])))
            })
            .await
    }

    /// One response is sufficient for a read-only operation. Try another
    /// local address only when no HTTP reply was received.
    pub(crate) async fn scrape(&self, url: &url::Url) -> Result<Vec<u8>> {
        if let Some(client) = &self.tunnel {
            return client
                .get(url.clone())
                .send()
                .await
                .map_err(reqwest::Error::without_url)?
                .tracker_body()
                .await;
        }
        let destinations = TrackerAddresses::http(url.as_str()).await?;
        let mut error = anyhow::anyhow!("tracker address family unavailable on peer listener");
        for (source, _) in destinations.routes(&self.sources) {
            match self.clients[&source].get(url.clone()).send().await {
                Ok(reply) => return reply.tracker_body().await,
                Err(e) => error = e.without_url().into(),
            }
        }
        Err(error)
    }

    async fn announce_with(
        &self,
        req: &AnnounceRequest,
        client: &reqwest::Client,
    ) -> Result<AnnounceResponse> {
        let url_str = req.http_url()?;

        let response = client
            .get(&url_str)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("tracker HTTP request failed")?;

        // Observe each successful connection before BEP 7 merges the peer lists.
        let remote = response.remote_addr();
        let body = response.tracker_body().await?;
        if self.tunnel.is_some() {
            // The remote socket and external IP describe the proxy, not a
            // source of independent BEP 24 observations about local routes.
            return AnnounceResponse::decode(&body, true).await;
        }
        let reply = AnnounceResponse::from_http(&body).await?;
        if let (Some(source), Some(seen)) = (remote, reply.external_ip) {
            self.observations.record(source.ip(), seen);
        }
        Ok(reply)
    }
}

/// The HTTP tracker can send a chunked body without declaring its size.
/// Enforce the same limit with or without a Content-Length.
pub(crate) trait TrackerBody {
    async fn tracker_body(self) -> Result<Vec<u8>>;
}

impl TrackerBody for reqwest::Response {
    async fn tracker_body(mut self) -> Result<Vec<u8>> {
        const LIMIT: usize = 1024 * 1024;
        let length = self.content_length().unwrap_or(0);
        anyhow::ensure!(length <= LIMIT as u64, TrackerProblem::InvalidResponse);
        let mut bytes = Vec::with_capacity(length as usize);
        while let Some(chunk) = self
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)
            .context("failed to read tracker response")?
        {
            anyhow::ensure!(
                chunk.len() <= LIMIT - bytes.len(),
                TrackerProblem::InvalidResponse
            );
            bytes.extend_from_slice(&chunk);
        }
        // BEP 31 permits static failure bodies from a web server, including a 404.
        if let Some(failure) = TrackerFailure::from_body(&bytes) {
            return Err(failure.into());
        }
        if !self.status().is_success() {
            bail!(TrackerProblem::Http(self.status().as_u16()));
        }
        Ok(bytes)
    }
}

/// Some trackers use a query key for authentication. Preserve it and any
/// explicit response preferences, but never delegate swarm, source or event
/// selection to a metainfo URL. BEP 41 URLData is opaque to UDP announces.
#[derive(Default)]
pub(crate) struct AnnounceQuery {
    key: bool,
    compact: bool,
    numwant: bool,
}

impl TryFrom<&str> for AnnounceQuery {
    type Error = anyhow::Error;

    fn try_from(tracker: &str) -> Result<Self> {
        let mut supplied = Self::default();
        if !tracker.contains('?') {
            return Ok(supplied);
        }
        let url = url::Url::parse(tracker)?;
        if url.scheme() == "udp" {
            return Ok(supplied);
        }
        for (name, value) in url.query_pairs() {
            let field = match name.to_ascii_lowercase().as_str() {
                "info_hash" | "peer_id" | "ip" | "ipv4" | "ipv6" | "port" | "uploaded"
                | "downloaded" | "left" | "event" => bail!("tracker URL overrides announce fields"),
                "key" => &mut supplied.key,
                "compact" => &mut supplied.compact,
                "numwant" => &mut supplied.numwant,
                _ => continue,
            };
            if *field || value.is_empty() {
                bail!("ambiguous tracker parameter");
            }
            *field = true;
        }
        Ok(supplied)
    }
}

impl AnnounceQuery {
    fn append_options(self, request: &AnnounceRequest, url: &mut String) {
        if !self.compact {
            url.push_str(if request.compact {
                "&compact=1"
            } else {
                "&compact=0"
            });
        }
        if let Some(event) = request.event.as_str() {
            url.push_str(&format!("&event={event}"));
        }
        if !self.key {
            url.push_str(&format!("&key={:08x}", request.key));
        }
        if let Some(n) = request.numwant
            && !self.numwant
        {
            url.push_str(&format!("&numwant={n}"));
        }
    }
}

impl AnnounceRequest {
    fn http_url(&self) -> Result<String> {
        let supplied = AnnounceQuery::try_from(self.tracker_url.as_str())?;
        let mut url = self
            .tracker_url
            .split('#')
            .next()
            .unwrap_or_default()
            .to_owned();
        match url.split_once('?') {
            None => url.push('?'),
            Some((_, query)) if !query.is_empty() && !query.ends_with('&') => url.push('&'),
            _ => (),
        }

        url.push_str("info_hash=");
        url.push_str(&url_encode_bytes(&self.info_hash));
        url.push_str("&peer_id=");
        url.push_str(&url_encode_bytes(&self.peer_id));
        url.push_str(&format!("&port={}", self.port));
        url.push_str(&format!("&uploaded={}", self.uploaded));
        url.push_str(&format!("&downloaded={}", self.downloaded));
        url.push_str(&format!("&left={}", self.left));
        supplied.append_options(self, &mut url);
        Ok(url)
    }
}

/// Percent-encode binary bytes for use in URL query strings.
pub(crate) fn url_encode_bytes(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        match b {
            b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' | b'-' | b'_' | b'.' | b'~' => {
                result.push(b as char);
            }
            _ => {
                result.push_str(&format!("%{:02X}", b));
            }
        }
    }
    result
}

impl AnnounceResponse {
    async fn from_http(data: &[u8]) -> Result<Self> {
        Self::decode(data, false).await
    }

    async fn decode(data: &[u8], remote_dns: bool) -> Result<Self> {
        Bencoded::new(data).validate()?;
        use serde::Deserialize;

        // Try to parse as bencoded dictionary
        #[derive(Deserialize, Debug)]
        struct TrackerResponse {
            #[serde(default)]
            complete: Option<serde_bencode::value::Value>,
            #[serde(default)]
            incomplete: Option<serde_bencode::value::Value>,
            #[serde(default)]
            interval: Option<u64>,
            #[serde(default, rename = "min interval")]
            min_interval: Option<u64>,
            #[serde(default)]
            peers: Option<serde_bencode::value::Value>,
            #[serde(default, rename = "warning message")]
            warning_message: Option<String>,
            #[serde(default, rename = "tracker id")]
            tracker_id: Option<String>,
            #[serde(default, rename = "failure reason")]
            failure_reason: Option<String>,
            #[serde(default, rename = "external ip")]
            external_ip: Option<serde_bencode::value::Value>,
            /// BEP 7: compact IPv6 peers (18 bytes each: 16-byte IP + 2-byte port).
            #[serde(default)]
            peers6: Option<serde_bencode::value::Value>,
        }

        let resp: TrackerResponse =
            serde_bencode::from_bytes(data).context(TrackerProblem::InvalidResponse)?;

        if let Some(ref failure) = resp.failure_reason {
            return Err(TrackerProblem::Rejected).context(format!("tracker failure: {failure}"));
        }

        let advertised = resp.interval.filter(|&delay| delay > 0);
        let floor = resp.min_interval.filter(|&delay| delay > 0);
        let interval = match (advertised, floor) {
            (Some(delay), min) => std::num::NonZeroU32::new(
                u32::try_from(delay.max(min.unwrap_or(0)))
                    .context("tracker interval out of range")?,
            ),
            (None, Some(min)) if min > 1800 => std::num::NonZeroU32::new(
                u32::try_from(min).context("tracker interval out of range")?,
            ),
            (None, _) => None,
        };

        let peers = TrackerPeers::try_from((resp.peers, resp.peers6))?;
        let (peers, identities) = if remote_dns {
            peers.unresolved()
        } else {
            peers.resolve().await
        };

        if resp.warning_message.is_some() {
            warn!("tracker returned an announce warning");
        }

        let external_ip = match resp.external_ip {
            Some(serde_bencode::value::Value::Bytes(ref b)) => PackedIp(b).decode(),
            _ => None,
        };

        // Bad optional counts must not discard otherwise usable contacts.
        let count = |value| match value {
            Some(serde_bencode::value::Value::Int(n)) => u32::try_from(n).ok(),
            _ => None,
        };
        let population = count(resp.complete)
            .zip(count(resp.incomplete))
            .map(|(seeders, leechers)| crate::tracker::Population { seeders, leechers });
        Ok(AnnounceResponse {
            population,
            identities,
            interval,
            peers,
            warning_message: resp.warning_message,
            tracker_id: resp.tracker_id,
            external_ip,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

    #[tokio::test]
    async fn announce_counts_are_optional_and_do_not_limit_returned_addresses() {
        for (fields, expected) in [
            ("8:completei3e10:incompletei7e", Some((3, 7))),
            ("8:completei0e10:incompletei0e", Some((0, 0))),
            ("8:completei3e", None),
            ("8:completei-1e10:incompletei7e", None),
            ("8:completei3e10:incomplete4:oops", None),
            ("8:completei4294967296e10:incompletei0e", None),
        ] {
            let raw = format!("d{fields}8:intervali60e5:peers6:ABCDEFe");
            let response = AnnounceResponse::from_http(raw.as_bytes()).await.unwrap();
            assert_eq!(response.peers.len(), 1);
            assert_eq!(
                response.population.map(|p| (p.seeders, p.leechers)),
                expected
            );
        }
    }
    #[test]
    fn paused_event_as_str() {
        assert_eq!(AnnounceEvent::Paused.as_str(), Some("paused"));
    }

    #[test]
    fn url_encode_unreserved_passthrough() {
        let input = b"abcXYZ019-_.~";
        let encoded = url_encode_bytes(input);
        assert_eq!(encoded, "abcXYZ019-_.~");
    }

    #[test]
    fn url_encode_binary_percent() {
        assert_eq!(url_encode_bytes(&[0x00]), "%00");
        assert_eq!(url_encode_bytes(&[0xFF]), "%FF");
        assert_eq!(url_encode_bytes(&[0x20]), "%20");
    }

    #[test]
    fn build_announce_url_all_params() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0xAA; 20],
            peer_id: [0xBB; 20],
            port: 6881,
            uploaded: 100,
            downloaded: 200,
            left: 300,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: Some(200),
        };
        let url = req.http_url().unwrap();
        assert!(url.contains("info_hash="));
        assert!(url.contains("peer_id="));
        assert!(url.contains("port=6881"));
        assert!(url.contains("uploaded=100"));
        assert!(url.contains("downloaded=200"));
        assert!(url.contains("left=300"));
        assert!(url.contains("compact=1"));
        assert!(url.contains("event=started"));
        assert!(url.contains("&key=00000000"));
        assert!(url.contains("&numwant=200"));
    }

    #[test]
    fn build_announce_url_no_event() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: false,
            key: 0,
            numwant: None,
        };
        let url = req.http_url().unwrap();
        assert!(url.contains("&compact=0"));
        assert!(!url.contains("event="));
        assert!(!url.contains("numwant="));
    }

    #[test]
    fn announce_fields_cannot_hide_behind_encoded_names_or_query_position() {
        for field in [
            "info_hash",
            "peer_id",
            "ip",
            "ipv4",
            "ipv6",
            "port",
            "uploaded",
            "downloaded",
            "left",
            "event",
            "key",
            "compact",
            "numwant",
        ] {
            for index in 0..field.len() {
                let alias = format!(
                    "{}%{:02X}{}",
                    field[..index].to_ascii_uppercase(),
                    field.as_bytes()[index],
                    &field[index + 1..]
                );
                for before in ["", "opaque=one&", "token=one&&opaque=two&"] {
                    let mut url = format!("https://tracker.invalid/announce?{before}{alias}=1");
                    if matches!(field, "key" | "compact" | "numwant") {
                        assert!(AnnounceQuery::try_from(url.as_str()).is_ok());
                        url.push_str(&format!("&{field}=2"));
                    }
                    assert!(AnnounceQuery::try_from(url.as_str()).is_err(), "{url}");
                }
            }
        }
    }

    #[test]
    fn build_announce_url_existing_query() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce?passkey=abc".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: false,
            key: 0,
            numwant: None,
        };
        let url = req.http_url().unwrap();
        // Should use & not ? since base URL already has ?
        assert!(url.contains("passkey=abc&info_hash="));
        for (query, prefix) in [
            ("?", "?info_hash="),
            ("?token=ab?", "?token=ab?&info_hash="),
            ("?token=ab&", "?token=ab&info_hash="),
            ("?x=1&x=2#event=stopped", "?x=1&x=2&info_hash="),
            ("?token=%26ip%3D1", "?token=%26ip%3D1&info_hash="),
        ] {
            let request = AnnounceRequest {
                tracker_url: format!("http://tracker.invalid/announce{query}"),
                ..req
            };
            let rendered = request.http_url().unwrap();
            assert!(rendered.contains(prefix) && !rendered.contains('#'));
        }
        let request = AnnounceRequest {
            tracker_url: "http://tracker.invalid/announce?key=auth&numwant=6&compact=1".into(),
            numwant: Some(200),
            ..req
        };
        let rendered = request.http_url().unwrap();
        assert!(rendered.contains("key=auth&numwant=6&compact=1&info_hash="));
        for name in ["key=", "numwant=", "compact="] {
            assert_eq!(rendered.matches(name).count(), 1);
        }
    }

    #[test]
    fn build_announce_url_includes_key() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::None,
            compact: true,
            key: 0xDEADBEEF,
            numwant: None,
        };
        let url = req.http_url().unwrap();
        assert!(url.contains("&key=deadbeef"));
    }

    #[test]
    fn build_announce_url_includes_numwant() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: Some(200),
        };
        let url = req.http_url().unwrap();
        assert!(
            url.contains("&numwant=200"),
            "numwant must appear in HTTP announce URL: {url}"
        );
    }

    #[test]
    fn build_announce_url_omits_numwant_when_none() {
        let req = AnnounceRequest {
            tracker_url: "http://tracker.example.com/announce".to_string(),
            info_hash: [0; 20],
            peer_id: [0; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0,
            numwant: None,
        };
        let url = req.http_url().unwrap();
        assert!(
            !url.contains("numwant"),
            "numwant must be absent when None: {url}"
        );
    }

    #[tokio::test]
    async fn parse_announce_response_failure() {
        use std::collections::HashMap;
        let mut dict = HashMap::new();
        dict.insert(
            b"failure reason".to_vec(),
            serde_bencode::value::Value::Bytes(b"banned".to_vec()),
        );
        let resp = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();

        let result = AnnounceResponse::from_http(&resp).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("banned"));
    }

    #[tokio::test]
    async fn parse_announce_response_compact() {
        use std::collections::HashMap;

        let mut data = Vec::new();
        data.extend_from_slice(&[10, 0, 0, 1]);
        data.extend_from_slice(&6881u16.to_be_bytes());

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(b"peers".to_vec(), serde_bencode::value::Value::Bytes(data));

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(resp.interval, std::num::NonZeroU32::new(900));
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881))
        );
    }

    #[tokio::test]
    async fn parse_announce_response_dict_peers() {
        use std::collections::HashMap;

        let mut peer_dict = HashMap::new();
        peer_dict.insert(
            b"ip".to_vec(),
            serde_bencode::value::Value::Bytes(b"192.168.1.1".to_vec()),
        );
        peer_dict.insert(b"port".to_vec(), serde_bencode::value::Value::Int(6881));
        peer_dict.insert(
            b"peer id".to_vec(),
            serde_bencode::value::Value::Bytes(vec![0u8; 20]),
        );

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(1800));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::List(vec![serde_bencode::value::Value::Dict(peer_dict)]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(resp.interval, std::num::NonZeroU32::new(1800));
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881))
        );
    }

    #[tokio::test]
    async fn omitted_or_zero_interval_waits_the_default() {
        for encoded in [
            b"d5:peers0:e".as_slice(),
            b"d8:intervali0e5:peers0:e".as_slice(),
        ] {
            let resp = AnnounceResponse::from_http(encoded).await.unwrap();
            assert_eq!(resp.interval, None);
            assert_eq!(
                resp.interval
                    .map_or(crate::tracker::DEFAULT_INTERVAL, std::num::NonZeroU32::get),
                1800
            );
        }
    }

    #[tokio::test]
    async fn parse_dict_peers_ipv6() {
        use std::collections::HashMap;

        let mut peer_dict = HashMap::new();
        peer_dict.insert(
            b"ip".to_vec(),
            serde_bencode::value::Value::Bytes(b"::1".to_vec()),
        );
        peer_dict.insert(b"port".to_vec(), serde_bencode::value::Value::Int(6881));

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(1800));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::List(vec![serde_bencode::value::Value::Dict(peer_dict)]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 6881)
        );
    }

    #[tokio::test]
    async fn parse_announce_response_peers6() {
        use std::collections::HashMap;

        // IPv4 peer
        let mut v4_data = Vec::new();
        v4_data.extend_from_slice(&[10, 0, 0, 1]);
        v4_data.extend_from_slice(&6881u16.to_be_bytes());

        // IPv6 peer: [::1]:8080
        let mut v6_data = Vec::new();
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        v6_data.extend_from_slice(&ip_bytes);
        v6_data.extend_from_slice(&8080u16.to_be_bytes());

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(v4_data),
        );
        dict.insert(
            b"peers6".to_vec(),
            serde_bencode::value::Value::Bytes(v6_data),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(resp.peers.len(), 2);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881))
        );
        assert_eq!(
            resp.peers[1],
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0))
        );
    }

    #[tokio::test]
    async fn parse_announce_response_peers6_only() {
        use std::collections::HashMap;

        let mut v6_data = Vec::new();
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        v6_data.extend_from_slice(&ip_bytes);
        v6_data.extend_from_slice(&6881u16.to_be_bytes());

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers6".to_vec(),
            serde_bencode::value::Value::Bytes(v6_data),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
        );
    }

    #[tokio::test]
    async fn parse_announce_response_peers6_empty() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );
        dict.insert(
            b"peers6".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert!(resp.peers.is_empty());
    }

    #[tokio::test]
    async fn parse_announce_response_external_ip_ipv4() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );
        dict.insert(
            b"external ip".to_vec(),
            serde_bencode::value::Value::Bytes(vec![203, 0, 113, 42]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(
            resp.external_ip,
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)))
        );
    }

    #[tokio::test]
    async fn parse_announce_response_external_ip_ipv6() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );
        let mut ipv6_bytes = [0u8; 16];
        ipv6_bytes[15] = 1;
        dict.insert(
            b"external ip".to_vec(),
            serde_bencode::value::Value::Bytes(ipv6_bytes.to_vec()),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(resp.external_ip, Some(IpAddr::V6(Ipv6Addr::LOCALHOST)));
    }

    #[tokio::test]
    async fn parse_announce_response_no_external_ip() {
        use std::collections::HashMap;

        let mut dict = HashMap::new();
        dict.insert(b"interval".to_vec(), serde_bencode::value::Value::Int(900));
        dict.insert(
            b"peers".to_vec(),
            serde_bencode::value::Value::Bytes(vec![]),
        );

        let encoded = serde_bencode::to_bytes(&serde_bencode::value::Value::Dict(dict)).unwrap();
        let resp = AnnounceResponse::from_http(&encoded).await.unwrap();

        assert_eq!(resp.external_ip, None);
    }
}
