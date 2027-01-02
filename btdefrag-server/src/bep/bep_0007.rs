//! BEP 7 tracker announces from eligible listener addresses and compact IPv6 lists.
use crate::tracker::{AnnounceResponse, TrackerProblem};
use anyhow::{Context, Result, ensure};
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::sync::Arc;
use tokio::net::TcpListener;

/// Addresses the operator intends to publish. With a wildcard listener and no
/// explicit selection, let the OS route one address per supported family, so
/// a default installation never enumerates and reveals every local interface.
#[derive(Clone, Debug)]
pub(crate) struct AnnounceSources(Arc<[IpAddr]>);

impl AnnounceSources {
    /// No local tracker routes when a proxy owns the connection.
    pub(crate) fn none() -> Self {
        Self(Arc::new([]))
    }

    pub(crate) fn for_listener(listener: &TcpListener, publish: &[IpAddr]) -> Result<Self> {
        let local = listener.local_addr()?.ip().to_canonical();
        let dual = local == Ipv6Addr::UNSPECIFIED && !socket2::SockRef::from(listener).only_v6()?;
        Self::listening(local, dual, publish)
    }

    fn listening(local: IpAddr, dual: bool, publish: &[IpAddr]) -> Result<Self> {
        if publish.is_empty() {
            return Ok(if dual {
                Self(Arc::new([IpAddr::V4(Ipv4Addr::UNSPECIFIED), local]))
            } else {
                Self(Arc::new([local]))
            });
        }
        let mut sources = Vec::with_capacity(publish.len());
        for address in publish {
            let source = address.to_canonical();
            ensure!(
                !source.is_unspecified()
                    && !source.is_multicast()
                    && !matches!(source, IpAddr::V4(ip) if ip.is_broadcast())
                    && (dual
                        || local == source
                        || (local.is_unspecified() && local.is_ipv4() == source.is_ipv4())),
                "tracker source {source} is not a unicast address covered by the peer listener"
            );
            if !sources.contains(&source) {
                sources.push(source);
            }
        }
        // Preserve configured order within each family.
        sources.sort_by_key(IpAddr::is_ipv6);
        Ok(Self(sources.into()))
    }
}

#[cfg(test)]
impl Default for AnnounceSources {
    fn default() -> Self {
        Self::listening(Ipv6Addr::UNSPECIFIED.into(), true, &[]).unwrap()
    }
}

impl<'a> IntoIterator for &'a AnnounceSources {
    type Item = IpAddr;
    type IntoIter = std::iter::Copied<std::slice::Iter<'a, IpAddr>>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter().copied()
    }
}

/// One destination per family. A successful lookup always has a destination.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TrackerAddresses {
    Single(SocketAddr),
    Dual { ipv4: SocketAddr, ipv6: SocketAddr },
}

impl TrackerAddresses {
    fn first_per_family(addresses: impl IntoIterator<Item = SocketAddr>) -> Option<Self> {
        let mut addresses = addresses.into_iter();
        let first = addresses.next()?;
        let other = addresses.find(|addr| addr.is_ipv4() != first.is_ipv4());
        Some(match other {
            None => Self::Single(first),
            Some(ipv6) if first.is_ipv4() => Self::Dual { ipv4: first, ipv6 },
            Some(ipv4) => Self::Dual { ipv4, ipv6: first },
        })
    }

    pub(crate) async fn http(url: &str) -> Result<Self> {
        let url = reqwest::Url::parse(url).context("invalid tracker URL")?;
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "expected HTTP tracker"
        );
        let host = url.host_str().context("tracker URL has no host")?;
        let port = url
            .port_or_known_default()
            .context("tracker URL has no port")?;
        Self::resolve(host, port).await
    }

    pub(crate) async fn udp(host: &str, port: u16) -> Result<Self> {
        Self::resolve(host, port).await
    }

    async fn resolve(host: &str, port: u16) -> Result<Self> {
        let host = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        // A host/port tuple accepts raw IPv6 literals without ambiguous colons.
        let addresses = tokio::net::lookup_host((host, port))
            .await
            .context(TrackerProblem::Dns)?;
        Self::first_per_family(addresses).context(TrackerProblem::Dns)
    }

    fn destination(&self, source: IpAddr) -> Option<SocketAddr> {
        match *self {
            Self::Single(addr) => (source.is_ipv4() == addr.is_ipv4()).then_some(addr),
            Self::Dual { ipv4, ipv6 } => Some(if source.is_ipv4() { ipv4 } else { ipv6 }),
        }
    }

    /// Matching local and remote sockets for transports that only need one
    /// successful reply, such as BEP 15 scrape.
    pub(crate) fn routes<'a>(
        &'a self,
        sources: &'a AnnounceSources,
    ) -> impl Iterator<Item = (IpAddr, SocketAddr)> + 'a {
        sources
            .into_iter()
            .filter_map(|source| self.destination(source).map(|target| (source, target)))
    }

    /// Announce once per selected local address. Concurrent attempts preserve
    /// deterministic IPv4-first merge order and tolerate per-source failures.
    pub(crate) async fn announce<F: Future<Output = Result<AnnounceResponse>>>(
        self,
        sources: &AnnounceSources,
        mut send: impl FnMut(IpAddr, SocketAddr) -> F,
    ) -> Result<AnnounceResponse> {
        let attempts = self
            .routes(sources)
            .map(|(source, target)| send(source, target));
        futures::future::join_all(attempts)
            .await
            .into_iter()
            .reduce(|previous, result| match (previous, result) {
                (Ok(a), Ok(b)) => Ok(a.merge(b)),
                (Ok(a), Err(_)) => Ok(a),
                (Err(_), b) => b,
            })
            .context(TrackerProblem::AddressFamily)?
    }
}

impl AnnounceResponse {
    /// Merge successful replies from any two local addresses.
    /// Peers are deduplicated, interval respects the longest advertised wait,
    /// and optional fields take the first non-None value.
    fn merge(self, other: Self) -> Self {
        let mut seen = HashSet::new();
        let mut peers = Vec::with_capacity(self.peers.len() + other.peers.len());
        for peer in self.peers.into_iter().chain(other.peers) {
            if seen.insert(peer) {
                peers.push(peer);
            }
        }
        AnnounceResponse {
            population: self.population.or(other.population),
            identities: self.identities.merge(other.identities),
            interval: self.interval.max(other.interval),
            peers,
            warning_message: self.warning_message.or(other.warning_message),
            tracker_id: self.tracker_id.or(other.tracker_id),
            external_ip: self.external_ip.or(other.external_ip),
        }
    }
}

/// A borrowed compact IPv6 peer list. Ignore incomplete records and zero ports.
pub(crate) struct CompactPeersV6<'a>(pub(crate) &'a [u8]);

impl CompactPeersV6<'_> {
    const WIDTH: usize = 18;
    /// Encode socket addresses into BEP 7 compact IPv6 format: 18 bytes per peer.
    /// Non-V6 addresses are silently filtered out.
    pub(crate) fn encode(addrs: &[SocketAddr]) -> Vec<u8> {
        let mut out = Vec::with_capacity(addrs.len() * Self::WIDTH);
        for addr in addrs {
            if let SocketAddr::V6(v6) = addr {
                out.extend_from_slice(&v6.ip().octets());
                out.extend_from_slice(&v6.port().to_be_bytes());
            }
        }
        out
    }

    /// BEP 7 compact IPv6 peer format: 18 bytes per peer (16 IP + 2 port).
    pub(crate) fn decode(self) -> Vec<SocketAddr> {
        let mut peers = Vec::new();
        for chunk in self.0.chunks_exact(Self::WIDTH) {
            let mut ip_bytes = [0u8; 16];
            ip_bytes.copy_from_slice(&chunk[0..16]);
            let ip = Ipv6Addr::from(ip_bytes);
            let port = u16::from_be_bytes([chunk[16], chunk[17]]);
            if port > 0 {
                peers.push(SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0)));
            }
        }
        peers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::bep::bep_0023::CompactPeersV4;
    use std::net::{IpAddr, Ipv4Addr, SocketAddrV4};

    #[tokio::test]
    async fn dual_stack_preserves_single_success_and_reports_last_failure() {
        let a = "192.0.2.1:6881".parse().unwrap();
        let b = "[2001:db8::1]:6881".parse().unwrap();
        for addresses in [vec![a], vec![b], vec![a, b]] {
            for &reachable in &addresses {
                let targets =
                    TrackerAddresses::first_per_family(addresses.iter().copied()).unwrap();
                let result = targets
                    .announce(&AnnounceSources::default(), |_, addr| async move {
                        anyhow::ensure!(addr == reachable, "unreachable");
                        Ok(make_response(900, vec![addr]))
                    })
                    .await
                    .unwrap();
                assert_eq!(result.peers, vec![reachable]);
            }
            let targets = TrackerAddresses::first_per_family(addresses.iter().copied()).unwrap();
            let failure = targets
                .announce(&AnnounceSources::default(), |_, addr| async move {
                    anyhow::bail!("{addr}")
                })
                .await
                .unwrap_err();
            assert_eq!(failure.to_string(), addresses.last().unwrap().to_string());
        }
    }

    #[tokio::test]
    async fn dual_stack_prefers_ipv4_fields_and_preserves_peer_order() {
        let a = "192.0.2.1:6881".parse().unwrap();
        let b = "[2001:db8::1]:6881".parse().unwrap();
        let other = "[2001:db8::2]:6881".parse().unwrap();
        let targets = TrackerAddresses::first_per_family([b, other, a]).unwrap();
        let mut sent = vec![];
        let merged = targets
            .announce(&AnnounceSources::default(), |_, addr| {
                sent.push(addr);
                async move {
                    let mut response =
                        make_response(if addr.is_ipv4() { 1800 } else { 900 }, vec![addr, a]);
                    response.tracker_id = Some(addr.to_string());
                    Ok(response)
                }
            })
            .await
            .unwrap();
        assert_eq!(sent, vec![a, b]);
        assert_eq!(merged.tracker_id, Some(a.to_string()));
        assert_eq!(merged.interval, std::num::NonZeroU32::new(1800));
        assert_eq!(merged.peers, vec![a, b]);
    }

    #[tokio::test]
    async fn resolve_tracker_families_localhost() {
        let targets = TrackerAddresses::http("http://127.0.0.1:6969/announce")
            .await
            .unwrap();
        assert_eq!(
            targets,
            TrackerAddresses::Single("127.0.0.1:6969".parse().unwrap())
        );
    }

    #[tokio::test]
    async fn resolve_tracker_families_ipv6_literal() {
        let targets = TrackerAddresses::http("http://[::1]:6969/announce")
            .await
            .unwrap();
        assert_eq!(
            targets,
            TrackerAddresses::Single("[::1]:6969".parse().unwrap())
        );
    }

    #[test]
    fn parse_compact_peers_v6_basic() {
        let mut data = Vec::new();
        // [::1]:6881
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&6881u16.to_be_bytes());

        let peers = CompactPeersV6(&data).decode();
        assert_eq!(peers.len(), 1);
        assert_eq!(
            peers[0],
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
        );
    }

    #[test]
    fn parse_compact_peers_v6_zero_port_skipped() {
        let mut data = Vec::new();
        let ip_bytes = [0u8; 16];
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&0u16.to_be_bytes());
        let peers = CompactPeersV6(&data).decode();
        assert!(peers.is_empty());
    }

    #[test]
    fn parse_compact_peers_v6_odd_length() {
        let mut data = Vec::new();
        let mut ip_bytes = [0u8; 16];
        ip_bytes[15] = 1;
        data.extend_from_slice(&ip_bytes);
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.push(0xFF); // trailing byte
        let peers = CompactPeersV6(&data).decode();
        assert_eq!(peers.len(), 1);
    }

    #[test]
    fn encode_compact_peers_v6_roundtrip() {
        let addrs = vec![SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::LOCALHOST,
            6881,
            0,
            0,
        ))];
        let encoded = CompactPeersV6::encode(&addrs);
        assert_eq!(encoded.len(), 18);
        let decoded = CompactPeersV6(&encoded).decode();
        assert_eq!(decoded, addrs);
    }

    #[test]
    fn encode_compact_peers_empty() {
        assert!(CompactPeersV4::encode(&[]).is_empty());
        assert!(CompactPeersV6::encode(&[]).is_empty());
    }

    #[test]
    fn encode_compact_peers_filters_address_family() {
        let v4 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881));
        let v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0));
        let mixed = vec![v4, v6];

        let v4_encoded = CompactPeersV4::encode(&mixed);
        assert_eq!(v4_encoded.len(), 6); // only the v4 addr
        let v4_decoded = CompactPeersV4(&v4_encoded).decode();
        assert_eq!(v4_decoded, vec![v4]);

        let v6_encoded = CompactPeersV6::encode(&mixed);
        assert_eq!(v6_encoded.len(), 18); // only the v6 addr
        let v6_decoded = CompactPeersV6(&v6_encoded).decode();
        assert_eq!(v6_decoded, vec![v6]);
    }

    fn make_response(interval: u32, peers: Vec<SocketAddr>) -> AnnounceResponse {
        AnnounceResponse {
            population: None,
            identities: Default::default(),
            interval: std::num::NonZeroU32::new(interval),
            peers,
            warning_message: None,
            tracker_id: None,
            external_ip: None,
        }
    }

    #[test]
    fn merge_deduplicates_peers() {
        let peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881));
        let a = make_response(900, vec![peer]);
        let b = make_response(900, vec![peer]);
        let merged = a.merge(b);
        assert_eq!(merged.peers.len(), 1);
        assert_eq!(merged.peers[0], peer);
    }

    #[test]
    fn merge_waits_for_the_longest_interval() {
        let a = make_response(1800, vec![]);
        let b = make_response(900, vec![]);
        let merged = a.merge(b);
        assert_eq!(merged.interval, std::num::NonZeroU32::new(1800));
    }

    #[test]
    fn merge_preserves_first_non_none_fields() {
        let a = AnnounceResponse {
            population: Some(crate::tracker::Population {
                seeders: 3,
                leechers: 7,
            }),
            identities: Default::default(),
            interval: std::num::NonZeroU32::new(900),
            peers: vec![],
            warning_message: Some("warn".to_string()),
            tracker_id: None,
            external_ip: None,
        };
        let b = AnnounceResponse {
            population: Some(crate::tracker::Population {
                seeders: 2,
                leechers: 9,
            }),
            identities: Default::default(),
            interval: std::num::NonZeroU32::new(900),
            peers: vec![],
            warning_message: None,
            tracker_id: Some("tid".to_string()),
            external_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        };
        let merged = a.merge(b);
        assert_eq!(
            merged.population.map(|p| (p.seeders, p.leechers)),
            Some((3, 7))
        );
        assert_eq!(merged.warning_message.as_deref(), Some("warn"));
        assert_eq!(merged.tracker_id.as_deref(), Some("tid"));
        assert_eq!(merged.external_ip, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }

    #[test]
    fn merge_combines_disjoint_peers() {
        let v4 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881));
        let v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8080, 0, 0));
        let a = make_response(900, vec![v4]);
        let b = make_response(900, vec![v6]);
        let merged = a.merge(b);
        assert_eq!(merged.peers.len(), 2);
        assert!(merged.peers.contains(&v4));
        assert!(merged.peers.contains(&v6));
    }
    #[tokio::test]
    async fn wildcard_uses_actual_listener_families_and_only_publishes_selected_addresses()
    -> Result<()> {
        let listener = TcpListener::bind((Ipv6Addr::UNSPECIFIED, 0)).await?;
        let sources = AnnounceSources::for_listener(&listener, &[])?;
        let v6_only = socket2::SockRef::from(&listener).only_v6()?;
        assert!(sources.into_iter().any(|ip| ip == Ipv6Addr::UNSPECIFIED));
        assert_eq!(
            sources.into_iter().any(|ip| ip == Ipv4Addr::UNSPECIFIED),
            !v6_only
        );
        let ip = IpAddr::V6(Ipv6Addr::LOCALHOST);
        let selected = AnnounceSources::for_listener(&listener, &[ip, ip])?;
        assert_eq!(selected.into_iter().collect::<Vec<_>>(), vec![ip]);
        Ok(())
    }

    #[tokio::test]
    async fn reject_unlistened_sources_and_normalize_mapped_ipv4() -> Result<()> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        for address in [
            "127.0.0.2",
            "::1",
            "0.0.0.0",
            "::",
            "ff02::1",
            "224.0.0.1",
            "255.255.255.255",
        ] {
            assert!(AnnounceSources::for_listener(&listener, &[address.parse()?]).is_err());
        }
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let sources = AnnounceSources::for_listener(&listener, &["::ffff:127.0.0.1".parse()?, ip])?;
        assert_eq!(sources.into_iter().collect::<Vec<_>>(), vec![ip]);
        assert!(
            TrackerAddresses::udp("::1", 80)
                .await?
                .routes(&sources)
                .next()
                .is_none()
        );
        Ok(())
    }

    /// Capture the source, port and correlation key on the actual TCP request.
    /// The tracker may observe many announces from one session.
    struct Identity {
        listener: SocketAddr,
        key: Option<String>,
    }

    impl Identity {
        fn matches(&mut self, ip: IpAddr, uri: &axum::http::Uri) -> bool {
            if self.listener.ip() != ip {
                return false;
            }
            let mut key = None;
            let mut port = None;
            for (name, value) in
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            {
                match name.as_ref() {
                    "key" if key.is_none() => key = Some(value.into_owned()),
                    "port" if port.is_none() => port = Some(value),
                    "key" | "port" | "ipv4" | "ipv6" => return false,
                    _ => {}
                }
            }
            let Some(key) = key else { return false };
            port.and_then(|p| p.parse::<u16>().ok()) == Some(self.listener.port())
                && key.len() == 8
                && u32::from_str_radix(&key, 16).is_ok()
                && *self.key.get_or_insert_with(|| key.clone()) == key
        }
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0007() -> anyhow::Result<()> {
        use crate::bep::bep_0012::AnnounceList;
        use crate::bep::bep_0027::{Discovery, TrackerRegistry};
        use crate::tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession};
        use axum::extract::ConnectInfo;
        use axum::{Router, http::Uri, routing::get};
        use futures::StreamExt;
        use serde_json::json;
        use std::sync::{Arc, Mutex};
        use tokio::net::TcpListener;
        use tokio_util::sync::CancellationToken;

        let local = [
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ];
        let peers = [
            SocketAddr::new(local[0], 6881),
            SocketAddr::new(local[1], 6882),
        ];
        let observed = |received: Vec<SocketAddr>| {
            received
                .into_iter()
                .map(|addr| {
                    peers
                        .iter()
                        .position(|p| *p == addr)
                        .expect("unexpected tracker endpoint")
                })
                .collect::<Vec<_>>()
        };
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut steps = vec![json!({"state":{"sent":calls.lock().unwrap().len()}})];
        for source in local {
            let listener = TcpListener::bind((source, 0)).await?;
            let port = listener.local_addr()?.port();
            let client = Arc::new(TrackerClient::for_listener(&listener, &[])?);
            for target in local {
                let tracker = TcpListener::bind((target, 0)).await?;
                let url = format!(
                    "http://{}/announce?passkey=secret#ignored",
                    tracker.local_addr()?
                );
                let response = Arc::new(Mutex::new(Vec::new()));
                let body = response.clone();
                let log = calls.clone();
                let route = get(
                    move |ConnectInfo(addr): ConnectInfo<SocketAddr>, uri: Uri| {
                        log.lock().unwrap().push((addr.ip(), uri));
                        let bytes = body.lock().unwrap().clone();
                        async move { bytes }
                    },
                );
                let app = Router::new().route("/announce", route);
                let stop = CancellationToken::new();
                let done = stop.clone();
                let mock = tokio::spawn(async move {
                    axum::serve(
                        tracker,
                        app.into_make_service_with_connect_info::<SocketAddr>(),
                    )
                    .with_graceful_shutdown(done.cancelled_owned())
                    .await
                });
                let access =
                    TrackerRegistry::default().participate([7; 20], Discovery::TrackerOnly);
                let mut session = TrackerSession::new(
                    client.clone(),
                    AnnounceList::from_torrent(Some(&url), None),
                    access,
                    [7; 20],
                    [4; 20],
                    std::num::NonZeroU16::new(port),
                    77,
                );
                let mut identity = Identity {
                    listener: listener.local_addr()?,
                    key: None,
                };
                for (reply, wire) in [
                    ("Mixed", b"d8:intervali300e5:peers6:\x7f\0\0\x01\x1a\xe16:peers618:\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x01\x1a\xe2e".as_slice()),
                    ("V6", b"d8:intervali300e6:peers618:\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x01\x1a\xe2e"),
                    ("Expanded", b"d8:intervali300e5:peersld2:ip3:::14:porti6882eeee"),
                    ("Failed", b"d14:failure reason4:downe"),
                ] {
                    *response.lock().unwrap() = wire.to_vec();
                    let mut delay = 0; let mut accepted = false;
                    let mut received = Vec::new();
                    let round = session.announce(AnnounceEvent::None, 0, 0);
                    tokio::pin!(round);
                    while let Some(notice) = round.next().await {
                        if let Announcement::Response {response, ..} = notice {
                            delay = response.interval.map_or(crate::tracker::DEFAULT_INTERVAL, std::num::NonZeroU32::get); accepted = true;
                            received.extend(response.peers);
                        }
                    }
                    let requests = std::mem::take(&mut *calls.lock().unwrap());
                    let contacted = requests.iter().map(|(ip,_)|u8::from(ip.is_ipv6())).collect::<HashSet<_>>();
let valid = requests.iter().all(|(ip,uri)|identity.matches(*ip,uri));
steps.push(json!({"action":"announce","args":[u8::from(source.is_ipv6()),u8::from(target.is_ipv6()),reply],"state":{
                        "contacted":contacted,"sent":requests.len(),"identity":valid,
                        "accepted":accepted,"delay":delay,"peers":observed(received)
                    }}));
                }
                stop.cancel();
                mock.await??;
            }
        }
        // Exercise source selection independently of the host's installed
        // interfaces. Each source's reply contributes a different wire peer.
        let second = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2));
        let all = [local[0], local[1], second];
        for same in [false, true] {
            let other = if same { second } else { local[1] };
            let entries = AnnounceSources::listening(
                Ipv6Addr::UNSPECIFIED.into(),
                true,
                &[local[0], other, local[0]],
            )?;
            for valid in [[true, true], [true, false], [false, true], [false, false]] {
                let mut bound = Vec::new();
                let targets = TrackerAddresses::first_per_family(peers.into_iter().rev()).unwrap();
                let result = targets
                    .announce(&entries, |source, addr| {
                        bound.push((source, addr));
                        async move {
                            let index = usize::from(source == other);
                            ensure!(valid[index], "tracker unavailable");
                            Ok(make_response([300, 900][index], vec![peers[index]]))
                        }
                    })
                    .await;
                steps.push(json!({"action":"dual","args":[same,valid[0],valid[1]],"state":{
                    "contacted": bound.iter().map(|(ip,_)| all.iter().position(|a| a == ip).unwrap()).collect::<HashSet<_>>(),
                    "sent":bound.len(),
                    "identity":bound.iter().all(|(source,addr)| source.is_ipv6()==addr.is_ipv6()),
                    "accepted":result.is_ok(),
                    "delay":result.as_ref().map(|r| r.interval.map_or(crate::tracker::DEFAULT_INTERVAL, std::num::NonZeroU32::get)).unwrap_or(0),
                    "peers":observed(result.map(|r|r.peers).unwrap_or_default())
                }}));
            }
        }
        crate::bep::conformance::trace(7, steps);
        Ok(())
    }
}
