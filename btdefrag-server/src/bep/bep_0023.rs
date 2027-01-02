//! BEP 23 compact IPv4 peer lists shared by trackers and PEX.
use crate::bep::bep_0007::CompactPeersV6;
use anyhow::{Result, bail, ensure};
use futures::{StreamExt, stream};
use serde_bencode::value::Value;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};

/// A borrowed compact IPv4 peer list. Ignore incomplete records and zero ports.
pub(crate) struct CompactPeersV4<'a>(pub(crate) &'a [u8]);

impl CompactPeersV4<'_> {
    const WIDTH: usize = 6;
    /// BEP 23 compact peer format: 6 bytes per peer (4 IP + 2 port).
    pub(crate) fn decode(self) -> Vec<SocketAddr> {
        let mut peers = Vec::new();
        for chunk in self.0.chunks_exact(Self::WIDTH) {
            let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
            let port = u16::from_be_bytes([chunk[4], chunk[5]]);
            if port > 0 {
                peers.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
            }
        }
        peers
    }

    /// Encode socket addresses into BEP 23 compact IPv4 format: 6 bytes per peer.
    /// Non-V4 addresses are silently filtered out.
    pub(crate) fn encode(addrs: &[SocketAddr]) -> Vec<u8> {
        let mut out = Vec::with_capacity(addrs.len() * Self::WIDTH);
        for addr in addrs {
            if let SocketAddr::V4(v4) = addr {
                out.extend_from_slice(&v4.ip().octets());
                out.extend_from_slice(&v4.port().to_be_bytes());
            }
        }
        out
    }
}

/// A tracker-supplied peer ID constrains this endpoint's handshake. BEP 23
/// compact replies and other discovery channels imply no expected ID.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PeerEndpoint {
    address: SocketAddr,
    expected: Option<[u8; 20]>,
}
impl From<SocketAddr> for PeerEndpoint {
    fn from(mut address: SocketAddr) -> Self {
        // A mapped IPv4 address names the same TCP peer as its IPv4 form.
        address.set_ip(address.ip().to_canonical());
        Self {
            address,
            expected: None,
        }
    }
}
impl AsRef<SocketAddr> for PeerEndpoint {
    fn as_ref(&self) -> &SocketAddr {
        &self.address
    }
}
impl PeerEndpoint {
    /// Bind wildcards, groups and a zero port cannot identify a peer.
    /// Tracker and LAN referrals can legitimately use non-public unicast.
    pub(crate) fn dialable(&self) -> bool {
        let ip = self.address.ip().to_canonical();
        self.address.port() != 0
            && !ip.is_unspecified()
            && !ip.is_multicast()
            && !matches!(ip, IpAddr::V4(v4) if v4.is_broadcast())
    }

    pub(crate) fn verify(self, id: [u8; 20]) -> Result<()> {
        ensure!(
            self.expected.is_none_or(|expected| expected == id),
            "tracker peer ID mismatch"
        );
        Ok(())
    }

    /// A later DHT referral has no authority to erase the tracker identity.
    pub(crate) fn refreshed(self, newer: Self) -> Self {
        Self {
            expected: newer.expected.or(self.expected),
            ..self
        }
    }
}

/// A SOCKS5 CONNECT can carry a name but returns no resolved peer IP.
/// Preserve the tracker identity separately from the tunnel address.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct NamedPeer {
    authority: hyper::http::uri::Authority,
    expected: Option<[u8; 20]>,
}

impl NamedPeer {
    pub(crate) fn same_endpoint(&self, other: &Self) -> bool {
        self.authority == other.authority
    }

    pub(crate) fn endpoint_key(&self) -> String {
        self.authority.to_string()
    }

    pub(crate) fn refreshed(&self, next: Self) -> Self {
        Self {
            expected: next.expected.or(self.expected),
            ..next
        }
    }

    pub(crate) fn accepts(&self, id: [u8; 20]) -> bool {
        self.expected.is_none_or(|expected| expected == id)
    }

    pub(crate) fn through(self, proxy: SocketAddr) -> (PeerEndpoint, hyper::http::uri::Authority) {
        (
            PeerEndpoint {
                address: proxy,
                expected: self.expected,
            },
            self.authority,
        )
    }
}

#[derive(Clone)]
pub(crate) enum PeerTarget {
    Socket(PeerEndpoint),
    Named(NamedPeer),
}

impl From<SocketAddr> for PeerTarget {
    fn from(addr: SocketAddr) -> Self {
        Self::Socket(addr.into())
    }
}

#[derive(Debug, Default)]
pub struct PeerIdentities {
    ids: std::collections::HashMap<SocketAddr, [u8; 20]>,
    names: Vec<NamedPeer>,
}

impl PeerIdentities {
    pub(crate) fn endpoint(&self, address: SocketAddr) -> PeerEndpoint {
        let address = PeerEndpoint::from(address).address;
        PeerEndpoint {
            address,
            expected: self.ids.get(&address).copied(),
        }
    }
    pub(crate) fn named(&self) -> impl Iterator<Item = NamedPeer> + '_ {
        self.names.iter().cloned()
    }

    pub(crate) fn targets(
        &self,
        sockets: Vec<SocketAddr>,
    ) -> impl Iterator<Item = PeerTarget> + '_ {
        sockets
            .into_iter()
            .map(|addr| self.endpoint(addr))
            .filter(PeerEndpoint::dialable)
            .map(PeerTarget::Socket)
            .chain(self.named().map(PeerTarget::Named))
    }

    pub(crate) fn merge(mut self, other: Self) -> Self {
        self.names.extend(other.names);
        for (address, id) in other.ids {
            self.ids.entry(address).or_insert(id);
        }
        self
    }
}

/// BEP 23 makes the request preference advisory. Select the decoder by the
/// response value and retain the optional BEP 7 IPv6 records in both modes.
pub(crate) struct TrackerPeers {
    addresses: Vec<PeerEndpoint>,
    names: Vec<(String, u16, Option<[u8; 20]>)>,
}

impl TryFrom<(Option<Value>, Option<Value>)> for TrackerPeers {
    type Error = anyhow::Error;
    fn try_from((peers, peers6): (Option<Value>, Option<Value>)) -> Result<Self> {
        ensure!(
            peers.is_some() || peers6.is_some(),
            "missing tracker peer list"
        );
        let mut addresses = Vec::new();
        let mut names = Vec::new();
        match peers {
            Some(Value::Bytes(bytes)) => addresses.extend(
                CompactPeersV4(&bytes)
                    .decode()
                    .into_iter()
                    .take(Self::ADDRESS_LIMIT)
                    .map(PeerEndpoint::from),
            ),
            Some(Value::List(entries)) => {
                for peer in entries
                    .into_iter()
                    .filter_map(|entry| ExpandedPeer::try_from(entry).ok())
                {
                    match peer {
                        ExpandedPeer::Address(address) => addresses.push(address),
                        ExpandedPeer::Domain(name, port, id) if names.len() < Self::DNS_LIMIT => {
                            let peer = (name, port, id);
                            if !names.contains(&peer) {
                                names.push(peer);
                            }
                        }
                        ExpandedPeer::Domain(..) => (),
                    }
                    if addresses.len() == Self::ADDRESS_LIMIT {
                        break;
                    }
                }
            }
            Some(_) => bail!("invalid tracker peers field"),
            None => (),
        }
        if let Some(field) = peers6 {
            let Value::Bytes(bytes) = field else {
                bail!("invalid tracker peers6 field")
            };
            addresses.extend(
                CompactPeersV6(&bytes)
                    .decode()
                    .into_iter()
                    .take(Self::ADDRESS_LIMIT - addresses.len())
                    .map(PeerEndpoint::from),
            );
        }
        Ok(Self { addresses, names })
    }
}

impl TrackerPeers {
    // A single untrusted response cannot trigger an unbounded batch of DNS
    // lookups. The result limit matches the swarm's dial queue.
    const DNS_LIMIT: usize = 32;
    const ADDRESS_LIMIT: usize = 4096;

    pub(crate) async fn resolve(self) -> (Vec<SocketAddr>, PeerIdentities) {
        let Self {
            mut addresses,
            names,
        } = self;
        if !names.is_empty() && addresses.len() < Self::ADDRESS_LIMIT {
            let mut answers = stream::iter(names)
                .map(|(host, port, expected)| async move {
                    (tokio::net::lookup_host((host, port)).await, expected)
                })
                .buffer_unordered(8);
            let _ = tokio::time::timeout(Duration::from_secs(3), async {
                while let Some((answer, expected)) = answers.next().await {
                    if let Ok(resolved) = answer {
                        addresses.extend(resolved.take(Self::ADDRESS_LIMIT - addresses.len()).map(
                            |address| PeerEndpoint {
                                expected,
                                ..address.into()
                            },
                        ));
                    }
                    if addresses.len() == Self::ADDRESS_LIMIT {
                        break;
                    }
                }
            })
            .await;
        }
        Self {
            addresses,
            names: Vec::new(),
        }
        .unresolved()
    }

    pub(crate) fn unresolved(self) -> (Vec<SocketAddr>, PeerIdentities) {
        let mut identities = PeerIdentities::default();
        for (host, port, expected) in self.names {
            if let Ok(authority) = format!("{host}:{port}").parse() {
                identities.names.push(NamedPeer {
                    authority,
                    expected,
                });
            }
        }
        let peers = self
            .addresses
            .into_iter()
            .map(|endpoint| {
                if let Some(id) = endpoint.expected {
                    identities.ids.entry(endpoint.address).or_insert(id);
                }
                endpoint.address
            })
            .collect();
        (peers, identities)
    }
}

/// BEP 3 permits a DNS name in the ip field. Preserve the same peer ID
/// for every endpoint the name resolves to.
enum ExpandedPeer {
    Address(PeerEndpoint),
    Domain(String, u16, Option<[u8; 20]>),
}

impl TryFrom<Value> for ExpandedPeer {
    type Error = anyhow::Error;
    fn try_from(entry: Value) -> Result<Self> {
        let Value::Dict(mut fields) = entry else {
            bail!("expected peer dictionary")
        };
        let Some(Value::Bytes(bytes)) = fields.remove(b"ip".as_slice()) else {
            bail!("missing peer address")
        };
        let Some(Value::Int(port)) = fields.remove(b"port".as_slice()) else {
            bail!("missing peer port")
        };
        let expected = match fields.get(b"peer id".as_slice()) {
            Some(Value::Bytes(id)) => Some(id.as_slice().try_into()?),
            Some(_) => bail!("invalid tracker peer ID"),
            None => None,
        };
        let port = u16::try_from(port)?;
        ensure!(port != 0, "invalid peer port");
        let host = String::from_utf8(bytes)?;
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(Self::Address(PeerEndpoint {
                expected,
                ..SocketAddr::new(ip, port).into()
            }));
        }
        let name = host.strip_suffix('.').unwrap_or(&host);
        ensure!(
            name.len() <= 253
                && name.split('.').all(|label| {
                    (1..=63).contains(&label.len())
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                }),
            "invalid peer host name"
        );
        Ok(Self::Domain(host.to_ascii_lowercase(), port, expected))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_compact_peers_v4_basic() {
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.extend_from_slice(&[10, 0, 0, 1]);
        data.extend_from_slice(&8080u16.to_be_bytes());

        let peers = CompactPeersV4(&data).decode();
        assert_eq!(peers.len(), 2);
        assert_eq!(
            peers[0],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881))
        );
        assert_eq!(
            peers[1],
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 8080))
        );
    }

    #[test]
    fn parse_compact_peers_v4_zero_port_skipped() {
        let mut data = Vec::new();
        data.extend_from_slice(&[192, 168, 1, 1]);
        data.extend_from_slice(&0u16.to_be_bytes());
        let peers = CompactPeersV4(&data).decode();
        assert!(peers.is_empty());
    }

    #[test]
    fn parse_compact_peers_v4_odd_length() {
        let mut data = vec![192, 168, 1, 1];
        data.extend_from_slice(&6881u16.to_be_bytes());
        data.push(0xFF);
        let peers = CompactPeersV4(&data).decode();
        assert_eq!(peers.len(), 1);
    }

    #[test]
    fn encode_compact_peers_v4_roundtrip() {
        let addrs = vec![
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 6881)),
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 8080)),
        ];
        let encoded = CompactPeersV4::encode(&addrs);
        assert_eq!(encoded.len(), 12);
        let decoded = CompactPeersV4(&encoded).decode();
        assert_eq!(decoded, addrs);
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0023_packed() {
        use serde_json::json;
        let mut run = vec![json!({"state":{"added":CompactPeersV4(&[]).decode().len()}})];
        let parts = [0, 1, 255];
        for high in 0..3 {
            for low in 0..3 {
                let bytes = [192, 0, 2, 1, parts[high], parts[low]];
                for prefix in 0..=6 {
                    let peers = CompactPeersV4(&bytes[..prefix]).decode();
                    let port = peers.first().map(SocketAddr::port).unwrap_or_default();
                    run.push(json!({"action":"read","args":[prefix,high,low],
                        "state":{"added":peers.len(),"port":port}}));
                }
            }
        }
        crate::bep::conformance::trace_model("bep_0023_packed", 23, run);
    }

    #[test]
    fn every_nonzero_port_has_one_six_byte_network_order_record() {
        for port in 1..=u16::MAX {
            let host = Ipv4Addr::new(192, 0, 2, 1);
            let peer = SocketAddr::new(host.into(), port);
            let bytes = [192, 0, 2, 1, (port >> 8) as u8, port as u8];
            assert_eq!(CompactPeersV4::encode(&[peer]), bytes);
            assert_eq!(CompactPeersV4(&bytes).decode(), [peer]);
        }
    }

    #[tokio::test]
    async fn expanded_name_constrains_each_dns_answer_and_bad_ids_cannot_downgrade() -> Result<()> {
        let record = |id: Value, port: i64| {
            Value::Dict(
                [
                    (b"ip".to_vec(), Value::Bytes(b"localhost".to_vec())),
                    (b"peer id".to_vec(), id),
                    (b"port".to_vec(), Value::Int(port)),
                ]
                .into(),
            )
        };
        let entries = Value::List(vec![
            record(Value::Bytes(vec![4; 19]), 7001),
            record(Value::Bytes(vec![5; 20]), 7002),
            record(Value::Int(123), 7003),
            record(Value::Bytes(vec![4; 21]), 7004),
        ]);
        let (peers, identities) = TrackerPeers::try_from((Some(entries), None))?
            .resolve()
            .await;
        let combined = PeerIdentities::default()
            .merge(identities)
            .merge(PeerIdentities::default());
        assert!(!peers.is_empty());
        for peer in peers {
            assert!(peer.ip().is_loopback());
            assert_eq!(peer.port(), 7002);
            let target = combined.endpoint(peer).refreshed(peer.into());
            target.verify([5; 20])?;
            assert!(target.verify([4; 20]).is_err());
        }
        Ok(())
    }

    #[test]
    fn only_usable_expanded_peers_reach_dns() {
        let record = |host: &str, port: i64| {
            Value::Dict(
                [
                    (b"ip".to_vec(), Value::Bytes(host.as_bytes().to_vec())),
                    (b"port".to_vec(), Value::Int(port)),
                ]
                .into(),
            )
        };
        for host in [
            "",
            "host:7",
            "bad/name",
            "a..b",
            "-bad",
            ".bad",
            "bad-",
            "bad\0name",
            &"a".repeat(64),
        ] {
            assert!(ExpandedPeer::try_from(record(host, 1)).is_err(), "{host:?}");
        }
        for port in [-1, 0, 65536, i64::MAX] {
            assert!(ExpandedPeer::try_from(record("localhost", port)).is_err());
        }
        assert!(
            matches!(ExpandedPeer::try_from(record("Example.Org.",65535)),Ok(ExpandedPeer::Domain(name,65535,None)) if name=="example.org.")
        );
        let names = (1..=300).map(|p| record("localhost", p)).collect();
        let peers = TrackerPeers::try_from((Some(Value::List(names)), None)).unwrap();
        assert_eq!(peers.names.len(), TrackerPeers::DNS_LIMIT);
    }

    #[tokio::test]
    async fn declared_and_streamed_tracker_bodies_share_the_same_limit() {
        use crate::bep::bep_0003::http::TrackerBody;
        use axum::http::Response;
        use bytes::Bytes;
        use http_body_util::StreamBody;
        use hyper::body::Frame;

        const LIMIT: usize = 1024 * 1024;
        for len in [LIMIT - 1, LIMIT, LIMIT + 1] {
            let declared = reqwest::Response::from(Response::new(vec![7u8; len]));
            assert_eq!(declared.content_length(), Some(len as u64));
            assert_eq!(declared.tracker_body().await.is_ok(), len <= LIMIT);
            let chunks = [len / 2, len - len / 2]
                .map(|n| Ok::<_, std::io::Error>(Frame::data(Bytes::from(vec![8u8; n]))));
            let body = reqwest::Body::wrap(StreamBody::new(stream::iter(chunks)));
            let streamed = reqwest::Response::from(Response::new(body));
            assert!(streamed.content_length().is_none());
            assert_eq!(streamed.tracker_body().await.is_ok(), len <= LIMIT);
        }
    }
}

#[cfg(test)]
mod conformance {
    use crate::bep::bep_0003::http::HttpTrackerClient;
    use crate::tracker::{AnnounceEvent, AnnounceRequest};
    use anyhow::{Context, Result};
    use serde_json::json;
    use std::{collections::BTreeSet, net::SocketAddr, time::Duration};
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        time::timeout,
    };

    // Two endpoints as independent wire bytes, not encoded by the Rust codec.
    const PACKED: &[u8] = b"5:peers12:\xc0\x00\x02\x01\x1a\xe1\xcb\x00\x71\x08\xc8\xd5";
    const EXPANDED:&[u8]=b"5:peersld2:ip9:192.0.2.17:peer id20:012345678901234567894:porti6881eed2:ip11:203.0.113.84:porti51413eee";
    const PEERS6: &[u8] = b"6:peers618:\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x01\x1f\x90";

    fn endpoint(address: SocketAddr) -> u8 {
        match (address.ip(), address.port()) {
            (ip, 6881) if ip == std::net::Ipv4Addr::new(192, 0, 2, 1) => 0,
            (ip, 51413) if ip == std::net::Ipv4Addr::new(203, 0, 113, 8) => 1,
            (ip, 8080) if ip == std::net::Ipv6Addr::LOCALHOST => 2,
            (ip, 51414) if ip.is_loopback() => 3,
            _ => 4,
        }
    }

    async fn serve(listener: TcpListener, body: &[u8]) -> Result<i32> {
        let (stream, _) = listener.accept().await?;
        let mut connection = BufReader::new(stream);
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") {
            anyhow::ensure!(
                connection.read_line(&mut head).await? > 0,
                "incomplete request"
            );
        }
        let query = head
            .split(' ')
            .nth(1)
            .context("missing request target")?
            .split_once('?')
            .context("missing announce query")?
            .1;
        let mut compact = query
            .split('&')
            .filter_map(|value| value.strip_prefix("compact="));
        let sent = match (compact.next(), compact.next()) {
            (Some("1"), None) => 1,
            (Some("0"), None) => 0,
            _ => -1,
        };
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        connection.write_all(header.as_bytes()).await?;
        connection.write_all(body).await?;
        Ok(sent)
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0023() -> Result<()> {
        let client = HttpTrackerClient::private(Default::default())?;
        let mut received = BTreeSet::new();
        let mut run = vec![json!({"state":{"peers":received}})];
        for compact in [true, false] {
            for (reply, field) in [
                ("Packed", PACKED),
                ("Expanded", EXPANDED),
                (
                    "Domain",
                    b"5:peersld2:ip9:localhost7:peer id20:012345678901234567894:porti51414eee",
                ),
                (
                    "ZeroPort",
                    b"5:peersld2:ip9:192.0.2.14:porti0eed2:ip9:192.0.2.14:porti6881eee",
                ),
                (
                    "OutOfRange",
                    b"5:peersld2:ip9:192.0.2.14:porti65537eed2:ip9:192.0.2.14:porti6881eee",
                ),
                ("Empty", b"5:peers0:"),
                ("Absent", b""),
                ("WrongType", b"5:peersi1e"),
                ("Duplicate", b"5:peers0:5:peers0:"),
                ("Trailing", PACKED),
                (
                    "Failure",
                    b"14:failure reason4:down5:peers6:\xc0\x00\x02\x01\x1a\xe1",
                ),
            ] {
                for ipv6 in [false, true] {
                    let mut body = [
                        b"d8:intervali60e".as_slice(),
                        field,
                        if ipv6 { PEERS6 } else { b"" },
                        b"e",
                    ]
                    .concat();
                    if reply == "Trailing" {
                        body.push(b'e');
                    }
                    let listener = TcpListener::bind("127.0.0.1:0").await?;
                    let request = AnnounceRequest {
                        tracker_url: format!(
                            "http://{}/announce?token=test",
                            listener.local_addr()?
                        ),
                        info_hash: [23; 20],
                        peer_id: [1; 20],
                        port: 6881,
                        uploaded: 0,
                        downloaded: 0,
                        left: 1,
                        event: AnnounceEvent::Started,
                        compact,
                        key: 42,
                        numwant: Some(40),
                    };
                    let (sent, response) = timeout(Duration::from_secs(3), async {
                        tokio::join!(serve(listener, &body), client.announce(&request))
                    })
                    .await?;
                    let accepted = response.is_ok();
                    received = response
                        .into_iter()
                        .flat_map(|r| r.peers)
                        .map(endpoint)
                        .collect();
                    run.push(json!({"action":"receive","args":[compact,reply,ipv6],
                        "state":{"sent":sent?,"accepted":accepted,"peers":received}}));
                }
            }
        }
        crate::bep::conformance::trace(23, run);
        Ok(())
    }
}
