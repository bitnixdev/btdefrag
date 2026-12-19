//! Both ends of the UDP transport use unicast loopback in the harness.
//! The protocol target in Host remains the BEP 14 multicast group.
use super::*;
use crate::{
    bep::{bep_0027::Discovery, bep_0052::metainfo::TorrentVersion, conformance},
    swarm::{inbound::SwarmRoutes, network::SwarmIdentity},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::net::UdpSocket;

const PRIMARY: Hash = [7; 20];

struct Loopback {
    link: Arc<Link>,
    remote: UdpSocket,
    group: &'static str,
}

impl Loopback {
    async fn open(v6: bool) -> Result<Self> {
        let (addr, group) = if v6 {
            ("[::1]:0", "[ff15::efc0:988f]:6771")
        } else {
            ("127.0.0.1:0", "239.192.152.143:6771")
        };
        let remote = UdpSocket::bind(addr).await?;
        Ok(Self {
            link: Arc::new(Link {
                destination: remote.local_addr()?,
                inbound: UdpSocket::bind(addr).await?,
                outbound: UdpSocket::bind(addr).await?,
            }),
            remote,
            group,
        })
    }

    async fn emitted(&self) -> Result<Vec<Hash>> {
        let mut bytes = [0; 2048];
        // A marker on the same loopback socket delimits the complete
        // queue without assuming the preceding datagram has arrived.
        self.link
            .outbound
            .send_to(&[0], self.link.destination)
            .await?;
        let size = self.remote.recv(&mut bytes).await?;
        if bytes[..size] == [0] {
            return Ok(vec![]);
        }
        assert!(size <= 1400);
        let data = std::str::from_utf8(&bytes[..size])?;
        let body = data
            .strip_prefix(&format!(
                "BT-SEARCH * HTTP/1.1\r\nHost: {}\r\nPort: 6881\r\n",
                self.group
            ))
            .unwrap()
            .strip_suffix("cookie: echo\r\n\r\n\r\n")
            .unwrap();
        let hashes = body
            .lines()
            .map(|line| {
                let mut hash = [0; 20];
                hex::decode_to_slice(line.strip_prefix("Infohash: ").unwrap(), &mut hash).unwrap();
                hash
            })
            .collect::<Vec<_>>();
        assert!(!hashes.is_empty());
        assert_eq!(hashes.len(), hashes.iter().collect::<HashSet<_>>().len());
        assert_eq!(self.remote.recv(&mut bytes).await?, 1);
        assert_eq!(bytes[0], 0);
        Ok(hashes)
    }

    async fn receive(&self, site: &Beacon, hash: Hash, notice: u8) -> Result<()> {
        let host = if notice == 3 {
            "239.192.152.140:6771"
        } else {
            self.group
        };
        let port = match notice {
            2 => 6881,
            4 => 65536,
            _ => 9001,
        };
        let cookie = if notice == 1 { "cookie: echo\r\n" } else { "" };
        let hex = if notice == 5 {
            "x".repeat(40)
        } else {
            hex::encode_upper(hash)
        };
        let body = format!(
            "BT-SEARCH * HTTP/1.1\r\nhost: {host}\r\nPort: {port}\r\nX-Addr: 10.2.3.4\r\nINFOHASH: {hex}\r\nInfohash: {hex}\r\n{cookie}\r\n\r\n"
        );
        self.remote
            .send_to(body.as_bytes(), self.link.inbound.local_addr()?)
            .await?;
        self.link.receive(site, &mut [0; RECEIVE_LIMIT + 1]).await
    }
}

impl Beacon {
    fn fixture() -> Self {
        Self {
            port: 6881,
            cookie: "echo".into(),
            addresses: [Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()].into(),
            subscriptions: LocalDiscovery(Arc::default()),
        }
    }

    fn subscribe(
        &self,
        trust: u8,
        enabled: bool,
        cancel: &CancellationToken,
    ) -> Result<mpsc::Receiver<(SocketAddr, Hash)>> {
        use TorrentVersion::*;
        let identity = match trust {
            0 => SwarmIdentity::new(PRIMARY, Discovery::Public),
            1 => SwarmIdentity::from_info(PRIMARY, Hybrid, Some(b"d7:privatei1ee"))?,
            2 => SwarmIdentity::from_info(PRIMARY, V1Only, None)?,
            3 => SwarmIdentity::from_info(PRIMARY, V2Only, Some(b"de"))?,
            _ => SwarmIdentity::from_info(PRIMARY, Hybrid, Some(b"de"))?,
        };
        let routes = SwarmRoutes::default()
            .with_local_discovery(enabled.then(|| self.subscriptions.clone()));
        Ok(routes
            .network(identity)
            .discover(std::num::NonZeroU16::new(self.port), cancel.clone()))
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0014() -> Result<()> {
    let secondary: Hash = *Sha256::digest(b"de").first_chunk().unwrap();
    let topics = [PRIMARY, secondary, [9; 20]];
    let id = |hash: Hash| topics.iter().position(|item| *item == hash).unwrap_or(2);
    let mut trace = Vec::new();
    for v6 in [false, true] {
        let wire = Loopback::open(v6).await?;
        let mut expected = wire.remote.local_addr()?;
        expected.set_port(9001);
        for enabled in [false, true] {
            for trust in 0..5 {
                let site = Beacon::fixture();
                let cancel = CancellationToken::new();
                if trace.is_empty() {
                    trace.push(json!({"state":{"stopped":cancel.is_cancelled()}}));
                }
                let mut incoming = site.subscribe(trust, enabled, &cancel)?;
                trace.push(json!({"action":"join","args":[enabled,trust],"state":{"stopped":cancel.is_cancelled()}}));
                for closing in [false, true] {
                    if closing {
                        cancel.cancel();
                        trace.push(json!({"action":"cancel","args":[],"state":{"stopped":cancel.is_cancelled()}}));
                        tokio::time::advance(REFRESH).await;
                    }
                    site.announce(std::slice::from_ref(&wire.link)).await;
                    let emitted = wire
                        .emitted()
                        .await?
                        .into_iter()
                        .map(id)
                        .collect::<Vec<_>>();
                    trace.push(json!({"action":"publish","args":[],"state":{"announced":emitted}}));
                    for (topic, hash) in topics.into_iter().enumerate() {
                        for notice in [1, 2, 3, 4, 5, 0, 0] {
                            wire.receive(&site, hash, notice).await?;
                            let mut hits = Vec::new();
                            while let Ok(peer) = incoming.try_recv() {
                                hits.push(peer);
                            }
                            assert!(hits.len() <= 1);
                            let delivered =
                                hits.iter().map(|(_, hash)| id(*hash)).collect::<Vec<_>>();
                            let source = hits.iter().any(|(addr, _)| *addr == expected);
                            trace.push(json!({"action":"receive","args":[topic,notice],"state":{"source":source,"delivered":delivered}}));
                        }
                    }
                }
            }
        }
    }
    conformance::trace(14, trace);
    Ok(())
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0014_cadence() -> Result<()> {
    let v4 = Loopback::open(false).await?;
    let v6 = Loopback::open(true).await?;
    let site = Beacon::fixture();
    let _incoming = site.subscribe(3, true, &CancellationToken::new())?;
    let mut trace = vec![
        json!({"state":{"v4":!v4.emitted().await?.is_empty(),"v6":!v6.emitted().await?.is_empty()}}),
    ];
    for secs in [0, 0, 59, 1, 60, 60, 60, 59, 1, 299, 1, 300] {
        tokio::time::advance(Duration::from_secs(secs)).await;
        site.announce(&[v4.link.clone(), v6.link.clone()]).await;
        let sent4 = v4.emitted().await? == [PRIMARY];
        let sent6 = v6.emitted().await? == [PRIMARY];
        trace.push(json!({"action":"poll","args":[secs],"state":{"v4":sent4,"v6":sent6}}));
    }
    conformance::trace_model("bep_0014_cadence", 14, trace);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn one_packet_a_minute_even_with_late_joins_and_shared_leases() -> Result<()> {
    let wire = Loopback::open(false).await?;
    let links = std::slice::from_ref(&wire.link);
    let site = Beacon::fixture();
    let remove = CancellationToken::new();
    let _first = site.subscribe(3, true, &remove)?;
    let _second = site.subscribe(3, true, &CancellationToken::new())?;
    remove.cancel();
    site.announce(links).await;
    assert_eq!(wire.emitted().await?, [PRIMARY]);
    let (peers, _rx) = mpsc::channel(1);
    site.subscriptions.participate(
        (10..=140).map(|n| [n; 20]),
        &peers,
        &CancellationToken::new(),
    );
    let mut seen = HashSet::new();
    for _ in 0..6 {
        tokio::time::advance(Duration::from_secs(59)).await;
        site.announce(links).await;
        assert!(wire.emitted().await?.is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
        site.announce(links).await;
        for hash in wire.emitted().await? {
            seen.insert(hash);
        }
    }
    assert!((10..=140).all(|n| seen.contains(&[n; 20])));
    Ok(())
}
#[test]
fn malformed_discovery_never_produces_a_partial_contact() {
    let group = SocketAddr::from((V4, PORT));
    let head = "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\n";
    let hash = hex::encode(PRIMARY);
    let legal = format!("{head}Infohash: {hash}\r\nPort: 65535\r\n\r\n");
    let message = Announcement::parse(legal.as_bytes(), group).unwrap();
    assert_eq!(message.hashes, [PRIMARY]);
    assert_eq!(message.port, 65535);
    for bad in [
        legal.replace("BT-SEARCH", "GET"),
        legal.replace("HTTP/1.1", "HTTP/1.0"),
        legal.replace("*", "/"),
        legal.replace("65535", "0"),
        legal.replace("65535", "+18"),
        legal.replace("65535", "1\r\nport: 2"),
        legal.replace("65535", "1\r\nCookie: x\r\ncookie: y"),
        legal.replace("65535", "1\r\nHost: 239.192.152.143:6771"),
        legal.replace("65535", "1\r\nInfohash: 1234"),
        legal.replace(
            "65535",
            &format!("1\r\nunknown: {}", "a".repeat(RECEIVE_LIMIT)),
        ),
        legal.trim_end().to_owned(),
        format!("{legal}body"),
    ] {
        assert!(Announcement::parse(bad.as_bytes(), group).is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn scopes_duplicates_and_closed_subscribers_are_independent() -> Result<()> {
    let site = Beacon::fixture();
    let cancel = CancellationToken::new();
    let mut stream = site.subscribe(3, true, &cancel)?;
    let group = SocketAddr::from((V6, PORT));
    let bytes = site
        .message(group, &[PRIMARY])
        .replace("echo", "other")
        .replace("6881", "4098");
    let source: SocketAddr = "[fe80::2%7]:6771".parse()?;
    let receive = || site.receive(group, source, bytes.as_bytes());
    receive();
    assert_eq!(stream.try_recv()?, ("[fe80::2%7]:4098".parse()?, PRIMARY));
    receive();
    assert!(stream.try_recv().is_err());
    tokio::time::advance(MINUTE).await;
    receive();
    assert_eq!(stream.try_recv()?.1, PRIMARY);
    cancel.cancel();
    tokio::time::advance(MINUTE).await;
    receive();
    assert!(stream.try_recv().is_err());
    let second = site.subscribe(3, true, &CancellationToken::new())?;
    drop(second);
    let wire = Loopback::open(false).await?;
    site.announce(std::slice::from_ref(&wire.link)).await;
    assert!(wire.emitted().await?.is_empty());
    Ok(())
}

// The transport integration fixture shares the production scheduler while
// keeping both BT-SEARCH directions confined to loopback.
impl LocalDiscovery {
    pub(crate) fn loopback() -> Self {
        Self(Arc::default())
    }

    pub(crate) async fn replay(&self, topics: &[Hash]) -> Result<Vec<Hash>> {
        let wire = Loopback::open(false).await?;
        let service = Beacon {
            subscriptions: self.clone(),
            ..Beacon::fixture()
        };
        service.announce(std::slice::from_ref(&wire.link)).await;
        for &hash in topics {
            wire.receive(&service, hash, 0).await?;
        }
        wire.emitted().await
    }
}
