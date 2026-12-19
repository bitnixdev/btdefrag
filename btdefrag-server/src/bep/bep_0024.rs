//! BEP 24 packed tracker addresses, also used for BEP 10 `yourip`.
//! Wire validity and confidence are separate. A valid hint can be useful in a
//! private network without qualifying as evidence for public peer ranking.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex};
use tokio::time::{Duration, Instant};

/// BEP 24 has no port. Compact peer and DHT socket addresses are longer.
pub(crate) struct PackedIp<'a>(pub(crate) &'a [u8]);

impl PackedIp<'_> {
    pub(crate) fn decode(self) -> Option<IpAddr> {
        match self.0.len() {
            4 => Some(Ipv4Addr::from(*self.0.first_chunk::<4>()?).into()),
            16 => Some(Ipv6Addr::from(*self.0.first_chunk::<16>()?).into()),
            _ => None,
        }
    }
}

/// Candidate global unicast addresses shared with the BEP 11 endpoint filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PublicAddress(IpAddr);

#[derive(Debug)]
pub(crate) struct NonPublic;

impl TryFrom<IpAddr> for PublicAddress {
    type Error = NonPublic;
    fn try_from(address: IpAddr) -> Result<Self, NonPublic> {
        let routable = match address {
            IpAddr::V4(ip) => {
                let [a, b, c, _] = ip.octets();
                (1..224).contains(&a)
                    && !ip.is_loopback()
                    && !ip.is_private()
                    && !ip.is_link_local()
                    && !ip.is_documentation()
                    && !matches!(
                        (a, b, c),
                        (100, 64..=127, _) | (198, 18..=19, _) | (192, 0, 0) | (192, 88, 99)
                    )
            }
            IpAddr::V6(ip) => {
                let [prefix, next, ..] = ip.segments();
                (0x2000..=0x3fff).contains(&prefix)
                    && !matches!(
                        (prefix, next),
                        (0x2001, 0..=0x01ff | 0x0db8) | (0x2002, _) | (0x3fff, 0..=0x0fff)
                    )
            }
        };
        routable.then_some(Self(address)).ok_or(NonPublic)
    }
}

/// Store a network prefix only. Peers can choose their IDs and ports.
/// All local reporters, including a possible proxy, share a single vote.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Witness {
    Local,
    V4([u8; 3]),
    V6([u8; 6]),
}
impl From<IpAddr> for Witness {
    fn from(ip: IpAddr) -> Self {
        match PublicAddress::try_from(ip) {
            Ok(PublicAddress(IpAddr::V4(addr))) => Self::V4(*addr.octets().first_chunk().unwrap()),
            Ok(PublicAddress(IpAddr::V6(addr))) => Self::V6(*addr.octets().first_chunk().unwrap()),
            Err(_) => Self::Local,
        }
    }
}

/// Local policy for untrusted hints. Limit independent voters per family and
/// expire evidence across network changes. Neither value is a BEP wire limit.
const VOTERS: usize = 128;
const RETENTION: Duration = Duration::from_secs(60 * 60);

#[derive(Default)]
struct Ballot(VecDeque<(Witness, PublicAddress, Instant)>);

impl Ballot {
    fn record(&mut self, source: Witness, address: PublicAddress, now: Instant) {
        self.0.retain(|(reporter, _, _)| *reporter != source);
        if self.0.len() == VOTERS {
            self.0.pop_front();
        }
        self.0.push_back((source, address, now));
    }
    fn confirmed(&self, now: Instant) -> Option<IpAddr> {
        let mut votes = HashMap::<PublicAddress, usize>::new();
        let mut total = 0;
        for (_, ip, time) in &self.0 {
            if now.saturating_duration_since(*time) < RETENTION {
                total += 1;
                *votes.entry(*ip).or_default() += 1;
            }
        }
        votes
            .into_iter()
            .find_map(|(ip, count)| (count >= 2 && count > total / 2).then_some(ip.0))
    }
}

/// Share observations between HTTP announce transports and peer sessions on
/// one listener. A DHT socket has its own consensus since its NAT may differ.
#[derive(Clone, Default)]
pub struct ExternalIpConsensus(Arc<Mutex<[Ballot; 2]>>);

impl ExternalIpConsensus {
    /// Bind evidence to the remote socket, never to the address asserted by it.
    pub fn record(&self, reporter: IpAddr, reported: IpAddr) {
        let reporter = reporter.to_canonical();
        let Ok(ip) = PublicAddress::try_from(reported.to_canonical()) else {
            return;
        };
        if ip.0.is_ipv4() != reporter.is_ipv4() {
            return;
        }
        self.0.lock().expect("external address votes")[usize::from(reporter.is_ipv6())].record(
            Witness::from(reporter),
            ip,
            Instant::now(),
        );
    }
    /// Compute a snapshot under the lock, then release it before returning.
    pub fn confirmed(&self) -> impl Iterator<Item = IpAddr> + use<> {
        let now = Instant::now();
        let ballots = self.0.lock().expect("external address votes");
        [ballots[0].confirmed(now), ballots[1].confirmed(now)]
            .into_iter()
            .flatten()
    }
}
#[cfg(test)]
mod replay {
    use super::*;
    use crate::bep::{
        bep_0003::http::HttpTrackerClient,
        bep_0007::TrackerAddresses,
        conformance::{trace, trace_model},
    };
    use crate::tracker::{AnnounceEvent, AnnounceRequest, AnnounceResponse};
    use anyhow::Result;
    use serde_json::json;
    use std::net::SocketAddr;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    struct Announce {
        response: Vec<u8>,
    }

    impl Announce {
        fn new(binary: bool, bytes: &[u8], success: bool) -> Self {
            let mut response = b"d11:external ip".to_vec();
            if binary {
                response.extend(format!("{}:", bytes.len()).as_bytes());
                response.extend(bytes);
            } else {
                response.extend(b"i123e");
            }
            if !success {
                response.extend(b"14:failure reason4:fail");
            }
            response.extend(b"8:intervali300e5:peers0:e");
            Self { response }
        }

        async fn serve(self, listener: TcpListener) -> Result<String> {
            let (socket, _) = listener.accept().await?;
            let mut request = String::new();
            let mut lines = BufReader::new(socket);
            lines.read_line(&mut request).await?;
            let mut line = String::new();
            while lines.read_line(&mut line).await? > 0 && line != "\r\n" {
                line.clear();
            }
            let stream = lines.get_mut();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        self.response.len()
                    )
                    .as_bytes(),
                )
                .await?;
            stream.write_all(&self.response).await?;

            Ok(request)
        }
        async fn send(
            self,
            client: &HttpTrackerClient,
            address: SocketAddr,
        ) -> Result<AnnounceResponse> {
            let listener = TcpListener::bind(address).await?;
            let local = listener.local_addr()?;
            let request = AnnounceRequest {
                tracker_url: format!("http://{local}/announce"),
                info_hash: [2; 20],
                peer_id: [1; 20],
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 1,
                event: AnnounceEvent::Started,
                compact: true,
                key: 7,
                numwant: None,
            };
            let serve = self.serve(listener);
            let (served, reply) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                tokio::join!(serve, client.announce(&request))
            })
            .await?;
            served?;
            reply
        }
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0024() -> Result<()> {
        let client = HttpTrackerClient::private(Default::default())?;
        let observed = |reply: Option<&AnnounceResponse>| {
            let family = match reply.and_then(|reply| reply.external_ip) {
                Some(IpAddr::V4(_)) => 4,
                Some(IpAddr::V6(_)) => 6,
                None => 0,
            };
            json!({"accepted":reply.is_some(),"family":family})
        };
        let mut trace_log = vec![json!({"state":observed(None)})];
        for width in 0..=18 {
            for binary in [true, false] {
                for success in [true, false] {
                    let unpacked: Vec<_> = (0..width).map(|i| i + 32).collect();
                    let result = Announce::new(binary, &unpacked, success)
                        .send(&client, "127.0.0.1:0".parse()?)
                        .await;
                    if let Some(ip) = result.as_ref().ok().and_then(|r| r.external_ip) {
                        match ip {
                            IpAddr::V4(ip) => assert_eq!(ip.octets().as_slice(), unpacked),
                            IpAddr::V6(ip) => assert_eq!(ip.octets().as_slice(), unpacked),
                        }
                    }
                    trace_log.push(json!({"action":"announce","args":[width,binary,success],"state":observed(result.as_ref().ok())}));
                }
            }
        }
        trace(24, trace_log);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0024_dual() -> Result<()> {
        let observed = |votes: &ExternalIpConsensus| {
            let seen: Vec<_> = votes
                .confirmed()
                .map(|ip| if ip.is_ipv4() { 4 } else { 6 })
                .collect();
            json!({"seen":seen})
        };
        let mut log = vec![json!({"state":observed(&ExternalIpConsensus::default())})];
        for (a, b) in [(false, false), (true, false), (false, true), (true, true)] {
            let client = HttpTrackerClient::private(Default::default())?;
            let targets = TrackerAddresses::Dual {
                ipv4: "127.0.0.1:0".parse()?,
                ipv6: "[::1]:0".parse()?,
            };
            let response = targets
                .announce(&Default::default(), |_, addr| {
                    let body = if addr.is_ipv4() {
                        Announce::new(a, &[8, 8, 4, 4], true)
                    } else {
                        Announce::new(
                            b,
                            &"2606:4700:4700::1111".parse::<Ipv6Addr>().unwrap().octets(),
                            true,
                        )
                    };
                    body.send(&client, addr)
                })
                .await?;
            assert!(response.peers.is_empty());
            let votes = client.observations();
            assert!(votes.confirmed().next().is_none());
            // A single additional independent peer can corroborate only
            // addresses actually seen on the corresponding tracker connection.
            witness(&votes, "9.9.9.9".parse()?, "8.8.4.4".parse()?);
            witness(
                &votes,
                "2001:4860:4860::8888".parse()?,
                "2606:4700:4700::1111".parse()?,
            );
            log.push(json!({"action":"dual","args":[a,b],"state":observed(&votes)}));
        }
        trace_model("bep_0024_dual", 24, log);
        Ok(())
    }

    #[tokio::test]
    async fn configured_source_shares_private_observations_without_publishing_private_identity()
    -> Result<()> {
        use crate::bep::{
            bep_0012::AnnounceList,
            bep_0027::{Discovery, TrackerRegistry},
        };
        use crate::tracker::{Announcement, TrackerClient, TrackerSession};
        use futures::StreamExt;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let local = listener.local_addr()?;
        let client = Arc::new(TrackerClient::for_listener(&listener, &[local.ip()])?);
        let registry = TrackerRegistry::default();
        let observed = "8.8.4.4".parse()?;
        for (discovery, query, hash, peer_id) in [
            (
                Discovery::TrackerOnly,
                "?passkey=private",
                [b'x'; 20],
                [b'p'; 20],
            ),
            (Discovery::Public, "", [b'y'; 20], [b'q'; 20]),
        ] {
            let tracker = TcpListener::bind("127.0.0.1:0").await?;
            let tracker_url = format!("http://{}/announce{query}", tracker.local_addr()?);
            let mut session = TrackerSession::new(
                client.clone(),
                AnnounceList::from_tiers(vec![vec![tracker_url]]),
                registry.participate(hash, discovery),
                hash,
                peer_id,
                std::num::NonZeroU16::new(local.port()),
                1,
            );
            let serve = Announce::new(true, &[8, 8, 4, 4], true).serve(tracker);
            let announce = session
                .announce(AnnounceEvent::Started, 0, 0)
                .collect::<Vec<_>>();
            let (request, replies) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(serve, announce)
            })
            .await?;
            assert!(
                matches!(replies.last(),Some(Announcement::Response{response,..}) if response.external_ip==Some(observed))
            );
            let request = request?;
            let private = discovery == Discovery::TrackerOnly;
            assert_eq!(request.contains("passkey=private"), private);
            assert_eq!(request.contains(&"x".repeat(20)), private);
            assert_eq!(request.contains(&"p".repeat(20)), private);
            assert!(!request.contains("8.8.4.4"));
            if private {
                assert!(session.observations().confirmed().next().is_none());
                witness(&session.observations(), "9.9.9.9".parse()?, observed);
            }
            assert!(client.observations().confirmed().eq([observed]));
        }
        Ok(())
    }
    fn witness(votes: &ExternalIpConsensus, remote: IpAddr, reported: IpAddr) {
        use crate::bep::{bep_0003::messages::PeerMessage, bep_0010::PeerExtensionMap};
        let extensions = PeerExtensionMap::default();
        let PeerMessage::Extended { ext_id: 0, payload } =
            extensions.offer(reported, None, None, false)
        else {
            panic!("missing BEP 10 offer")
        };
        extensions
            .negotiated(&payload)
            .unwrap()
            .observe_address(remote, votes);
    }

    #[tokio::test(start_paused = true)]
    #[ignore = "requires spock"]
    async fn spock_bep_0024_consensus() {
        let observations = ExternalIpConsensus::default();
        let ips: [[IpAddr; 2]; 2] = [
            ["8.8.4.4", "8.8.8.8"],
            ["2606:4700:4700::1111", "2606:4700:4700::1001"],
        ]
        .map(|pair| pair.map(|ip| ip.parse().unwrap()));
        let observe = || {
            let mut confirm = [0; 2];
            for ip in observations.confirmed() {
                let f = usize::from(ip.is_ipv6());
                confirm[f] = ips[f].iter().position(|&v| v == ip).unwrap() + 1;
            }
            json!({"ipv4":{"confirm":confirm[0]},"ipv6":{"confirm":confirm[1]}})
        };
        let mut log = vec![json!({"state":observe()})];
        // Ternary choices for each family and prefix: abstain or vote A/B.
        for state in 0..3_u32.pow(6) {
            for seat in 0..6 {
                let choice = state / 3_u32.pow(seat) % 3;
                if choice == 0 {
                    continue;
                }
                let v6 = seat >= 3;
                let source = seat % 3;
                let second = choice == 2;
                // Change a vote from an alias, then repeat it from a third address.
                for (slot, second) in [(7, !second), (8, second), (9, second)] {
                    let ip = ips[usize::from(v6)][usize::from(second)];
                    let reporter = if v6 {
                        IpAddr::V6(Ipv6Addr::new(0x2606, 0, source as u16, 0, 0, 0, 0, slot))
                    } else {
                        IpAddr::V4(Ipv4Addr::new(11, 22, source as u8, slot as u8))
                    };
                    witness(&observations, reporter, ip);
                    log.push(
                        json!({"action":"report","args":[v6,source,second],"state":observe()}),
                    );
                }
            }
            observations.record("8.8.8.8".parse().unwrap(), ips[1][0]);
            observations.record("9.9.9.9".parse().unwrap(), "192.168.1.1".parse().unwrap());
            log.push(json!({"action":"ignore","args":[],"state":observe()}));
            tokio::time::advance(RETENTION).await;
            log.push(json!({"action":"expire","args":[],"state":observe()}));
        }
        trace_model("bep_0024_consensus", 24, log);
    }
    #[test]
    fn every_length_preserves_only_address_bytes() {
        for width in 0..=255 {
            let raw = vec![0x11u8; width];
            assert_eq!(PackedIp(&raw).decode().is_some(), matches!(width, 4 | 16));
        }
        assert_eq!(
            PackedIp(&Ipv6Addr::LOCALHOST.octets()).decode(),
            Some(Ipv6Addr::LOCALHOST.into())
        );
    }

    #[test]
    fn mapped_sockets_and_prefix_aliases_have_one_vote_and_no_tie_break() {
        let observations = ExternalIpConsensus::default();
        let [a, b] = ["1.1.1.1", "8.8.4.4"].map(|s| s.parse().unwrap());
        for source in ["4.3.2.1", "4.3.2.2", "::ffff:4.3.2.3"] {
            observations.record(source.parse().unwrap(), a);
        }
        assert!(observations.confirmed().next().is_none());
        observations.record("5.3.2.1".parse().unwrap(), a);
        assert!(observations.confirmed().eq([a]));
        observations.record("4.3.2.4".parse().unwrap(), b);
        assert!(observations.confirmed().next().is_none());
        observations.record("6.3.2.1".parse().unwrap(), b);
        assert!(observations.confirmed().eq([b]));
        observations.record("7.3.2.1".parse().unwrap(), a);
        assert!(observations.confirmed().next().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn independent_expiry_and_bounded_memory() {
        let observations = ExternalIpConsensus::default();
        let ip = "1.2.3.4".parse().unwrap();
        observations.record("44.1.1.1".parse().unwrap(), ip);
        tokio::time::advance(RETENTION / 2).await;
        observations.record("45.1.1.1".parse().unwrap(), ip);
        assert!(observations.confirmed().eq([ip]));
        tokio::time::advance(RETENTION / 2).await;
        assert!(observations.confirmed().next().is_none());
        for i in 0..=u8::MAX {
            observations.record(Ipv4Addr::new(46, 22, i, 1).into(), ip);
        }
        assert_eq!(observations.0.lock().unwrap()[0].0.len(), VOTERS);
        assert!(observations.confirmed().eq([ip]));
    }
}
