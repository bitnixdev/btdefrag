//! Exercise the transport over real UDP. Build responses independently of
//! the client's packet codec. All sockets and DNS names stay on loopback.
use super::*;
use crate::tracker::{AnnounceEvent, TrackerClient};
use bytes::BufMut;
use serde_json::json;
use std::time::Duration;
use tokio::time::{advance, pause, resume, timeout};

const WAIT: Duration = Duration::from_secs(3);

mod registration;

struct Fixture(UdpSocket);

struct Packet {
    sender: SocketAddr,
    bytes: Vec<u8>,
}

impl Packet {
    fn action(&self) -> u32 {
        u32::from_be_bytes(self.bytes[8..12].try_into().unwrap())
    }

    fn reply(&self, action: u32, body: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.put_u32(action);
        bytes.extend_from_slice(&self.bytes[12..16]);
        bytes.extend_from_slice(body);
        bytes
    }
}

impl Fixture {
    async fn at(addr: &str) -> Result<Self> {
        Ok(Self(UdpSocket::bind(addr).await?))
    }

    fn request(&self, hash: u8) -> AnnounceRequest {
        AnnounceRequest {
            tracker_url: format!("udp://{}/announce?key=abc", self.0.local_addr().unwrap()),
            info_hash: [hash; 20],
            peer_id: [0xbb; 20],
            downloaded: 0,
            left: 10,
            uploaded: 0,
            event: AnnounceEvent::Started,
            compact: true,
            key: 0xaabbccdd,
            port: 6881,
            numwant: Some(200),
        }
    }

    async fn read(&self) -> Result<Packet> {
        let mut bytes = vec![0; 4096];
        let (len, sender) = timeout(WAIT, self.0.recv_from(&mut bytes)).await??;
        bytes.truncate(len);
        Ok(Packet { bytes, sender })
    }

    async fn send(&self, request: &Packet, action: u32, body: &[u8]) -> Result<()> {
        self.0
            .send_to(&request.reply(action, body), request.sender)
            .await?;
        Ok(())
    }

    async fn connect(&self, id: u64) -> Result<SocketAddr> {
        let packet = self.read().await?;
        assert_eq!(packet.action(), 0);
        assert_eq!(packet.bytes.len(), 16);
        self.send(&packet, 0, &id.to_be_bytes()).await?;
        Ok(packet.sender)
    }
}

#[test]
fn urls_handle_ipv6_query_without_path_and_reject_unusable_authorities() {
    for name in ["tracker.example.invalid", "127.0.0.1", "[::1]"] {
        for suffix in ["", "/announce", "?a=1", "/announce?b=2#fragment"] {
            let uri = format!("udp://{name}:6969{suffix}");
            let parsed = Tracker::try_from(uri.as_str()).unwrap().0;
            assert_eq!(parsed.host_str(), Some(name));
            assert_eq!(parsed.port(), Some(6969));
        }
    }
    for url in [
        "udp://",
        "udp://:80",
        "udp://127.0.0.1:0",
        "udp://[::1]",
        "http://127.0.0.1:80",
        "udp://host:65536",
    ] {
        assert!(Tracker::try_from(url).is_err(), "{url}");
    }
}

#[tokio::test]
async fn rejects_unmatched_replies_without_poisoning_cached_identity() -> Result<()> {
    let tracker = Fixture::at("127.0.0.1:0").await?;
    let other = Fixture::at("127.0.0.1:0").await?;
    let client = UdpTrackerClient::from_sources(AnnounceSources::default())?;
    let req = tracker.request(0x11);
    let exchange = async {
        let first = client.announce(&req).await?;
        assert_eq!(first.interval, std::num::NonZeroU32::new(900));
        assert_eq!(
            first.population.map(|p| (p.seeders, p.leechers)),
            Some((3, 7))
        );
        assert_eq!(first.peers, ["192.0.2.1:6881".parse::<SocketAddr>()?]);
        assert!(first.external_ip.is_none());
        let error = client.announce(&req).await.unwrap_err();
        assert!(error.to_string().contains("access denied"));
        Ok::<_, anyhow::Error>(())
    };
    let serve = async {
        let connect = tracker.read().await?;
        assert_eq!(connect.action(), 0);
        // Same IP and transaction ID, but a different source port.
        other.send(&connect, 3, b"unrelated").await?;
        let mut stale = connect.reply(3, b"stale");
        stale[7] ^= 1;
        tracker.0.send_to(&stale, connect.sender).await?;
        tracker.send(&connect, 0, &[0; 7]).await?;
        tracker.send(&connect, 0, &0xabc_u64.to_be_bytes()).await?;
        let announce = tracker.read().await?;
        assert_eq!(announce.sender, connect.sender);
        assert_eq!(announce.action(), 1);
        assert_eq!(&announce.bytes[..8], &0xabc_u64.to_be_bytes());
        assert_eq!(&announce.bytes[16..36], &[0x11; 20]);
        assert_eq!(&announce.bytes[88..92], &0xaabbccddu32.to_be_bytes());
        assert_eq!(&announce.bytes[92..96], &200u32.to_be_bytes());
        // Even a matching transaction must not replace the lease during announce.
        tracker
            .send(&announce, 0, &0xffff_u64.to_be_bytes())
            .await?;
        let mut body = Vec::new();
        body.put_u32(900);
        body.put_u32(7);
        body.put_u32(3);
        body.extend_from_slice(&[192, 0, 2, 1, 0x1a, 0xe1]);
        tracker.send(&announce, 1, &body).await?;
        let reused = tracker.read().await?;
        assert_eq!(reused.action(), 1);
        assert_eq!(reused.sender, connect.sender);
        assert_eq!(&reused.bytes[..8], &0xabc_u64.to_be_bytes());
        tracker.send(&reused, 3, b"access denied").await
    };
    timeout(WAIT, async { tokio::try_join!(exchange, serve) }).await??;
    Ok(())
}

#[tokio::test]
async fn concurrent_requests_own_distinct_sockets_despite_reordered_datagrams() -> Result<()> {
    let tracker = Fixture::at("127.0.0.1:0").await?;
    let client = UdpTrackerClient::from_sources(AnnounceSources::default())?;
    let first = tracker.request(1);
    let second = tracker.request(2);
    let serve = async {
        let a = tracker.read().await?;
        let b = tracker.read().await?;
        assert_ne!(a.sender, b.sender);
        tracker.send(&b, 0, &[0xbb; 8]).await?;
        tracker.send(&a, 0, &[0xaa; 8]).await?;
        let c = tracker.read().await?;
        let d = tracker.read().await?;
        for request in [d, c] {
            assert_eq!(request.action(), 1);
            let id = if request.sender == b.sender {
                0xbb
            } else {
                0xaa
            };
            assert_eq!(&request.bytes[..8], &[id; 8]);
            let mut body = Vec::new();
            body.put_u32(1000 + u32::from(request.bytes[16]));
            body.put_u64(0);
            tracker.send(&request, 1, &body).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let (a, b, ()) = timeout(WAIT, async {
        tokio::try_join!(client.announce(&first), client.announce(&second), serve)
    })
    .await??;
    assert_eq!(
        (a.interval, b.interval),
        (
            std::num::NonZeroU32::new(1001),
            std::num::NonZeroU32::new(1002)
        )
    );
    Ok(())
}

#[tokio::test]
async fn ipv6_announce_binds_listener_source_and_preserves_every_complete_peer() -> Result<()> {
    let tracker = Fixture::at("[::1]:0").await?;
    let listener = tokio::net::TcpListener::bind("[::1]:0").await?;
    let client = UdpTrackerClient::from_sources(AnnounceSources::for_listener(&listener, &[])?)?;
    assert!(
        client
            .announce(&Fixture::at("127.0.0.1:0").await?.request(1))
            .await
            .is_err()
    );
    let req = tracker.request(0x55);
    let serve = async {
        let source = tracker.connect(42).await?;
        assert_eq!(source.ip(), listener.local_addr()?.ip());
        let sent = tracker.read().await?;
        assert_eq!(sent.sender, source);
        assert_eq!(&sent.bytes[84..88], &[0; 4]);
        assert_eq!(&sent.bytes[88..92], &req.key.to_be_bytes());
        let mut body = Vec::new();
        body.put_u32(900);
        body.put_u64(0);
        for n in 1..=200 {
            body.extend_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
            body.put_u16(n);
        }
        tracker.send(&sent, 1, &body).await
    };
    let (response, ()) = timeout(WAIT, async {
        tokio::try_join!(client.announce(&req), serve)
    })
    .await??;
    assert_eq!(response.peers.len(), 200);
    assert_eq!(response.peers[199], "[::1]:200".parse::<SocketAddr>()?);
    Ok(())
}

#[tokio::test]
async fn bulk_scrape_batches_without_announcing_or_accepting_missing_rows() -> Result<()> {
    let tracker = Fixture::at("127.0.0.1:0").await?;
    let url = tracker.request(0x22).tracker_url;
    let client = TrackerClient::new();
    assert!(client.scrape_udp(&url, &[]).await.is_err());
    let hashes: Vec<_> = (0u8..75).map(|n| [n; 20]).collect();
    let serve = async {
        let sender = tracker.connect(97).await?;
        for batch in hashes.chunks(74) {
            let scrape = tracker.read().await?;
            assert_eq!(scrape.action(), 2);
            assert_eq!(scrape.sender, sender);
            assert_eq!(&scrape.bytes[..8], &97u64.to_be_bytes());
            assert_eq!(&scrape.bytes[16..], batch.as_flattened());
            let mut body = Vec::new();
            for hash in batch {
                body.put_u32(u32::from(hash[0]));
                body.put_u32(90);
                body.put_u32(100);
            }
            tracker.send(&scrape, 2, &body[..body.len() - 1]).await?;
            body.extend_from_slice(&[0xff; 15]);
            tracker.send(&scrape, 2, &body).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let (rows, ()) = timeout(WAIT, async {
        tokio::try_join!(client.scrape_udp(&url, &hashes), serve)
    })
    .await??;
    assert_eq!(rows.len(), 75);
    for (i, (hash, row)) in rows.into_iter().enumerate() {
        assert_eq!(hash, hashes[i]);
        assert_eq!(<(u32, u32, u32)>::from(row), (i as u32, 90, 100));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0015_transport() -> Result<()> {
    let tracker = Fixture::at("127.0.0.1:0").await?;
    let client = UdpTrackerClient::from_sources(AnnounceSources::default())?;
    let req = tracker.request(1);
    let join = tokio::spawn(async move { client.announce(&req).await });
    let mut run = vec![json!({"state":{"stage":5}})];
    let connect = tracker.read().await?;
    run.push(json!({"action":"begin","args":[1,60],"state":{"stage":connect.action()}}));
    tracker.send(&connect, 0, &42u64.to_be_bytes()).await?;
    let first = tracker.read().await?;
    run.push(json!({"action":"receive","args":[0,true],"state":{"stage":first.action()}}));
    let mut last = first;
    // Exercise the BEP's expired-announce example using Tokio's virtual clock
    // only between actual datagrams. No wall-clock waits or external traffic.
    for seconds in [15, 30, 60, 120] {
        pause();
        advance(Duration::from_secs(seconds) + Duration::from_millis(10)).await;
        resume();
        last = tracker.read().await?;
        run.push(json!({"action":"timeout","args":[],"state":{"stage":last.action()}}));
    }
    tracker.send(&last, 0, &84u64.to_be_bytes()).await?;
    let fresh = tracker.read().await?;
    run.push(json!({"action":"receive","args":[0,true],"state":{"stage":fresh.action()}}));
    assert_eq!(&fresh.bytes[..8], &84u64.to_be_bytes());
    tracker.send(&fresh, 1, &[0; 12]).await?;
    let result = timeout(WAIT, join).await??;
    run.push(
        json!({"action":"receive","args":[1,true],"state":{"stage":if result.is_ok(){3}else{4}}}),
    );
    crate::bep::conformance::trace(15, run);
    Ok(())
}

#[tokio::test]
async fn successful_announces_do_not_extend_the_original_lease() -> Result<()> {
    let tracker = Fixture::at("127.0.0.1:0").await?;
    let client = UdpTrackerClient::from_sources(AnnounceSources::default())?;
    for (n, since_last) in [0, 50, 11].into_iter().enumerate() {
        pause();
        advance(Duration::from_secs(since_last)).await;
        resume();
        let request = tracker.request(n as u8);
        let serve = async {
            let id = if n < 2 { 0x1111u64 } else { 0x2222u64 };
            if n != 1 {
                tracker.connect(id).await?;
            }
            let announce = tracker.read().await?;
            assert_eq!(announce.action(), 1);
            assert_eq!(&announce.bytes[..8], &id.to_be_bytes());
            tracker.send(&announce, 1, &[0; 12]).await
        };
        timeout(WAIT, async {
            tokio::try_join!(client.announce(&request), serve)
        })
        .await??;
    }
    Ok(())
}

#[tokio::test]
async fn alternate_family_success_only_suppresses_retransmissions() -> Result<()> {
    let tracker = Fixture::at("127.0.0.1:0").await?;
    let route = Route {
        source: "127.0.0.1".parse()?,
        tracker: tracker.0.local_addr()?,
    };
    let request = tracker.request(4);
    let operation = tokio::spawn(async move {
        Connections::default()
            .exchange(
                route,
                Operation::Announce(&request),
                &AtomicBool::new(true),
                &Registration::default(),
            )
            .await
    });
    tracker.connect(42).await?;
    let announce = tracker.read().await?;
    assert_eq!(announce.action(), 1);
    pause();
    advance(Duration::from_secs(16)).await;
    resume();
    let result = timeout(WAIT, operation).await??;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("alternate UDP tracker source timed out")
    );
    Ok(())
}
