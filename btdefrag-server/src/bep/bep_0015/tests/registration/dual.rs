//! Paired UDP sockets at the same localhost port. The slower route stays
//! open so the operating system cannot turn silence into a refusal.
use super::*;
use tokio::time::Instant;

impl Packet {
    fn key(&self) -> &[u8] {
        &self.bytes[88..92]
    }
}

struct Pair {
    first: Fixture,
    other: Fixture,
    port: u16,
}

impl Pair {
    async fn open(v6_first: bool) -> Result<Self> {
        let v4 = Fixture::at("127.0.0.1:0").await?;
        let port = v4.0.local_addr()?.port();
        let v6 = Fixture::at(&format!("[::1]:{port}")).await?;
        let (first, other) = if v6_first { (v6, v4) } else { (v4, v6) };
        Ok(Self { first, other, port })
    }

    // A sandbox may list only 127.0.0.1 for localhost even when ::1 works.
    fn client(&self) -> Result<UdpTrackerClient> {
        Ok(UdpTrackerClient {
            loopback: Some(|port| TrackerAddresses::Dual {
                ipv4: (std::net::Ipv4Addr::LOCALHOST, port).into(),
                ipv6: (std::net::Ipv6Addr::LOCALHOST, port).into(),
            }),
            ..UdpTrackerClient::from_sources(AnnounceSources::default())?
        })
    }

    async fn capture(&self, connecting: bool, early: bool) -> Result<(Packet, Packet)> {
        let (_, connect) = tokio::try_join!(self.first.connect(61), self.other.read())?;
        assert_eq!(connect.action(), 0);
        let started = self.first.read().await?;
        if early {
            self.first.send(&started, 1, &[0; 12]).await?;
        }
        let other = if connecting {
            connect
        } else {
            self.other.send(&connect, 0, &62u64.to_be_bytes()).await?;
            self.other.read().await?
        };
        Ok((started, other))
    }

    async fn observe(
        &self,
        finish: impl Future<Output = ()>,
        key: &[u8],
    ) -> Result<(Vec<u32>, bool)> {
        let mut finish = std::pin::pin!(finish);
        let mut events = Vec::new();
        let mut unchanged = true;
        loop {
            let (socket, packet, first) = tokio::select! {
                _=&mut finish=>break,
                p=self.first.read()=>(&self.first,p?,true),
                p=self.other.read()=>(&self.other,p?,false),
            };
            if packet.action() == 0 {
                socket.send(&packet, 0, &63u64.to_be_bytes()).await?;
                continue;
            }
            unchanged &= packet.key() == key;
            if first {
                events.extend(packet.events());
            }
            socket.send(&packet, 1, &[0; 12]).await?;
        }
        Ok((events, unchanged))
    }

    async fn play(self, connecting: bool, early: bool, accepted: bool) -> Result<()> {
        let client = TrackerClient::new()
            .with_udp_client(self.client()?)
            .with_loopback_txt(&format!("BITTORRENT UDP:{}", self.port));
        let url = format!("udp://localhost:{}/announce", self.port);
        let mut session = TrackerSession::new(
            Arc::new(client),
            AnnounceList::from_torrent(Some(&url), None),
            TrackerRegistry::default().participate([8; 20], Discovery::Public),
            [8; 20],
            [9; 20],
            std::num::NonZeroU16::new(6881),
            8,
        );
        let mut schedule = TrackerSchedule::default();
        let mut run = vec![json!({"state":{"registered":session.event()==AnnounceEvent::None}})];
        let (first, other) = tokio::select! {
            _=schedule.next(&mut session,AnnounceEvent::Started,0,0,None)=>bail!("round ended early"),
            captured=self.capture(connecting,early)=>captured?,
        };
        let mut events = first.events();
        events.extend(other.events());
        let shared = other.action() == 0 || first.key() == other.key();
        run.push(json!({"action":"start","args":[connecting],"state":{"starting":events,"shared_key":shared}}));
        let start = Instant::now();
        {
            let mut close = std::pin::pin!(schedule.settle(&mut session));
            let waiting = futures::poll!(close.as_mut()).is_pending();
            if !accepted {
                self.first.send(&first, 3, b"declined").await?;
                self.other.send(&other, 3, b"declined").await?;
            } else if !early {
                self.first.send(&first, 1, &[0; 12]).await?;
            }
            if waiting {
                close.await;
            }
        }
        let registered = session.event() == AnnounceEvent::None;
        run.push(json!({"action":"settle","args":[accepted],"state":{"registered":registered,"prompt":start.elapsed()<WAIT}}));
        let finish = async {
            schedule.complete(&mut session, 0, 8).await;
            session.stop(0, 8, Some(0)).await;
        };
        let (events, shared) = self.observe(finish, first.key()).await?;
        run.push(
            json!({"action":"finish","args":[],"state":{"events":events,"shared_key":shared}}),
        );
        conformance::trace_model("bep_0007_receipt", 7, run);
        Ok(())
    }
}

#[tokio::test]
async fn a_normal_registration_waits_for_the_longer_interval() -> Result<()> {
    let pair = Pair::open(true).await?;
    let client = pair.client()?;
    let mut request = pair.first.request(8);
    request.tracker_url = format!("udp://localhost:{}/announce", pair.port);
    let registration = Registration::from(request.event);
    let mut round = std::pin::pin!(client.announce_with(&request, &registration));
    let (_, slower) = tokio::select! {
        _ = &mut round => bail!("discarded slower source"),
        captured = pair.capture(false, true) => captured?,
    };
    let mut body = Vec::new();
    body.put_u32(3600);
    body.put_u64(0);
    pair.other.send(&slower, 1, &body).await?;
    assert_eq!(
        timeout(WAIT, round).await??.interval,
        std::num::NonZeroU32::new(3600)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0007_receipt() -> Result<()> {
    for v6_first in [false, true] {
        for (connecting, early, accepted) in [
            (false, true, true),
            (false, false, true),
            (true, true, true),
            (true, false, true),
            (false, false, false),
        ] {
            let pair = Pair::open(v6_first).await?;
            timeout(
                Duration::from_secs(12),
                pair.play(connecting, early, accepted),
            )
            .await??;
        }
    }
    Ok(())
}
