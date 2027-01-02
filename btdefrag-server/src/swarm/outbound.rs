//! Outgoing connections authenticate the swarm identity before registration.
use super::transport::PeerStream;
use super::{inbound::IncomingPeer, network::SwarmNetwork};
use crate::bep::bep_0003::handshake::Handshake;
use crate::bep::bep_0023::{PeerEndpoint, PeerTarget};
use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::Instant;

/// Space actual opens across discovery batches, including one-at-a-time DHT
/// results and retries becoming eligible on the same timer tick.
#[derive(Default)]
pub(super) struct DialPace(Option<Instant>);

impl DialPace {
    pub(super) fn reserve(&mut self, retry: bool, rng: &mut impl rand::Rng) -> Instant {
        let now = Instant::now();
        // A cold start should find its first reachable peer quickly. Spread
        // a full batch of 30 cooled contacts over 5.4–12 seconds instead.
        let gap = if retry { 180..=400 } else { 40..=160 };
        let start = self.0.unwrap_or(now).max(now) + Duration::from_millis(rng.random_range(gap));
        self.0 = Some(start);
        start
    }
}

#[derive(Debug, PartialEq, Eq)]
enum TimedOut {
    Connect,
    Handshake,
}

impl std::fmt::Display for TimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Connect => "connection timed out",
            Self::Handshake => "handshake timed out",
        })
    }
}

#[derive(Default)]
pub(super) struct DialReport {
    handshakes: usize,
    connect_timeouts: usize,
    handshake_timeouts: usize,
    other_errors: usize,
}

impl DialReport {
    pub(super) fn record(&mut self, result: &Result<IncomingPeer>) {
        match result {
            Ok(_) => self.handshakes += 1,
            Err(e) => match e.downcast_ref::<TimedOut>() {
                Some(TimedOut::Connect) => self.connect_timeouts += 1,
                Some(TimedOut::Handshake) => self.handshake_timeouts += 1,
                None => self.other_errors += 1,
            },
        }
    }

    pub(super) fn take(&mut self) -> Option<Self> {
        (self.handshakes + self.connect_timeouts + self.handshake_timeouts + self.other_errors > 0)
            .then(|| std::mem::take(self))
    }
}

impl std::fmt::Display for DialReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} handshakes, {} connect timeouts, {} handshake timeouts, {} other errors",
            self.handshakes, self.connect_timeouts, self.handshake_timeouts, self.other_errors
        )
    }
}

pub struct OutboundHandshake {
    our_peer_id: [u8; 20],
    network: SwarmNetwork,
    scope: Option<crate::bep::bep_0027::PeerScope>,
}

impl OutboundHandshake {
    pub fn new(our_peer_id: [u8; 20], network: SwarmNetwork) -> Self {
        Self {
            our_peer_id,
            network,
            scope: None,
        }
    }

    pub(super) fn for_tracker(self, session: &crate::tracker::TrackerSession) -> Self {
        Self {
            scope: session.bind_outbound(),
            ..self
        }
    }

    pub(super) fn with_scope(self, scope: Option<crate::bep::bep_0027::PeerScope>) -> Self {
        Self { scope, ..self }
    }

    pub async fn connect(&self, addr: SocketAddr, timeout: Duration) -> Result<IncomingPeer> {
        self.dial(addr.into(), timeout).await
    }
    pub(crate) async fn dial(&self, target: PeerTarget, timeout: Duration) -> Result<IncomingPeer> {
        if let PeerTarget::Socket(peer) = &target {
            anyhow::ensure!(peer.dialable(), "invalid peer destination");
        }
        self.exchange(timeout, self.network.open(target)).await
    }

    pub(crate) async fn dial_utp(
        &self,
        peer: PeerEndpoint,
        timeout: Duration,
    ) -> Result<IncomingPeer> {
        let addr = *peer.as_ref();
        self.exchange(timeout, async {
            Ok((peer, self.network.connect_utp(addr).await?))
        })
        .await
    }

    async fn exchange(
        &self,
        timeout: Duration,
        connection: impl Future<Output = Result<(PeerEndpoint, PeerStream)>>,
    ) -> Result<IncomingPeer> {
        let deadline = Instant::now() + timeout;
        let (peer, stream) = tokio::time::timeout_at(deadline, connection)
            .await
            .context(TimedOut::Connect)?
            .context("connect to peer")?;
        tokio::time::timeout_at(deadline, self.finish(peer, stream))
            .await
            .context(TimedOut::Handshake)?
    }

    async fn finish(&self, peer: PeerEndpoint, mut stream: PeerStream) -> Result<IncomingPeer> {
        let addr = *peer.as_ref();
        let network = self.network.negotiating(&stream, addr)?;
        let offer = network.offer(self.our_peer_id);
        if let (PeerStream::Right(utp), Some(active)) = (&mut stream, &self.scope) {
            utp.bind(active)?;
        }
        offer.write(&mut stream).await?;
        let response = Handshake::read(&mut stream).await?;
        let (id, negotiated) = network.accept(&offer, &response)?;
        peer.verify(id)?;
        Ok(IncomingPeer::new(stream, addr, id, negotiated, response).in_scope(self.scope.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn public(hash: [u8; 20]) -> SwarmNetwork {
        crate::swarm::network::SwarmIdentity::new(hash, crate::bep::bep_0027::Discovery::Public)
            .on(None)
    }

    const TIMEOUT: Duration = Duration::from_secs(5);

    #[tokio::test(start_paused = true)]
    async fn jitter_separates_bursts_without_carrying_idle_time_forward() {
        use rand::SeedableRng;
        let mut rng = rand::rngs::StdRng::seed_from_u64(55);
        let mut pace = DialPace::default();
        for round in 0..8 {
            let mut last = Instant::now();
            let mut gaps = std::collections::HashSet::new();
            let retry = round % 2 == 1;
            let (min, max) = if retry { (180, 400) } else { (40, 160) };
            for _ in 0..30 {
                let start = pace.reserve(retry, &mut rng);
                let gap = start - last;
                assert!((Duration::from_millis(min)..=Duration::from_millis(max)).contains(&gap));
                gaps.insert(gap);
                last = start;
            }
            assert!(gaps.len() > 1);
            tokio::time::advance(Duration::from_secs(30)).await;
        }
    }

    #[tokio::test]
    async fn one_deadline_distinguishes_a_missing_connection_from_a_silent_peer() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (stream, accepted) =
            tokio::try_join!(tokio::net::TcpStream::connect(addr), listener.accept())?;
        let _silent = accepted.0;
        tokio::time::pause();
        let connector = OutboundHandshake::new([1; 20], public([2; 20]));
        let mut stats = DialReport::default();
        stats.record(&connector.exchange(TIMEOUT, std::future::pending()).await);
        let start = Instant::now();
        let stalled = connector
            .exchange(TIMEOUT, async {
                tokio::time::sleep(Duration::from_secs(4)).await;
                Ok((addr.into(), PeerStream::Left(stream)))
            })
            .await;
        stats.record(&stalled);
        // Tokio rounds a deadline up to the next millisecond tick.
        assert!((TIMEOUT..=TIMEOUT + Duration::from_millis(1)).contains(&start.elapsed()));
        let first = stats.take().unwrap();
        assert_eq!(
            (
                first.connect_timeouts,
                first.handshake_timeouts,
                first.other_errors
            ),
            (1, 1, 0)
        );
        assert!(stats.take().is_none());
        Ok(())
    }

    /// Spawn a mock peer that accepts a connection and responds with a handshake.
    async fn scripted_peer(
        info_hash: [u8; 20],
        peer_id: [u8; 20],
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Read their handshake first
            let _their_hs = Handshake::read(&mut stream).await.unwrap();
            // Send ours back
            let hs = Handshake::new(info_hash, peer_id);
            hs.write(&mut stream).await.unwrap();
        });

        (addr, handle)
    }

    #[tokio::test]
    async fn outbound_handshake_success() {
        let info_hash = [0x11; 20];
        let our_peer_id = [0x22; 20];
        let remote_peer_id = [0x33; 20];

        let (addr, peer_task) = scripted_peer(info_hash, remote_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(info_hash));
        let (_, _, returned_peer_id, negotiated) = connector
            .connect(addr, TIMEOUT)
            .await
            .unwrap()
            .admit(&std::collections::HashMap::<_, ()>::new())
            .unwrap();
        assert!(negotiated.fast() && negotiated.extensions());

        assert_eq!(returned_peer_id, remote_peer_id);
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_info_hash_mismatch() {
        let our_info_hash = [0x11; 20];
        let wrong_info_hash = [0xFF; 20];
        let our_peer_id = [0x22; 20];
        let remote_peer_id = [0x33; 20];

        let (addr, peer_task) = scripted_peer(wrong_info_hash, remote_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(our_info_hash));
        let result = connector.connect(addr, TIMEOUT).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("info_hash mismatch")
        );
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_self_connection_rejected() {
        let info_hash = [0x11; 20];
        let our_peer_id = [0x22; 20];

        // Mock peer responds with OUR peer_id (simulating connecting to ourselves)
        let (addr, peer_task) = scripted_peer(info_hash, our_peer_id).await;

        let connector = OutboundHandshake::new(our_peer_id, public(info_hash));
        let result = connector.connect(addr, TIMEOUT).await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("ourselves"));
        peer_task.await.unwrap();
    }
}
