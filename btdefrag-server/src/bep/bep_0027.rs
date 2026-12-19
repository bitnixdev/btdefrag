//! BEP 27. An absent info dictionary on legacy records cannot establish
//! permission to publish an infohash outside its original tracker list.
use crate::bep::bep_0003::bencode::Bencoded;
use anyhow::{Result, bail};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as SyncMutex, Weak};
use tokio::sync::{Mutex, MutexGuard, RwLock};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Discovery {
    Public,
    TrackerOnly,
}

impl TryFrom<&[u8]> for Discovery {
    type Error = anyhow::Error;

    fn try_from(info: &[u8]) -> Result<Self> {
        match Bencoded::new(info).dictionary_value(b"private")? {
            None | Some(b"i0e") => Ok(Self::Public),
            Some(b"i1e") => Ok(Self::TrackerOnly),
            Some(_) => bail!("invalid private flag in torrent info dictionary"),
        }
    }
}

impl Discovery {
    pub fn allows_exchange(self) -> bool {
        self == Self::Public
    }
}

type Registrations = HashMap<[u8; 20], Weak<PrivateTracker>>;

/// Every local view of one private swarm must use the same tracker, even
/// when a download and a seed independently shuffle their announce lists.
#[derive(Clone, Default)]
pub struct TrackerRegistry(Arc<SyncMutex<Registrations>>);

impl TrackerRegistry {
    pub fn participate(&self, hash: [u8; 20], discovery: Discovery) -> TrackerAccess {
        if discovery.allows_exchange() {
            return TrackerAccess(None);
        }
        let mut entries = self.0.lock().expect("tracker registry poisoned");
        entries.retain(|_, entry| entry.strong_count() != 0);
        let owner = entries.entry(hash).or_default();
        let tracker = owner.upgrade().unwrap_or_else(|| {
            let tracker = Arc::new(PrivateTracker::default());
            *owner = Arc::downgrade(&tracker);
            tracker
        });
        TrackerAccess(Some(tracker))
    }
}

#[derive(Clone)]
pub struct TrackerAccess(Option<Arc<PrivateTracker>>);

impl TrackerAccess {
    pub(crate) fn allows_public_sources(&self) -> bool {
        self.0.is_none()
    }
    /// Serializing the private round keeps concurrent swarms from successfully
    /// announcing to two different trackers. Public swarms do not take a lock.
    pub async fn begin(&self) -> TrackerRound<'_> {
        TrackerRound(match &self.0 {
            Some(tracker) => Some(Selection {
                selected: tracker.selected.lock().await,
                tracker,
            }),
            None => None,
        })
    }

    /// Bind the handshake before replying, without waiting for a tracker
    /// request in progress. Waiting could move a socket into the next swarm.
    pub(crate) fn bind_inbound(&self) -> Option<PeerScope> {
        self.0.as_deref().map(PrivateTracker::participate)
    }
}

#[derive(Default)]
struct PrivateTracker {
    selected: Mutex<Option<String>>,
    peers: SyncMutex<PeerScope>,
}

impl PrivateTracker {
    fn participate(&self) -> PeerScope {
        self.peers.lock().expect("peer scope poisoned").clone()
    }

    async fn switch(&self) {
        self.participate().disconnect().await;
        *self.peers.lock().expect("peer scope poisoned") = PeerScope::default();
    }
}

impl Drop for PrivateTracker {
    fn drop(&mut self) {
        self.peers.get_mut().expect("peer scope poisoned").revoke();
    }
}

struct Selection<'a> {
    selected: MutexGuard<'a, Option<String>>,
    tracker: &'a PrivateTracker,
}

pub struct TrackerRound<'a>(Option<Selection<'a>>);

impl TrackerRound<'_> {
    pub fn is_private(&self) -> bool {
        self.0.is_some()
    }

    /// Retry the selected URL first across tiers. Never borrow a URL from
    /// another copy of the same private torrent with a different tracker list.
    pub fn candidates(
        &self,
        mut urls: Vec<(usize, String)>,
        current_only: bool,
    ) -> Vec<(usize, String)> {
        let Some(selection) = &self.0 else {
            return urls;
        };
        let mut seen = HashSet::new();
        urls.retain(|(_, url)| seen.insert(url.clone()));
        if let Some(active) = selection.selected.as_ref() {
            let Some(index) = urls.iter().position(|(_, url)| url == active) else {
                return vec![];
            };
            urls[..=index].rotate_right(1);
        }
        if current_only {
            urls.truncate(usize::from(selection.selected.is_some()));
        }
        urls
    }

    /// The caller advances only after a failed announce. Cancel old sessions
    /// and wait until their I/O has finished before sending the next announce.
    pub async fn select(&mut self, url: &str) {
        if let Some(selection) = &mut self.0 {
            if selection.selected.as_deref().is_some_and(|old| old != url) {
                selection.tracker.switch().await;
            }
            *selection.selected = Some(url.to_owned());
        }
    }

    pub fn participate(&self, scope: &mut PeerScope) -> bool {
        let Some(selection) = &self.0 else {
            return false;
        };
        let expired = scope.expired();
        *scope = selection.tracker.participate();
        expired
    }
}

/// A single tracker's lifetime for peer tasks and pending connections.
/// Cancellation alone does not guarantee that old sockets have been dropped.
#[derive(Clone, Debug, Default)]
pub struct PeerScope {
    end: CancellationToken,
    active: Arc<RwLock<()>>,
    waiting: Arc<SyncMutex<Vec<Weak<QueuedTcp>>>>,
}

/// A completed TCP handshake can sit in a channel after its task has
/// finished. Either the swarm or tracker failover takes the socket once.
#[derive(Debug)]
pub(crate) struct QueuedTcp(SyncMutex<Option<tokio::net::TcpStream>>);

impl QueuedTcp {
    pub(crate) fn release(&self) -> Option<tokio::net::TcpStream> {
        self.0.lock().expect("queued socket poisoned").take()
    }
}

/// A protocol actor may outlive a peer task because a completed handshake
/// is waiting in a channel. Keep tracker failover waiting for that actor.
#[derive(Debug)]
pub(crate) struct TransportLease {
    _active: tokio::sync::OwnedRwLockReadGuard<()>,
    end: CancellationToken,
}

impl TransportLease {
    pub(crate) async fn revoked(self) {
        self.end.cancelled().await;
    }
}

impl PeerScope {
    pub(crate) fn transport(&self) -> Result<TransportLease> {
        // Already inside run(). Never queue a nested reader behind failover.
        let active = self.active.clone().try_read_owned()?;
        if self.expired() {
            bail!("private tracker changed");
        }
        Ok(TransportLease {
            _active: active,
            end: self.end.clone(),
        })
    }

    pub async fn run<F: Future>(&self, task: F) -> Option<F::Output> {
        let _active = self.active.read().await;
        self.end.run_until_cancelled(task).await
    }

    pub async fn changed(&self) {
        self.end.cancelled().await;
    }

    pub(crate) fn expired(&self) -> bool {
        self.end.is_cancelled()
    }

    pub(crate) fn queue(&self, stream: tokio::net::TcpStream) -> Arc<QueuedTcp> {
        let mut waiting = self.waiting.lock().expect("peer queue poisoned");
        let peer = Arc::new(QueuedTcp(SyncMutex::new(
            (!self.expired()).then_some(stream),
        )));
        // Only the in-flight handoffs own sockets. Never retain old peers.
        waiting.retain(|peer| peer.strong_count() != 0);
        waiting.push(Arc::downgrade(&peer));
        peer
    }

    fn revoke(&self) {
        self.end.cancel();
        let mut waiting = self.waiting.lock().expect("peer queue poisoned");
        for peer in waiting.drain(..).filter_map(|entry| entry.upgrade()) {
            drop(peer.release());
        }
    }

    async fn disconnect(&self) {
        self.revoke();
        drop(self.active.write().await);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0012::AnnounceList;
    use crate::tracker::{AnnounceEvent, Announcement, TrackerClient, TrackerSession};
    use axum::{Router, http::StatusCode, routing::get};
    use futures::StreamExt;
    use serde_json::{Value, json};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::net::TcpListener;
    use tokio::time::{Duration, timeout};

    #[test]
    fn privacy_is_a_unique_integer_inside_the_original_info_dictionary() {
        for raw in [b"de".as_slice(), b"d7:privatei0ee", b"d1:xd7:privatei1eee"] {
            assert!(Discovery::try_from(raw).unwrap().allows_exchange());
        }
        assert!(
            !Discovery::try_from(b"d7:privatei1ee".as_slice())
                .unwrap()
                .allows_exchange()
        );
        for raw in [
            b"d7:privatei1e7:privatei0ee".as_slice(),
            b"d7:private1:1e",
            b"d7:privatei2ee",
            b"d7:privatei1e",
        ] {
            assert!(Discovery::try_from(raw).is_err());
        }
    }

    #[tokio::test]
    async fn all_views_release_connections_and_pending_dials_on_switch() {
        let registry = TrackerRegistry::default();
        let seed = registry.participate([0x31; 20], Discovery::TrackerOnly);
        let download = registry.participate([0x31; 20], Discovery::TrackerOnly);
        let separate = registry.participate([0x32; 20], Discovery::TrackerOnly);
        let first = "https://first.invalid/announce";
        let second = "https://second.invalid/announce";
        let urls = vec![(0, first.to_owned()), (1, second.to_owned())];

        let mut scope = PeerScope::default();
        let mut round = seed.begin().await;
        assert!(round.candidates(urls.clone(), true).is_empty());
        round.select(second).await;
        round.participate(&mut scope);
        drop(round);
        assert_eq!(separate.begin().await.candidates(urls.clone(), false), urls);
        let mut other = download.begin().await;
        assert_eq!(other.candidates(urls.clone(), false)[0].1, second);
        assert_eq!(other.candidates(urls.clone(), true), [urls[1].clone()]);
        assert!(other.candidates(vec![urls[0].clone()], false).is_empty());
        let (connected, started) = tokio::sync::oneshot::channel();
        let socket = scope.clone();
        let peer = tokio::spawn(async move {
            socket
                .run(async {
                    let _ = connected.send(());
                    std::future::pending::<()>().await;
                })
                .await
        });
        let dial = scope.clone();
        started.await.unwrap();
        other.select(second).await;
        assert!(!scope.expired());
        timeout(Duration::from_secs(1), other.select(first))
            .await
            .unwrap();
        assert!(peer.await.unwrap().is_none());
        assert!(
            dial.run(async { panic!("stale dial started") })
                .await
                .is_none()
        );
        assert!(other.participate(&mut scope));
        assert_eq!(scope.run(async { 17 }).await, Some(17));
    }

    /// Two independently reachable HTTP trackers. The peer ports identify
    /// the responding tracker, so the trace can detect any mixed peer set.
    struct Trackers {
        urls: Vec<Vec<String>>,
        available: [Arc<AtomicBool>; 2],
        calls: Arc<SyncMutex<Vec<usize>>>,
        stop: CancellationToken,
    }

    impl Drop for Trackers {
        fn drop(&mut self) {
            self.stop.cancel();
        }
    }

    impl Trackers {
        async fn listen() -> Self {
            let mut urls = Vec::new();
            let calls = Arc::new(SyncMutex::new(Vec::new()));
            let available = [
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(true)),
            ];
            let stop = CancellationToken::new();
            for (i, reachable) in available.iter().cloned().enumerate() {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                urls.push(vec![format!(
                    "http://{}/announce",
                    listener.local_addr().unwrap()
                )]);
                let log = calls.clone();
                let route = get(move || {
                    let ok = reachable.load(Ordering::Relaxed);
                    log.lock().unwrap().push(i);
                    async move {
                        if !ok {
                            return (StatusCode::SERVICE_UNAVAILABLE, Vec::new());
                        }
                        let mut bytes = b"d8:intervali300e5:peers6:\x7f\x00\x00\x01\x1a".to_vec();
                        bytes.push(0xe1 + u8::try_from(i).unwrap());
                        bytes.push(b'e');
                        (StatusCode::OK, bytes)
                    }
                });
                let app = Router::new().route("/announce", route);
                let shutdown = stop.clone();
                tokio::spawn(async move {
                    axum::serve(listener, app)
                        .with_graceful_shutdown(shutdown.cancelled_owned())
                        .await
                        .unwrap();
                });
            }
            Self {
                urls,
                available,
                calls,
                stop,
            }
        }

        fn private_session(&self, registry: &TrackerRegistry) -> TrackerSession {
            let access = registry.participate([0x38; 20], Discovery::TrackerOnly);
            TrackerSession::new(
                Arc::new(TrackerClient::new()),
                AnnounceList::from_tiers_unshuffled(self.urls.clone()),
                access,
                [0x38; 20],
                [0x13; 20],
                std::num::NonZeroU16::new(6881),
                32768,
            )
        }

        async fn observe(&self, session: &mut TrackerSession, up: [bool; 2]) -> Value {
            for (flag, value) in self.available.iter().zip(up) {
                flag.store(value, Ordering::Relaxed);
            }
            let mut peers = Vec::new();
            let mut revoked = false;
            let responses = session.announce(AnnounceEvent::None, 0, 0);
            tokio::pin!(responses);
            while let Some(notice) = responses.next().await {
                match notice {
                    Announcement::TrackerChanged => {
                        assert!(peers.is_empty(), "change must precede new peers");
                        revoked = true;
                    }
                    Announcement::Response { response, .. } => {
                        peers.extend(response.peers.iter().map(|addr| addr.port() - 6881));
                    }
                }
            }
            let calls = std::mem::take(&mut *self.calls.lock().unwrap());
            json!({"action":"announce", "args":up, "state": {
                "active": calls.last().unwrap(),
                "contacted":calls,
                "revoked": revoked,
                "peers": peers
            }})
        }
    }

    #[tokio::test]
    async fn a_recovered_higher_tier_cannot_take_over_before_failure() {
        let pair = Trackers::listen().await;
        let mut session = pair.private_session(&TrackerRegistry::default());
        let first = pair.observe(&mut session, [true, true]).await;
        assert_eq!(first["state"]["contacted"], json!([0]));
        let switched = pair.observe(&mut session, [false, true]).await;
        assert_eq!(
            switched["state"],
            json!({"active":1,"contacted":[0,1],"revoked":true,"peers":[1]})
        );
        let recovered = pair.observe(&mut session, [true, true]).await;
        assert_eq!(recovered["state"]["contacted"], json!([1]));
        assert_eq!(recovered["state"]["revoked"], false);
    }

    #[tokio::test]
    async fn concurrent_views_do_not_keep_failing_over_each_other() {
        let pair = Trackers::listen().await;
        let registry = TrackerRegistry::default();
        let mut seed = pair.private_session(&registry);
        let mut download = pair.private_session(&registry);
        pair.observe(&mut seed, [true, true]).await;
        pair.observe(&mut download, [true, true]).await;
        pair.observe(&mut seed, [false, false]).await;
        let refresh = pair.observe(&mut download, [false, false]).await;
        assert_eq!(refresh["state"]["contacted"], json!([1]));
        assert_eq!(refresh["state"]["revoked"], true);
        let ready = seed.peer_task(async {}).await;
        assert!(
            ready.is_some(),
            "refresh must not invalidate the initiating view"
        );
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0027() {
        let pair = Trackers::listen().await;
        let mut session = pair.private_session(&TrackerRegistry::default());
        let mut steps = vec![json!({"state":{"contacted":pair.calls.lock().unwrap().clone()}})];
        for up in [
            [true, true],
            [false, true],
            [true, true],
            [false, false],
            [true, false],
            [false, true],
            [true, false],
        ] {
            steps.push(pair.observe(&mut session, up).await);
        }
        crate::bep::conformance::trace(27, steps);
    }
}
