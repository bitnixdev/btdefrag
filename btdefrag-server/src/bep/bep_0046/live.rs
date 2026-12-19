//! A subscription lives as long as its RPC stream. Losing the stream
//! stops new lookups and renewals. Already selected files keep downloading.
use super::{MutableItem, OwnDb, Revision, UpdateSource};
use crate::bep::{bep_0009::MetadataIdentity, bep_0027::Discovery};
use crate::swarm::download_coordinator::DownloadCoordinator;
use anyhow::{Context, Result, ensure};
use btdefrag_proto::btdefrag::{PublishUpdateRequest, TorrentUpdate};
use futures::{StreamExt, stream::BoxStream};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    sync::{Mutex, watch},
    time::{Duration, Instant, Interval, MissedTickBehavior, interval_at},
};
use tonic::Status;

type Mailbox = watch::Receiver<Option<MutableItem>>;
pub(crate) type Subscription = BoxStream<'static, Result<TorrentUpdate, Status>>;

/// Network port shared by the active DHT and deterministic clock tests.
#[tonic::async_trait]
pub trait UpdateNetwork: Send + Sync + 'static {
    async fn newer(
        &self,
        key: [u8; 32],
        salt: &[u8],
        since: Option<i64>,
    ) -> Result<Option<MutableItem>>;
    async fn listen(&self, key: [u8; 32], salt: &[u8]) -> Result<Mailbox>;
    async fn announce(&self, item: &MutableItem) -> Result<usize>;
    /// Optional BEP 50 push after the acknowledged revision is admitted.
    async fn notify(&self, _item: &MutableItem) {}
    async fn renew(&self, item: &MutableItem) -> Result<usize>;
}

const POLL: Duration = Duration::from_secs(15 * 60);
const HOUR: Duration = Duration::from_secs(60 * 60);

struct Clock {
    ticks: Interval,
    started: Instant,
    hour: u64,
}

impl Clock {
    fn new(period: Duration) -> Self {
        let now = Instant::now();
        let mut ticks = interval_at(now, period);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            ticks,
            started: now,
            hour: 0,
        }
    }

    async fn tick(&mut self) -> bool {
        self.ticks.tick().await;
        // Anchor each renewal to subscription start. A late wake-up must
        // neither skip the next hour nor trigger a burst of missed puts.
        let hour = self.started.elapsed().as_secs() / HOUR.as_secs();
        let due = hour > self.hour;
        self.hour = hour;
        due
    }
}

pub(crate) struct Updates<N> {
    node: N,
    db: OwnDb,
    downloads: Arc<Mutex<DownloadCoordinator>>,
}

impl<N: UpdateNetwork> Updates<N> {
    pub(crate) fn new(node: N, db: OwnDb, downloads: Arc<Mutex<DownloadCoordinator>>) -> Self {
        Self {
            node,
            db,
            downloads,
        }
    }

    async fn select(
        &self,
        source: &UpdateSource,
        next: &Revision,
        directory: &Path,
    ) -> Result<Vec<i64>> {
        let resolver = self.downloads.lock().await.resolver();
        let download = resolver.select_magnet(next.magnet()).await?.public()?;
        let mut coordinator = self.downloads.lock().await;
        // Metadata transfer may have overlapped a newer authenticated reply.
        source.require_current(&self.db, next).await?;
        download
            .admit_in(&mut coordinator, directory, next.into())
            .await
    }

    pub(crate) async fn once(&self, source: UpdateSource, directory: &Path) -> Result<Vec<i64>> {
        let next = source
            .latest(&self.node, &self.db)
            .await?
            .context("no BEP 46 update found")?;
        self.select(&source, &next, directory).await
    }

    pub(crate) async fn follow(
        self,
        source: UpdateSource,
        directory: PathBuf,
    ) -> Result<Subscription> {
        let directory = tokio::fs::canonicalize(directory).await?;
        ensure!(directory.is_dir(), "update output must be a directory");
        Ok(async_stream::stream! {
            let mut clock = Clock::new(POLL);
            let mut active: Option<Revision> = None;
            let mut pushes = None;
            loop {
                let (candidate, renew) = tokio::select! {
                    biased;
                    due = clock.tick() => {
                        if pushes.is_none()
                            && let Ok(mut mailbox) = self.node.listen(source.key, &source.salt).await
                        {
                            mailbox.mark_changed();
                            pushes = Some(mailbox);
                        }
                        (source.latest(&self.node, &self.db).await, due)
                    }
                    pushed = Self::receive(&mut pushes) => {
                        let Some(item) = pushed else { continue };
                        (source.accept(&self.db, item).await.map(Some), false)
                    }
                };
                match candidate {
                    Ok(Some(next)) if active.as_ref().is_none_or(|r| next.sequence() > r.sequence()) => {
                        match self.select(&source, &next, &directory).await {
                            Ok(ids) => {
                                let mut notice = source.report(&next);
                                notice.download_ids = ids;
                                active = Some(next);
                                yield Ok(notice);
                            }
                            Err(_) => yield Ok(source.retry("cannot select this public update, retrying at next poll")),
                        }
                    }
                    Ok(None) => yield Ok(source.retry("no signed revision available yet")),
                    Err(_) => yield Ok(source.retry("update unavailable or rejected")),
                    _ => {}
                }
                if renew
                    && let Some(current) = &active
                    && source.require_current(&self.db, current).await.is_ok()
                {
                    yield Ok(self.refresh(&source, current).await);
                }
            }
        }.boxed())
    }

    async fn receive(pushes: &mut Option<Mailbox>) -> Option<MutableItem> {
        let Some(mailbox) = pushes else {
            return std::future::pending().await;
        };
        if mailbox.changed().await.is_err() {
            *pushes = None;
            return None;
        }
        mailbox.borrow_and_update().clone()
    }

    async fn refresh(&self, source: &UpdateSource, current: &Revision) -> TorrentUpdate {
        match current.refresh(&self.node).await {
            Ok(n) => {
                let mut notice = source.report(current);
                notice.storage_replies = Some(n as u64);
                notice
            }
            Err(_) => source.retry("DHT refresh failed, retrying in one hour"),
        }
    }

    pub(crate) async fn publish(self, request: PublishUpdateRequest) -> Result<Subscription> {
        let source = UpdateSource::try_from(request.uri.as_str())?;
        let item = MutableItem::verify(
            source.key,
            &source.salt,
            request.sequence,
            request
                .signature
                .as_slice()
                .try_into()
                .context("invalid signature width")?,
            &request.value,
        )?;
        let revision = source.authenticate(item)?;
        self.require_public(&revision).await?;
        source.require_publishable(&self.db, &revision).await?;
        Ok(async_stream::try_stream! {
            let published = self.announce(&source, &revision).await?;
            // Keep the BEP 50 topic joined for this stream's lifetime.
            // Read-only DHT nodes can still maintain the BEP 44 publication.
            let _topic = self.node.listen(source.key, &source.salt).await.ok();
            let mut renewals = interval_at(Instant::now() + HOUR, HOUR);
            renewals.set_missed_tick_behavior(MissedTickBehavior::Skip);
            yield published;
            loop {
                renewals.tick().await;
                source.require_current(&self.db, &revision).await
                    .map_err(|_| Status::failed_precondition("publication superseded"))?;
                self.require_public(&revision).await
                    .map_err(|_| Status::failed_precondition("publication is no longer a public torrent"))?;
                yield self.refresh(&source, &revision).await;
            }
        }.boxed())
    }

    // Only a confirmed put can advance the local head. The permit covers
    // the put and admission, and ends before yielding to the RPC client.
    async fn announce(
        &self,
        source: &UpdateSource,
        revision: &Revision,
    ) -> Result<TorrentUpdate, Status> {
        let _writer = self.db.begin_publication(&revision.item).await;
        source
            .require_publishable(&self.db, revision)
            .await
            .map_err(|_| Status::failed_precondition("publication superseded"))?;
        self.require_public(revision).await.map_err(|_| {
            Status::failed_precondition("publication is no longer a public torrent")
        })?;
        let count = self
            .node
            .announce(&revision.item)
            .await
            .map_err(|_| Status::unavailable("DHT publication failed"))?;
        if count == 0 {
            return Err(Status::unavailable("no DHT storage acknowledgements"));
        }
        // A signed GET or push can arrive while the network is pending.
        let accepted = source
            .accept(&self.db, revision.item.clone())
            .await
            .map_err(|_| Status::failed_precondition("publication could not be admitted"))?;
        if accepted.item != revision.item {
            return Err(Status::failed_precondition("publication superseded"));
        }
        self.node.notify(&revision.item).await;
        let mut result = source.report(revision);
        result.storage_replies = Some(count as u64);
        Ok(result)
    }

    async fn require_public(&self, revision: &Revision) -> Result<()> {
        let identity = MetadataIdentity::V1(revision.link.wire_hash());
        let info = self
            .db
            .known_swarm(identity)
            .await?
            .and_then(|row| row.info_dict)
            .context("register a public torrent before publishing its infohash")?;
        ensure!(
            identity.verify(&info) && Discovery::try_from(info.as_slice())?.allows_exchange(),
            "BEP 46 publication requires an authenticated public torrent"
        );
        Ok(())
    }
}

impl UpdateSource {
    async fn require_publishable(&self, db: &OwnDb, proposal: &Revision) -> Result<()> {
        ensure!(
            self.saved(db).await?.is_none_or(
                |head| head.sequence() < proposal.sequence() || head.item == proposal.item
            ),
            "obsolete or conflicting BEP 46 publication"
        );
        Ok(())
    }

    pub(crate) async fn require_current(&self, db: &OwnDb, next: &Revision) -> Result<()> {
        ensure!(
            self.saved(db)
                .await?
                .is_some_and(|current| current.item == next.item),
            "BEP 46 update superseded"
        );
        Ok(())
    }

    fn retry(&self, message: &str) -> TorrentUpdate {
        TorrentUpdate {
            uri: self.as_magnet(),
            warning: message.into(),
            ..Default::default()
        }
    }
    fn report(&self, revision: &Revision) -> TorrentUpdate {
        TorrentUpdate {
            uri: self.as_magnet(),
            sequence: revision.sequence(),
            info_hash: hex::encode(revision.link.wire_hash()),
            ..Default::default()
        }
    }
}
