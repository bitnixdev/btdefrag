//! Poll one successor per subscription and interval. All network I/O
//! precedes the coordinator lock. A retry cannot overwrite a user file.
use super::{Publication, Subscription};
use crate::{
    bep::{bep_0007::AnnounceSources, bep_0036::FeedClient, bep_0037::AnonymousProxy},
    db::own::OwnDb,
    swarm::download_coordinator::{DownloadCoordinator, MagnetDownload},
    tracker::TrackerClient,
};
use anyhow::{Result, ensure};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{io::AsyncReadExt, sync::Mutex};

const PERIOD: Duration = Duration::from_secs(3600);
const LIMIT: u64 = 16 * 1024 * 1024;

pub struct Updates(FeedClient);

impl TryFrom<&TrackerClient> for Updates {
    type Error = anyhow::Error;
    fn try_from(tracker: &TrackerClient) -> Result<Self> {
        Ok(Self(FeedClient::new(tracker)?))
    }
}

impl TryFrom<Option<AnonymousProxy>> for Updates {
    type Error = anyhow::Error;
    fn try_from(proxy: Option<AnonymousProxy>) -> Result<Self> {
        let tracker = match proxy {
            Some(proxy) => TrackerClient::anonymous(proxy)?,
            None => TrackerClient::from_sources(AnnounceSources::none())?,
        };
        Self::try_from(&tracker)
    }
}

impl Publication {
    async fn read(path: &Path) -> Result<Self> {
        let mut bytes = Vec::new();
        tokio::fs::File::open(path)
            .await?
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(bytes.len() as u64 <= LIMIT, "update source too large");
        Self::try_from(bytes)
    }
}

impl Updates {
    /// Explicitly save a validated torrent for inspection, including unsigned
    /// publications. Never start peer traffic or grant future authority.
    pub async fn fetch(&self, source: &Path, destination: &Path) -> Result<()> {
        use std::io::Write;
        let current = Publication::read(source).await?;
        let bytes = self.0.get(&current.initial()?).await?;
        let next = Publication::try_from(bytes)?;
        ensure!(next.topic() != current.topic(), "no newer torrent");
        let destination = destination.to_owned();
        tokio::task::spawn_blocking(move || {
            let parent = destination
                .parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let mut file = tempfile::NamedTempFile::new_in(parent)?;
            file.write_all(&next.encoded)?;
            file.persist_noclobber(destination)?;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    /// The daemon alone holds the subscription list. Removing a source on
    /// its next start disables polling but retains the last recorded cursor.
    pub async fn follow(
        self,
        paths: Vec<PathBuf>,
        directory: PathBuf,
        db: OwnDb,
        downloads: Arc<Mutex<DownloadCoordinator>>,
    ) -> Result<()> {
        ensure!(paths.len() <= 64, "at most 64 update subscriptions");
        let mut registered = HashSet::new();
        let mut subscriptions = Vec::new();
        for path in paths {
            let feed = Subscription::from_source(Publication::read(&path).await?)?;
            if registered.insert(feed.key.clone()) {
                subscriptions.push(feed.resume(&db).await?);
            }
        }
        tokio::fs::create_dir_all(&directory).await?;
        let runtime = Runtime {
            updates: self,
            db,
            downloads,
            directory,
        };
        tokio::spawn(runtime.run(subscriptions));
        Ok(())
    }
}

impl Subscription {
    async fn resume(self, db: &OwnDb) -> Result<Self> {
        match db.get_setting(&self.key).await? {
            Some(json) => Ok(Self {
                cursor: serde_json::from_str(&json)?,
                ..self
            }),
            None => Ok(self),
        }
    }
}

struct Runtime {
    updates: Updates,
    db: OwnDb,
    downloads: Arc<Mutex<DownloadCoordinator>>,
    directory: PathBuf,
}

impl Runtime {
    async fn poll(&self, feed: &mut Subscription) -> Result<()> {
        let Some(endpoint) = &feed.cursor.request else {
            return Ok(());
        };
        let received = Publication::try_from(self.updates.0.get(&endpoint.parse()?).await?)?;
        let Some((meta, next)) = feed.successor(received)? else {
            return Ok(());
        };
        let ids = MagnetDownload::from_metainfo(meta)
            .start_in(&mut *self.downloads.lock().await, &self.directory)
            .await?;
        // Registration deduplicates selected files if a crash occurs before
        // this durable write. A failed registration leaves the source active.
        self.db
            .set_setting(&feed.key, &serde_json::to_string(&next)?)
            .await?;
        feed.cursor = next;
        log::info!("BEP 39 accepted update, queued {} files", ids.len());
        Ok(())
    }

    async fn run(self, mut feeds: Vec<Subscription>) {
        loop {
            feeds.retain(|feed| feed.cursor.request.is_some());
            if feeds.is_empty() {
                return;
            }
            for feed in &mut feeds {
                if self.poll(feed).await.is_err() {
                    // Peer and feed URLs can contain secret query parameters.
                    log::warn!("BEP 39 update unavailable or unauthorized, retrying in one hour");
                }
            }
            tokio::time::sleep(PERIOD).await;
        }
    }
}

#[cfg(test)]
impl Updates {
    fn loopback() -> Result<Self> {
        Ok(Self(FeedClient::new(&TrackerClient::new())?.loopback()))
    }
}

#[cfg(test)]
mod tests;
