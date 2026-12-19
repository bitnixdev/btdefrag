//! BEP 36. A subscription is owned by a streaming request. Dropping the
//! stream stops refreshing. Files already scheduled use normal persistence.
mod http;
mod rss;
pub(crate) use http::{FeedClient, FeedContacts};

use crate::{
    swarm::downloads::{Downloads, MagnetDownload},
    torrent::Metainfo,
    tracker::TrackerClient,
};
use anyhow::{Context, Result, ensure};
use btdefrag_proto::btdefrag::{ReadRssRequest, RssEntry};
use rss::{Entry, Feed, Link, XML_LIMIT};
use std::{
    collections::{HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};
use tonic::Status;
use url::Url;

struct Destination {
    folder: PathBuf,
    downloads: Arc<Mutex<Downloads>>,
}

impl Link {
    async fn resolve(
        self,
        client: &FeedClient,
        destination: &Destination,
    ) -> Result<MagnetDownload> {
        if self.0.scheme() == "magnet" {
            let magnet = crate::bep::bep_0009::Magnet::try_from(self.0.as_str())?
                .in_feed(|address| client.permits_tracker(address));
            let resolver = destination.downloads.lock().await.sources();
            return resolver.select_magnet(&magnet).await?.public();
        }
        let bytes = client.get(&self.0).await?;
        let mut meta = Metainfo::parse(&bytes)?;
        for tier in &mut meta.tracker_url_tiers {
            tier.retain(|address| client.permits_tracker(address));
        }
        meta.tracker_url_tiers.retain(|tier| !tier.is_empty());
        MagnetDownload::from_metainfo(meta).public()
    }
}

impl Destination {
    async fn schedule(&self, client: &FeedClient, link: Link) -> Result<Vec<i64>> {
        let selected = link.resolve(client, self).await?;
        let mut coordinator = self.downloads.lock().await;
        selected.start_in(&mut coordinator, &self.folder).await
    }
}

/// Bound memory for a long-lived watch. The catalog remains authoritative
/// for selected files if a feed repeats an older entry after eviction.
#[derive(Default)]
struct Seen {
    ids: HashSet<[u8; 32]>,
    recent: VecDeque<[u8; 32]>,
}

impl Seen {
    fn accepts(&self, id: &[u8; 32]) -> bool {
        !self.ids.contains(id)
    }

    fn acknowledge(&mut self, id: [u8; 32]) {
        if self.ids.insert(id) {
            self.recent.push_back(id);
            if self.recent.len() > 8192
                && let Some(oldest) = self.recent.pop_front()
            {
                self.ids.remove(&oldest);
            }
        }
    }
}

pub(crate) struct Subscription {
    url: Url,
    client: FeedClient,
    destination: Option<Destination>,
    watch: bool,
    only: Option<[u8; 32]>,
    seen: Seen,
    deadline: Option<Instant>,
}

impl Subscription {
    fn new(
        url: Url,
        client: FeedClient,
        destination: Option<Destination>,
        watch: bool,
        only: Option<[u8; 32]>,
    ) -> Self {
        Self {
            url,
            client,
            destination,
            watch,
            only,
            seen: Seen::default(),
            deadline: None,
        }
    }

    pub(crate) fn from_request(
        request: ReadRssRequest,
        tracker: &TrackerClient,
        downloads: Option<Arc<Mutex<Downloads>>>,
    ) -> Result<Self> {
        let url = Url::parse(&request.url)?;
        ensure!(
            matches!(url.scheme(), "https" | "http") && url.has_host(),
            "expected HTTP(S) feed"
        );
        let only = request
            .only
            .map(|id| -> Result<[u8; 32]> {
                let mut bytes = [0; 32];
                hex::decode_to_slice(id, &mut bytes)?;
                Ok(bytes)
            })
            .transpose()?;
        let destination = request
            .output_directory
            .map(|dir| -> Result<Destination> {
                let folder = PathBuf::from(dir);
                ensure!(folder.is_absolute(), "expected absolute output path");
                Ok(Destination {
                    folder,
                    downloads: downloads.context("downloads unavailable")?,
                })
            })
            .transpose()?;
        Ok(Self::new(
            url,
            FeedClient::for_tracker(tracker)?,
            destination,
            request.watch,
            only,
        ))
    }

    fn retries(&self, failure: &anyhow::Error) -> bool {
        // Fail the first request promptly. Only an established watch owns
        // a refresh deadline and a set of acknowledgements worth retaining.
        if !self.watch || self.deadline.is_none() {
            return false;
        }
        let Some(error) = failure.downcast_ref::<reqwest::Error>() else {
            return false;
        };
        match error.status() {
            Some(code) => matches!(code.as_u16(), 408 | 429 | 500..=599),
            None => {
                error.is_timeout() || error.is_connect() || error.is_body() || error.is_request()
            }
        }
    }

    async fn poll(&mut self, now: Instant) -> Result<Option<Feed>> {
        if self.deadline.is_some_and(|due| due > now) {
            return Ok(None);
        }
        let bytes = match self.client.read(&self.url, XML_LIMIT).await {
            Ok(bytes) => bytes,
            Err(error) if self.retries(&error) => {
                self.deadline = Some(now + Duration::from_secs(60));
                log::warn!("RSS refresh temporarily unavailable, retrying in one minute");
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut feed = Feed::try_from(bytes.as_slice())?;
        self.deadline = Some(now + Duration::from_secs(feed.seconds.into()));
        let mut distinct = HashSet::new();
        feed.entries.retain(|item| {
            self.only.is_none_or(|id| id == item.id)
                && self.seen.accepts(&item.id)
                && distinct.insert(item.id)
        });
        Ok(Some(feed))
    }

    pub(crate) fn updates(
        mut self,
    ) -> impl futures::Stream<Item = Result<RssEntry, Status>> + Send {
        async_stream::try_stream! {
            if let Some(output) = &self.destination {
                let meta = tokio::fs::metadata(&output.folder).await
                    .map_err(|_| Status::invalid_argument("RSS output unavailable"))?;
                if !meta.is_dir() {
                    Err(Status::invalid_argument("RSS output must be a directory"))?;
                }
            }
            loop {
                if let Some(due) = self.deadline {
                    sleep_until(due).await;
                }
                if let Some(feed) = self.poll(Instant::now()).await
                    .map_err(|_| Status::unavailable("RSS feed unavailable or invalid"))? {
                    for entry in feed.entries {
                        yield entry.deliver(&mut self, feed.seconds).await;
                    }
                }
                if !self.watch {
                    break;
                }
            }
        }
    }
}

impl Entry {
    async fn deliver(self, subscription: &mut Subscription, refresh_seconds: u32) -> RssEntry {
        let result = match &subscription.destination {
            Some(output) => output.schedule(&subscription.client, self.link).await,
            None => Ok(vec![]),
        };
        if result.is_ok() {
            subscription.seen.acknowledge(self.id);
        }
        RssEntry {
            id: hex::encode(self.id),
            title: self.title,
            description: self.description,
            refresh_seconds,
            torrent_bytes: self.torrent_bytes,
            content_bytes: self.content_bytes,
            failed: result.is_err(),
            download_ids: result.unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests;
