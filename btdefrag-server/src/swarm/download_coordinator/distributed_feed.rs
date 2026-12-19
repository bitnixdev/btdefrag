//! BEP 49 traversal is opt-in and bounded. Authenticate a BEP 46 HEAD
//! before resolving peer metadata and keep its key across older revisions.
//! An item is opaque data. It is never automatically opened as a torrent.
use super::{DownloadCoordinator, MagnetDownload, Metainfo, SourceResolver};
use crate::bep::{
    bep_0027::Discovery,
    bep_0036::FeedContacts,
    bep_0046::{Revision, UpdateNetwork, UpdateSource},
    bep_0049::{Edition, Hop},
};
use anyhow::{Context, Result, ensure};
use btdefrag_proto::btdefrag::{
    DistributedFeedRequest, DistributedFeedResponse, distributed_feed_request::Reference,
};
use std::{collections::HashSet, path::PathBuf};

pub(crate) struct FeedSelection {
    edition: Edition,
    transfer: Option<(MagnetDownload, PathBuf)>,
    origin: Option<(UpdateSource, Revision)>,
}

impl SourceResolver {
    pub(crate) async fn prepare_feed(
        &self,
        request: DistributedFeedRequest,
        dht: Option<&impl UpdateNetwork>,
    ) -> Result<FeedSelection> {
        ensure!(
            request.previous.saturating_add(request.archives) <= 32,
            "choose at most 32 feed links per request"
        );
        let mut origin = None;
        let mut bootstrap = None;
        let mut files = match request.reference.context("missing feed source")? {
            Reference::TorrentPath(path) => {
                ensure!(
                    tokio::fs::metadata(&path).await?.is_file(),
                    "expected a regular feed file"
                );
                let bytes = tokio::fs::read(path).await?;
                let meta = Metainfo::parse(&bytes)?;
                if request.previous == 0 && request.archives == 0 {
                    bootstrap = Some(bytes);
                }
                MagnetDownload::from_metainfo(meta)
            }
            Reference::Magnet(uri) if UpdateSource::recognizes(&uri) => {
                let source = UpdateSource::try_from(uri.as_str())?;
                let revision = source
                    .latest(dht.context("BEP 46 requires DHT")?, &self.db)
                    .await?
                    .context("no signed update for feed")?;
                let files = self.select_magnet(&revision.magnet()).await?.public()?;
                origin = Some((source, revision));
                files
            }
            Reference::Magnet(uri) => self.select(&uri).await?,
        };
        let mut feed = Edition::try_from(&files.meta)?;
        let contacts = if request.output_directory.is_some() {
            FeedContacts::TrustedNames
        } else {
            FeedContacts::PublicIps
        };
        let mut visited = HashSet::from([files.meta.info_hash]);
        let revisions = (0..request.previous).map(|_| Hop::Previous);
        let archives = (0..request.archives).map(|_| Hop::Archive);
        for hop in revisions.chain(archives) {
            let link = feed.follow(hop, contacts)?;
            ensure!(!visited.contains(&link.wire_hash()), "cyclic BEP 49 link");
            files = self.select_magnet(&link).await?.public()?;
            ensure!(visited.insert(files.meta.info_hash), "cyclic BEP 49 link");
            feed = Edition::try_from(&files.meta)?;
            feed.reached(hop)?;
        }
        let edition = feed.select(&files.selection, &request.file_indices)?;
        let transfer = if let Some(directory) = request.output_directory
            && let Some(selection) = edition.downloads()?
        {
            if let Some(bytes) = bootstrap {
                let scope = Discovery::try_from(files.meta.info_dict_bytes.as_slice())?;
                self.routes.bootstrap(&bytes, scope).await?;
            }
            Some((
                MagnetDownload { selection, ..files },
                PathBuf::from(directory),
            ))
        } else {
            None
        };
        Ok(FeedSelection {
            edition,
            transfer,
            origin,
        })
    }
}

impl FeedSelection {
    /// The caller holds the coordinator lock only around final validation
    /// and admission, never across DHT lookups or metadata requests.
    pub(crate) async fn apply(
        self,
        downloads: &mut DownloadCoordinator,
    ) -> Result<DistributedFeedResponse> {
        let admission = if let Some((source, revision)) = &self.origin {
            source.require_current(&downloads.db, revision).await?;
            revision.into()
        } else {
            crate::db::own::Admission::Direct
        };
        let download_ids = match self.transfer {
            Some((files, directory)) => files.admit_in(downloads, &directory, admission).await?,
            None => Vec::new(),
        };
        Ok(self
            .edition
            .report(self.origin.as_ref().map(|(source, _)| source), download_ids))
    }
}

#[cfg(test)]
mod tests;
