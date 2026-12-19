//! A feed selects a sequence of torrents, each with a separate output
//! directory. The normal file selection still skips padding and symlinks.
use super::{DownloadCoordinator, FileSelection, MagnetDownload, Metainfo};
use anyhow::{Result, ensure};
use std::{io::ErrorKind, path::Path};
use tokio::fs;

impl MagnetDownload {
    pub(crate) fn from_metainfo(meta: Metainfo) -> Self {
        Self {
            selection: FileSelection::default(),
            meta,
            peers: None,
        }
    }

    pub(crate) fn public(self) -> Result<Self> {
        let discovery =
            crate::bep::bep_0027::Discovery::try_from(self.meta.info_dict_bytes.as_slice())?;
        ensure!(
            discovery.allows_exchange(),
            "private torrent requires explicit selection"
        );
        Ok(self)
    }
    /// Never trust the RSS title or the torrent's suggested output directory.
    /// Use the full digest for v2, including hybrids.
    pub(crate) async fn start_in(
        self,
        coordinator: &mut DownloadCoordinator,
        directory: &Path,
    ) -> Result<Vec<i64>> {
        self.admit_in(coordinator, directory, super::Admission::Direct)
            .await
    }

    pub(crate) async fn admit_in(
        self,
        coordinator: &mut DownloadCoordinator,
        directory: &Path,
        admission: super::Admission<'_>,
    ) -> Result<Vec<i64>> {
        let parent = fs::canonicalize(directory).await?;
        ensure!(parent.is_dir(), "feed output must be a directory");
        let digest = self
            .meta
            .v2()
            .map_or(self.meta.info_hash.as_slice(), |v| v.identity_bytes());
        let child = parent.join(hex::encode(digest));
        match fs::create_dir(&child).await {
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            other => other?,
        }
        ensure!(
            fs::symlink_metadata(&child).await?.is_dir()
                && fs::canonicalize(&child).await? == child,
            "unsafe feed output directory"
        );
        self.start_checked(coordinator, &child, admission).await
    }
}
