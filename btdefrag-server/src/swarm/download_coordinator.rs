// Top-level coordinator for all active downloads.
//
// Owns MultiSourceDownload instances and manages their lifecycle.

use anyhow::{Context, Result, ensure};
use log::info;
#[cfg(test)]
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::bep::bep_0003::bencode::Bencoded;
use crate::bep::bep_0027::Discovery;
use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::db::own::{DownloadInput, OwnDb};
use crate::swarm::inbound::SwarmRoutes;
use crate::swarm::multi_source::{DownloadOutcome, DownloadSource, MultiSourceDownload};
use crate::torrent::Metainfo;
use crate::tracker::TrackerClient;

struct ActiveDownload {
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<bool>,
}

pub struct DownloadCoordinator {
    db: OwnDb,
    tracker_client: Arc<TrackerClient>,
    peer_id: [u8; 20],
    listen_port: u16,
    routes: SwarmRoutes,
    active_downloads: HashMap<i64, ActiveDownload>,
}

/// Info about a download for listing.
pub struct DownloadStatus {
    pub output_paths: Vec<String>,
    pub download_id: i64,
    pub target_path: String,
    pub target_size: i64,
    pub state: String,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
    pub source_count: i32,
    pub peers_connected: i32,
}

impl DownloadStatus {
    pub fn progress_pct(&self) -> f64 {
        if self.target_size <= 0 {
            return 0.0;
        }
        self.bytes_verified as f64 / self.target_size as f64 * 100.0
    }
}

/// Source membership info for starting a download.
pub struct SourceMembership {
    pub info_hash: [u8; 20],
    pub file_index: i32,
    pub torrent_path: String,
}

impl DownloadCoordinator {
    pub fn new(
        db: OwnDb,
        tracker_client: Arc<TrackerClient>,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        listen_port: u16,
    ) -> Self {
        Self {
            db,
            tracker_client,
            peer_id,
            listen_port,
            routes,
            active_downloads: HashMap::new(),
        }
    }

    async fn parse_source(
        &self,
        membership: SourceMembership,
        target_size: i64,
    ) -> Result<(DownloadInput, DownloadSource)> {
        let SourceMembership {
            info_hash,
            file_index,
            torrent_path,
        } = membership;
        let bytes = tokio::fs::read(&torrent_path)
            .await
            .with_context(|| format!("read {torrent_path}"))?;
        let meta = Metainfo::parse(&bytes)?;
        ensure!(
            meta.info_hash == info_hash,
            "info hash mismatch for {torrent_path}"
        );
        let source = DownloadSource::select(&meta, file_index)?;
        ensure!(
            source.file_length() == target_size,
            "source does not match the target size"
        );
        let discovery = Discovery::try_from(meta.info_dict_bytes.as_slice())?;
        self.routes.bootstrap(&bytes, discovery).await?;
        Ok((source.registration(file_index, Some(meta)), source))
    }

    pub async fn start_download(
        &mut self,
        target_path: &str,
        target_size: i64,
        memberships: Vec<SourceMembership>,
    ) -> Result<i64> {
        ensure!(
            target_size > 0 && !memberships.is_empty(),
            "expected positive size and at least one source"
        );
        target_size
            .checked_mul(i64::try_from(memberships.len())?)
            .context("combined download size overflow")?;
        let mut inputs = Vec::new();
        let mut sources = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for membership in memberships {
            ensure!(
                seen.insert(membership.info_hash),
                "duplicate torrent source"
            );
            let (input, source) = self.parse_source(membership, target_size).await?;
            inputs.push(input);
            sources.push(source);
        }
        let id = self
            .db
            .create_download(target_path, target_size, &inputs)
            .await?;
        self.launch(id, target_path, target_size, sources);
        Ok(id)
    }

    async fn stored_source(&self, info_hash: [u8; 20], file_index: i32) -> Result<DownloadSource> {
        let torrent = self
            .db
            .get_torrent_info(&info_hash)
            .await?
            .context("unknown torrent")?;
        let (offset, size, total) = self.db.download_file_range(&info_hash, file_index).await?;
        ensure!(total == torrent.total_size, "inconsistent torrent layout");
        if torrent.meta_version == TorrentVersion::V1Only
            && let Some(info) = torrent.info_dict.as_deref()
        {
            let restored = Metainfo::restore(info, vec![], torrent.tracker_url_tiers)?;
            ensure!(
                restored.info_hash == info_hash
                    && restored.version() == TorrentVersion::V1Only
                    && restored.total_size() == total
                    && restored.piece_length == torrent.piece_length,
                "persisted v1 metainfo mismatch"
            );
            let source = DownloadSource::select(&restored, file_index)?;
            ensure!(
                source.matches_layout(size, offset),
                "stored v1 layout mismatch"
            );
            return Ok(source);
        }
        if torrent.meta_version.has_v2() {
            let info = torrent
                .info_dict
                .as_deref()
                .context("missing v2 info dictionary")?;
            if Bencoded::new(info)
                .dictionary_value(b"meta version")?
                .is_some()
            {
                // Re-validate the original dictionary and all referenced layer
                // hashes just as on import. Never trust v2 placeholder SHA-1s.
                let rows = self.db.get_all_piece_layers(&info_hash).await?;
                let restored = Metainfo::restore(info, rows, torrent.tracker_url_tiers)?;
                ensure!(
                    restored.info_hash == info_hash
                        && restored.version() == torrent.meta_version
                        && restored.total_size() == total
                        && restored.piece_length == torrent.piece_length
                        && restored.v2().map(|v| v.identity_bytes())
                            == torrent.info_hash_v2.as_deref(),
                    "persisted v2 metainfo mismatch"
                );
                let source = DownloadSource::select(&restored, file_index)?;
                ensure!(source.file_length() == size, "stored file size mismatch");
                return Ok(source);
            }
            ensure!(
                torrent.meta_version == TorrentVersion::Hybrid,
                "missing v2 tree"
            );
        }
        let hashes = self
            .db
            .wire_hashes(
                &info_hash,
                torrent.meta_version,
                torrent.info_dict.as_deref(),
            )
            .await?
            .for_download(torrent.piece_length, total)?;
        DownloadSource::legacy(info_hash, torrent, offset, size, hashes)
    }

    pub async fn start_download_from_db(
        &mut self,
        info_hash: &[u8; 20],
        file_index: i32,
        target_path: &str,
    ) -> Result<i64> {
        let source = self.stored_source(*info_hash, file_index).await?;
        let input = source.registration(file_index, None);
        let id = self
            .db
            .create_download(target_path, source.file_length(), &[input])
            .await?;
        self.launch(id, target_path, source.file_length(), vec![source]);
        Ok(id)
    }

    pub async fn resume_downloads(&mut self) -> Result<usize> {
        let mut resumed = 0;
        for row in self.db.get_active_downloads().await? {
            if row.state != "downloading" || self.active_downloads.contains_key(&row.id) {
                continue;
            }
            let mut sources = Vec::new();
            let inputs = self.db.get_download_sources(row.id).await?;
            let expected = inputs.len();
            for input in inputs {
                let Ok(hash) = input.info_hash.try_into() else {
                    continue;
                };
                match self.stored_source(hash, input.file_index).await {
                    Ok(source)
                        if source.matches_layout(row.target_size, input.file_offset_in_torrent) =>
                    {
                        sources.push(source)
                    }
                    other => log::warn!(
                        "download {}: inconsistent source {} ({:?})",
                        row.id,
                        hex::encode(hash),
                        other.err()
                    ),
                }
            }
            // Never silently promote a different version to the primary path.
            if sources.is_empty() || sources.len() != expected {
                self.db.update_download_state(row.id, "failed").await?;
                continue;
            }
            self.launch(row.id, &row.target_path, row.target_size, sources);
            resumed += 1;
        }
        Ok(resumed)
    }

    fn launch(&mut self, id: i64, path: &str, size: i64, sources: Vec<DownloadSource>) {
        self.active_downloads
            .retain(|_, active| !active.task.is_finished());
        let cancel = CancellationToken::new();
        let download = MultiSourceDownload::new(
            id,
            PathBuf::from(path),
            size,
            self.db.clone(),
            cancel.clone(),
            sources,
            self.tracker_client.clone(),
            self.routes.clone(),
            self.peer_id,
            self.listen_port,
        );
        let db = self.db.clone();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            let result = download.run().await;
            stop.cancel();
            if let Err(ref error) = result {
                log::error!("download {id} failed: {error:#}");
                if let Err(e) = db.update_download_state(id, "failed").await {
                    log::error!("download {id}: {e:#}");
                }
            }
            matches!(result, Ok(DownloadOutcome::Cancelled))
        });
        self.active_downloads
            .insert(id, ActiveDownload { cancel, task });
        info!("started download {id} -> {path}");
    }

    /// List all downloads with status.
    pub async fn list_downloads(&self) -> Result<Vec<DownloadStatus>> {
        let rows = self.db.get_active_downloads().await?;
        let mut result = Vec::new();

        for row in rows {
            let sources = self.db.get_download_sources(row.id).await?;
            let mut output_paths = Vec::new();
            for path in sources
                .iter()
                .filter_map(|source| source.output_path.as_ref())
            {
                if !output_paths.contains(path) {
                    output_paths.push(path.clone());
                }
            }
            result.push(DownloadStatus {
                output_paths,
                download_id: row.id,
                target_path: row.target_path,
                target_size: row
                    .target_size
                    .checked_mul(sources.len().max(1) as i64)
                    .context("combined download size overflow")?,
                state: row.state,
                bytes_downloaded: row.bytes_downloaded,
                bytes_verified: row.bytes_verified,
                source_count: sources.len() as i32,
                peers_connected: 0, // Would require querying swarms
            });
        }

        Ok(result)
    }

    /// Cancel an active download.
    pub async fn cancel_download(&mut self, download_id: i64) -> Result<bool> {
        if let Some(active) = self.active_downloads.remove(&download_id)
            && !active.task.is_finished()
        {
            active.cancel.cancel();
            return Ok(active.task.await?);
        }
        self.db.cancel_resumable_download(download_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fresh_download_is_atomic_and_restorable_without_torrent_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("two.torrent");
        let target = dir.path().join("download.bin");
        let target = target.to_str().unwrap();
        let hashes: [[u8; 20]; 2] = [Sha1::digest(b"abcd").into(), Sha1::digest(b"efgh").into()];
        let info=[&b"d5:filesld6:lengthi3e4:pathl1:aeed6:lengthi5e4:pathl1:beee4:name3:set12:piece lengthi4e6:pieces40:"[..],&hashes[0],&hashes[1],b"e"].concat();
        let hash: [u8; 20] = Sha1::digest(&info).into();
        std::fs::write(&path, [&b"d4:info"[..], &info, b"e"].concat())?;
        let membership = |info_hash, file_index| SourceMembership {
            info_hash,
            file_index,
            torrent_path: path.to_string_lossy().into_owned(),
        };
        let db = OwnDb::connect_in_memory().await?;
        let mut coordinator = DownloadCoordinator::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0; 20],
            6881,
        );
        for (h, i, size) in [(hash, 2, 5), (hash, 1, 6), ([0; 20], 1, 5)] {
            assert!(
                coordinator
                    .start_download(target, size, vec![membership(h, i)])
                    .await
                    .is_err()
            );
        }
        let (input, _) = coordinator.parse_source(membership(hash, 1), 5).await?;
        let invalid = DownloadInput {
            info_hash: [0; 20],
            file_index: 0,
            file_offset: 0,
            torrent: None,
        };
        assert!(
            db.create_download(target, 5, &[input, invalid])
                .await
                .is_err()
        );
        assert!(db.get_active_downloads().await?.is_empty());
        assert!(db.get_torrent_info(&hash).await?.is_none());

        let (input, _) = coordinator.parse_source(membership(hash, 1), 5).await?;
        let paused = db
            .create_download(target, 5, std::slice::from_ref(&input))
            .await?;
        assert!(coordinator.cancel_download(paused).await?);
        assert!(!coordinator.cancel_download(paused).await?);
        assert_eq!(coordinator.resume_downloads().await?, 0);
        let id = db.create_download(target, 5, &[input]).await?;
        let unrelated = db.upsert_managed_file(&[9; 32], 5).await?;
        db.upsert_file_location(unrelated, "/unrelated.bin", 41, 7)
            .await?;
        assert!(db.get_inactive_torrents().await?.is_empty());
        assert!(db.find_unresolved_torrent_files().await?.is_empty());
        assert_eq!(db.reconcile_memberships_by_disk_path().await?, 0);
        std::fs::remove_file(path)?;
        let restored = coordinator.stored_source(hash, 1).await?;
        let file_id = db.upsert_managed_file(&[42; 32], 5).await?;
        db.set_download_output(id, &hash, target, file_id).await?;
        // Bytes 3..8 cover the whole second piece but only one byte of the first.
        assert_eq!(db.get_have_piece_indices(&hash).await?, vec![1]);
        assert!(
            restored.matches_layout(5, 3)
                && restored.verifies(1, b"efgh")
                && !restored.verifies(1, b"eFgh")
        );
        db.upsert_torrent(
            &hash,
            "set",
            4,
            8,
            &[],
            &[0; 20],
            6881,
            Some(&info),
            Some(&[0; 32]),
            TorrentVersion::Hybrid,
        )
        .await?;
        assert!(
            coordinator
                .stored_source(hash, 1)
                .await?
                .verifies(0, b"abcd")
        );
        assert_eq!(coordinator.resume_downloads().await?, 1);
        assert_eq!(coordinator.resume_downloads().await?, 0);
        assert!(coordinator.cancel_download(id).await?);
        assert!(!coordinator.cancel_download(id).await?);
        assert!(
            db.get_active_downloads()
                .await?
                .iter()
                .all(|row| row.state == "cancelled")
        );
        assert_eq!(db.get_inactive_torrents().await?.len(), 1);
        Ok(())
    }
}

#[cfg(test)]
mod v2;
