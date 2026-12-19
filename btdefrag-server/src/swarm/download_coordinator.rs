// Top-level coordinator for all active downloads.
//
// Owns MultiSourceDownload instances and manages their lifecycle.

use anyhow::{Context, Result, ensure};
use log::info;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::db::own::{DownloadInput, NewTorrent, OwnDb, TorrentFileInsert};
use crate::swarm::listener::SwarmRoutes;
use crate::swarm::multi_source::{DownloadOutcome, DownloadSource, MultiSourceDownload};
use crate::torrent::v2::TorrentVersion;
use crate::torrent::{file_attributes::FileAttributes, info_dict::extract_raw_info_dict};
use crate::tracker::announce_list::AnnounceList;
use crate::tracker::http::TrackerClient;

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

    async fn parse_source(membership: SourceMembership, target_size: i64) -> Result<DownloadInput> {
        let SourceMembership {
            info_hash,
            file_index,
            torrent_path,
        } = membership;
        let bytes = tokio::fs::read(&torrent_path)
            .await
            .with_context(|| format!("read {torrent_path}"))?;
        let info_dict = extract_raw_info_dict(&bytes)?;
        ensure!(
            Sha1::digest(&info_dict)[..] == info_hash,
            "info hash mismatch for {torrent_path}"
        );
        let torrent = lava_torrent::torrent::v1::Torrent::read_from_bytes(&bytes)?;
        let tracker_tiers = AnnounceList::from_torrent(
            torrent.announce.as_deref(),
            torrent.announce_list.as_deref(),
        )
        .to_tiers();
        let files = match torrent.files {
            Some(files) => files
                .into_iter()
                .enumerate()
                .map(|(i, f)| TorrentFileInsert {
                    file_index: i as i32,
                    path: f.path.to_string_lossy().into_owned(),
                    size: f.length,
                    disk_path: String::new(),
                    is_padding: FileAttributes::from_lava_file(&f).is_padding(),
                })
                .collect(),
            None => vec![TorrentFileInsert {
                file_index: 0,
                path: torrent.name.clone(),
                size: torrent.length,
                disk_path: String::new(),
                is_padding: false,
            }],
        };
        let index = usize::try_from(file_index)?;
        let file = files.get(index).context("invalid source file index")?;
        ensure!(
            !file.is_padding && file.size == target_size,
            "source must be a non-padding file matching the target size"
        );
        let mut total_size = 0i64;
        let mut file_offset = 0;
        for f in &files {
            ensure!(f.size >= 0, "negative file size");
            if f.file_index == file_index {
                file_offset = total_size;
            }
            total_size = total_size
                .checked_add(f.size)
                .context("torrent too large")?;
        }
        let hashes = torrent
            .pieces
            .into_iter()
            .map(|p| {
                p.try_into()
                    .map_err(|_| anyhow::anyhow!("invalid piece hash"))
            })
            .collect::<Result<Vec<[u8; 20]>>>()?;
        check_pieces(torrent.piece_length, total_size, hashes.len())?;
        Ok(DownloadInput {
            info_hash,
            file_index,
            file_offset,
            torrent: Some(NewTorrent {
                name: torrent.name,
                piece_length: torrent.piece_length,
                total_size,
                tracker_tiers,
                info_dict,
                files,
                hashes,
            }),
        })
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
        let mut seen = std::collections::HashSet::new();
        for membership in memberships {
            ensure!(
                seen.insert(membership.info_hash),
                "duplicate torrent source"
            );
            inputs.push(Self::parse_source(membership, target_size).await?);
        }
        let id = self
            .db
            .create_download(target_path, target_size, &inputs)
            .await?;
        let sources = inputs
            .into_iter()
            .map(|input| {
                let t = input.torrent.expect("freshly parsed torrent");
                DownloadSource {
                    info_hash: input.info_hash,
                    piece_length: t.piece_length,
                    total_size: t.total_size,
                    file_offset_in_torrent: input.file_offset,
                    file_size: target_size,
                    tracker_url_tiers: t.tracker_tiers,
                    piece_hashes: t.hashes,
                    meta_version: TorrentVersion::V1Only,
                }
            })
            .collect();
        self.launch(id, target_path, target_size, sources);
        Ok(id)
    }

    async fn stored_source(&self, info_hash: [u8; 20], file_index: i32) -> Result<DownloadSource> {
        let torrent = self
            .db
            .get_torrent_info(&info_hash)
            .await?
            .context("unknown torrent")?;
        ensure!(
            torrent.meta_version.has_v1(),
            "download requires v1 piece hashes"
        );

        let (file_offset_in_torrent, file_size, total) =
            self.db.download_file_range(&info_hash, file_index).await?;
        ensure!(total == torrent.total_size, "inconsistent torrent layout");
        let piece_hashes = if torrent.meta_version == TorrentVersion::Hybrid {
            // Hybrid seeding stores v2 availability with placeholder SHA-1
            // values. The original v1 hashes are in the raw info dictionary.
            use serde_bencode::value::Value;
            let info = torrent
                .info_dict
                .context("missing hybrid info dictionary")?;
            ensure!(
                Sha1::digest(&info)[..] == info_hash,
                "hybrid info hash mismatch"
            );
            let Value::Dict(dict) = serde_bencode::from_bytes(&info)? else {
                anyhow::bail!("invalid info dictionary")
            };
            let Some(Value::Bytes(bytes)) = dict.get(&b"pieces"[..]) else {
                anyhow::bail!("missing hybrid v1 hashes")
            };
            let (hashes, tail) = bytes.as_chunks::<20>();
            ensure!(tail.is_empty(), "invalid hybrid v1 hashes");
            hashes.to_vec()
        } else {
            self.db
                .get_piece_hashes(&info_hash)
                .await?
                .into_iter()
                .enumerate()
                .map(|(i, (index, hash))| {
                    ensure!(index == i as i32, "missing piece hashes");
                    Ok(hash)
                })
                .collect::<Result<Vec<_>>>()?
        };
        check_pieces(torrent.piece_length, total, piece_hashes.len())?;
        Ok(DownloadSource {
            info_hash,
            piece_length: torrent.piece_length,
            total_size: torrent.total_size,
            file_offset_in_torrent,
            file_size,
            tracker_url_tiers: torrent.tracker_url_tiers,
            piece_hashes,
            meta_version: torrent.meta_version,
        })
    }

    pub async fn start_download_from_db(
        &mut self,
        info_hash: &[u8; 20],
        file_index: i32,
        target_path: &str,
    ) -> Result<i64> {
        let source = self.stored_source(*info_hash, file_index).await?;
        let input = DownloadInput {
            info_hash: *info_hash,
            file_index,
            file_offset: source.file_offset_in_torrent,
            torrent: None,
        };
        let id = self
            .db
            .create_download(target_path, source.file_size, &[input])
            .await?;
        self.launch(id, target_path, source.file_size, vec![source]);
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
                        if source.file_size == row.target_size
                            && source.file_offset_in_torrent == input.file_offset_in_torrent =>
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
                peers_connected: 0, // Would require querying swarm managers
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

fn check_pieces(length: i64, total: i64, count: usize) -> Result<()> {
    ensure!(
        length > 0
            && length <= i64::from(u32::MAX)
            && total > 0
            && count <= i32::MAX as usize
            && (total - 1) / length + 1 == count as i64,
        "invalid torrent piece layout"
    );
    Ok(())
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
        let input = DownloadCoordinator::parse_source(membership(hash, 1), 5).await?;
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

        let input = DownloadCoordinator::parse_source(membership(hash, 1), 5).await?;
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
        assert_eq!(
            (restored.file_offset_in_torrent, restored.file_size),
            (3, 5)
        );
        assert_eq!(restored.piece_hashes, hashes);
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
        assert_eq!(
            coordinator.stored_source(hash, 1).await?.piece_hashes,
            hashes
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
