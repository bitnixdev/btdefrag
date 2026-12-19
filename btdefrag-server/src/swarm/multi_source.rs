// Cross-swarm piece scheduler - the core differentiator.
//
// For a target file, joins all torrent swarms simultaneously and downloads
// pieces from whichever swarm has availability. Handles piece-length
// mismatches between different torrents via file-relative byte ranges.

use anyhow::{Context, Result};
use log::{info, warn};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;

use crate::db::own::OwnDb;
use crate::storage::piece_writer::PieceWriter;
use crate::swarm::leeching_manager::{
    LeechingSwarmManager, SwarmCommand, SwarmEvent, VerifiedPieces,
};
use crate::swarm::listener::SwarmRoutes;
use crate::swarm::piece_assembler::PieceAssembler;
use crate::torrent::piece_map::file_byte_range_to_pieces;
use crate::tracker::announce_list::AnnounceList;
use crate::tracker::http::TrackerClient;

const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

/// Describes a torrent source for a file download.
#[derive(Debug, Clone)]
pub struct DownloadSource {
    pub info_hash: [u8; 20],
    pub piece_length: i64,
    pub total_size: i64,
    pub file_offset_in_torrent: i64,
    pub file_size: i64,
    pub tracker_url_tiers: Vec<Vec<String>>,
    pub piece_hashes: Vec<[u8; 20]>,
    pub meta_version: crate::torrent::v2::TorrentVersion,
}

/// Key for a piece from a specific source.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SourcePieceKey {
    info_hash: [u8; 20],
    piece_index: u32,
}

pub enum DownloadOutcome {
    Complete,
    Cancelled,
}

struct Outputs {
    writers: Vec<PieceWriter>,
    file_ids: Vec<Option<i64>>,
    versions: HashMap<[u8; 32], (String, i64)>,
}

pub struct MultiSourceDownload {
    download_id: i64,
    target_path: PathBuf,
    target_size: i64,
    db: OwnDb,
    cancel: CancellationToken,
    sources: Vec<DownloadSource>,
    swarm_event_rx: mpsc::Receiver<SwarmEvent>,
    swarm_command_txs: HashMap<[u8; 20], mpsc::Sender<SwarmCommand>>,
    verified: HashMap<[u8; 20], VerifiedPieces>,
    // Scheduling state
    assemblers: HashMap<SourcePieceKey, PieceAssembler>,
    bytes_downloaded: i64,
}

impl DownloadSource {
    fn pieces(&self) -> std::ops::RangeInclusive<u32> {
        file_byte_range_to_pieces(
            self.piece_length,
            self.file_offset_in_torrent,
            self.file_size,
        )
    }
    fn piece_size(&self, index: u32) -> u32 {
        (self.total_size - i64::from(index) * self.piece_length).min(self.piece_length) as u32
    }
    /// File-relative extent and starting byte in the full piece.
    fn file_slice(&self, index: u32) -> (std::ops::Range<u64>, usize) {
        let start = i64::from(index) * self.piece_length;
        let from = start.max(self.file_offset_in_torrent);
        let to = (start + i64::from(self.piece_size(index)))
            .min(self.file_offset_in_torrent + self.file_size);
        (
            (from - self.file_offset_in_torrent) as u64..(to - self.file_offset_in_torrent) as u64,
            (from - start) as usize,
        )
    }

    fn intersecting(&self, range: &std::ops::Range<u64>) -> std::ops::RangeInclusive<u32> {
        file_byte_range_to_pieces(
            self.piece_length,
            self.file_offset_in_torrent + range.start as i64,
            (range.end - range.start) as i64,
        )
    }

    async fn write_piece(&self, index: u32, data: &[u8], writer: &mut PieceWriter) -> Result<()> {
        let (range, offset) = self.file_slice(index);
        writer
            .write(
                range.start,
                &data[offset..offset + (range.end - range.start) as usize],
            )
            .await
    }
}

async fn request_piece(tx: &mpsc::Sender<SwarmCommand>, piece_index: u32, size: u32) -> Result<()> {
    for (offset, length) in PieceAssembler::requests(size) {
        tx.send(SwarmCommand::RequestBlock {
            piece_index,
            offset,
            length,
        })
        .await?;
    }
    Ok(())
}

impl MultiSourceDownload {
    /// Create a new multi-source download and spawn leeching swarm managers.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        download_id: i64,
        target_path: PathBuf,
        target_size: i64,
        db: OwnDb,
        cancel: CancellationToken,
        sources: Vec<DownloadSource>,
        tracker_client: Arc<TrackerClient>,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        listen_port: u16,
    ) -> Self {
        let (swarm_event_tx, swarm_event_rx) = mpsc::channel(512);
        let mut swarm_command_txs = HashMap::new();
        let mut assemblers = HashMap::new();
        let mut verified = HashMap::new();

        for source in &sources {
            let (cmd_tx, cmd_rx) = mpsc::channel(256);
            swarm_command_txs.insert(source.info_hash, cmd_tx);

            // Compute which pieces of this torrent overlap with our target file
            for piece_idx in source.pieces() {
                let key = SourcePieceKey {
                    info_hash: source.info_hash,
                    piece_index: piece_idx,
                };
                assemblers.insert(key, PieceAssembler::new(source.piece_size(piece_idx)));
            }

            // Spawn incoming peer channel
            let (incoming_tx, incoming_rx) = mpsc::channel(64);

            // Register route for incoming connections
            let routes_clone = routes.clone();
            let info_hash = source.info_hash;

            let piece_count = source.piece_hashes.len() as u32;
            let left = source.total_size as u64;

            let manager = LeechingSwarmManager::new(
                source.info_hash,
                peer_id,
                tracker_client.clone(),
                AnnounceList::from_tiers(source.tracker_url_tiers.clone()),
                db.clone(),
                listen_port,
                cancel.clone(),
                incoming_rx,
                piece_count,
                left,
                swarm_event_tx.clone(),
                cmd_rx,
                source.meta_version,
            );

            verified.insert(info_hash, manager.verified.clone());
            tokio::spawn(async move {
                routes_clone
                    .write()
                    .await
                    .entry(info_hash)
                    .or_insert_with(|| incoming_tx.clone());
                manager.run().await;
                let mut routes = routes_clone.write().await;
                if routes
                    .get(&info_hash)
                    .is_some_and(|tx| tx.same_channel(&incoming_tx))
                {
                    routes.remove(&info_hash);
                }
            });
        }

        Self {
            download_id,
            target_path,
            target_size,
            db,
            cancel,
            sources,
            swarm_event_rx,
            swarm_command_txs,
            assemblers,
            verified,
            bytes_downloaded: 0,
        }
    }

    /// Run the multi-source download loop.
    pub async fn run(mut self) -> Result<DownloadOutcome> {
        info!(
            "starting multi-source download {} -> {:?} ({} bytes, {} sources)",
            self.download_id,
            self.target_path,
            self.target_size,
            self.sources.len()
        );

        let mut outputs = self.open_outputs().await?;
        if self.publish_ready(&mut outputs).await? {
            return Ok(DownloadOutcome::Complete);
        }
        let mut progress_timer = interval(PROGRESS_INTERVAL);
        // Feed each swarm independently so a full request queue can't prevent
        // the receiver from draining completed blocks or accepting cancellation.
        for (position, source) in self.sources.iter().enumerate() {
            let tx = self.swarm_command_txs[&source.info_hash].clone();
            // Stagger starting positions so swarms tend to fill different ranges.
            let pieces = source.pieces();
            let first = *pieces.start();
            let last = *pieces.end();
            let split = first
                + ((u64::from(last - first + 1) * position as u64) / self.sources.len() as u64)
                    as u32;
            let verified = self.verified[&source.info_hash].clone();
            let length = source.piece_length;
            let total = source.total_size;
            tokio::spawn(async move {
                for piece in (split..=last).chain(first..split) {
                    if verified.contains(piece) {
                        continue;
                    }
                    let size = (total - i64::from(piece) * length).min(length) as u32;
                    if request_piece(&tx, piece, size).await.is_err() {
                        break;
                    }
                }
            });
        }
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    self.db.update_download_state(self.download_id, "cancelled").await?;
                    return Ok(DownloadOutcome::Cancelled);
                }
                event = self.swarm_event_rx.recv() => {
                    self.handle_event(event.context("all swarms stopped")?, &mut outputs.writers).await?;
                    if self.publish_ready(&mut outputs).await? {
                        return Ok(DownloadOutcome::Complete);
                    }
                }
                _ = progress_timer.tick() => {
                    self.record_progress(&outputs.writers).await?;
                }
            }
        }
    }

    async fn record_progress(&self, writers: &[PieceWriter]) -> Result<()> {
        let verified = writers
            .iter()
            .map(|writer| writer.bytes_verified as i64)
            .sum();
        self.db
            .update_download_progress(self.download_id, self.bytes_downloaded, verified)
            .await
    }

    async fn handle_event(&mut self, event: SwarmEvent, writers: &mut [PieceWriter]) -> Result<()> {
        let SwarmEvent::BlockReceived {
            info_hash,
            piece_index,
            offset,
            data,
        } = event
        else {
            return Ok(());
        };
        let key = SourcePieceKey {
            info_hash,
            piece_index,
        };
        let Some(assembler) = self.assemblers.get_mut(&key) else {
            return Ok(());
        };
        self.bytes_downloaded += data.len() as i64;
        if !assembler.add_block(offset, data) {
            return Ok(());
        }
        let origin = self
            .sources
            .iter()
            .position(|s| s.info_hash == info_hash)
            .context("missing source")?;
        let source = &self.sources[origin];
        let assembler = self.assemblers.remove(&key).context("missing assembler")?;
        let Some(piece) = assembler.finish(&source.piece_hashes[piece_index as usize]) else {
            warn!(
                "download {}: retrying piece {piece_index} after hash mismatch",
                self.download_id
            );
            let size = source.piece_size(piece_index);
            self.assemblers.insert(key, PieceAssembler::new(size));
            let tx = self.swarm_command_txs[&info_hash].clone();
            tokio::spawn(async move {
                let _ = request_piece(&tx, piece_index, size).await;
            });
            return Ok(());
        };
        // The target may contain only a fragment of this torrent
        // piece. Never advertise it as a complete seed piece.
        source
            .write_piece(piece_index, &piece, &mut writers[origin])
            .await?;
        self.verified[&info_hash].mark(piece_index);
        self.share_verified(origin, piece_index, writers).await
    }

    /// Each version tracks its verified ranges. A newly completed
    /// piece can unlock a larger piece in another layout, and vice versa.
    async fn share_verified(
        &mut self,
        origin: usize,
        index: u32,
        writers: &mut [PieceWriter],
    ) -> Result<()> {
        let mut ready = VecDeque::from([(origin, index)]);
        while let Some((donor, index)) = ready.pop_front() {
            let source = &self.sources[donor];
            let (changed, offset) = source.file_slice(index);
            for (dest, target) in self.sources.iter().enumerate() {
                if dest == donor {
                    continue;
                }
                let verified = &self.verified[&target.info_hash];
                for piece in target.intersecting(&changed) {
                    if verified.contains(piece) {
                        continue;
                    }
                    let (range, begin) = target.file_slice(piece);
                    if !writers[donor].covers(range.clone()) {
                        continue;
                    }
                    let expected = target.piece_hashes[piece as usize];
                    // A piece spanning a neighboring file can only reuse an
                    // identical full piece with the same target slice.
                    let same_extent = range == changed
                        && begin == offset
                        && target.piece_size(piece) == source.piece_size(index);
                    if same_extent {
                        if expected != source.piece_hashes[index as usize] {
                            continue;
                        }
                    } else if range.end - range.start != u64::from(target.piece_size(piece)) {
                        continue;
                    }
                    let data = writers[donor].read(range.clone()).await?;
                    if !same_extent && Sha1::digest(&data)[..] != expected {
                        continue;
                    }
                    writers[dest].write(range.start, &data).await?;
                    verified.mark(piece);
                    self.assemblers.remove(&SourcePieceKey {
                        info_hash: target.info_hash,
                        piece_index: piece,
                    });
                    ready.push_back((dest, piece));
                }
            }
        }
        Ok(())
    }

    async fn open_outputs(&mut self) -> Result<Outputs> {
        let rows = self.db.get_download_sources(self.download_id).await?;
        let mut outputs = Outputs {
            writers: Vec::new(),
            file_ids: vec![None; self.sources.len()],
            versions: HashMap::new(),
        };
        let size = self.target_size as u64;
        for (i, source) in self.sources.iter().enumerate() {
            if let Some(row) = rows.iter().find(|r| r.info_hash == source.info_hash)
                && let (Some(path), Some(hash), Some(id)) =
                    (&row.output_path, &row.output_digest, row.file_id)
            {
                let digest = hash
                    .as_slice()
                    .try_into()
                    .context("invalid registered digest")?;
                if let Some(writer) = PieceWriter::restore(path.as_ref(), size, digest).await? {
                    outputs.file_ids[i] = Some(id);
                    outputs.versions.insert(digest, (path.clone(), id));
                    outputs.writers.push(writer);
                    for piece_index in source.pieces() {
                        self.verified[&source.info_hash].mark(piece_index);
                        self.assemblers.remove(&SourcePieceKey {
                            info_hash: source.info_hash,
                            piece_index,
                        });
                    }
                    continue;
                }
            }
            outputs
                .writers
                .push(PieceWriter::temporary(&self.target_path, size).await?);
        }
        for (i, id) in outputs.file_ids.iter().enumerate() {
            if id.is_some() {
                for index in self.sources[i].pieces() {
                    self.share_verified(i, index, &mut outputs.writers).await?;
                }
            }
        }
        Ok(outputs)
    }

    /// Publish each verified version independently. A missing piece in one
    /// swarm must not delay other outputs or hide them on cancellation.
    async fn publish_ready(&self, outputs: &mut Outputs) -> Result<bool> {
        use std::os::unix::fs::MetadataExt;
        let mut published = false;
        for (i, (source, writer)) in self.sources.iter().zip(&mut outputs.writers).enumerate() {
            if outputs.file_ids[i].is_some() || writer.bytes_verified != self.target_size as u64 {
                continue;
            }
            let digest = writer.digest().await?;
            let existing = outputs.versions.get(&digest);
            let (path, file_id) = if i != 0
                && let Some(existing) = existing
            {
                existing.clone()
            } else {
                let mut path = self.target_path.clone();
                if i > 0 {
                    path.as_mut_os_string()
                        .push(format!(".{}", hex::encode(source.info_hash)));
                }
                // A sibling can finish before an identical primary version.
                // Keep its published name and give the primary its requested name.
                if let Some((prior, _)) = existing {
                    let previous =
                        PieceWriter::restore(prior.as_ref(), self.target_size as u64, digest)
                            .await?;
                    if previous.is_none() {
                        writer.publish(&path, &digest).await?;
                    } else {
                        match tokio::fs::hard_link(prior, &path).await {
                            Ok(()) => (),
                            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                                writer.publish(&path, &digest).await?
                            }
                            Err(e) => return Err(e.into()),
                        }
                    }
                } else {
                    writer.publish(&path, &digest).await?;
                }
                let meta = tokio::fs::metadata(&path).await?;
                let path = path
                    .into_os_string()
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("non-UTF-8 output path"))?;
                let file_id = self
                    .db
                    .upsert_managed_file(&digest, self.target_size)
                    .await?;
                self.db
                    .upsert_file_location(file_id, &path, meta.ino() as i64, meta.dev() as i64)
                    .await?;
                outputs.versions.insert(digest, (path.clone(), file_id));
                (path, file_id)
            };
            self.db
                .set_download_output(self.download_id, &source.info_hash, &path, file_id)
                .await?;
            outputs.file_ids[i] = Some(file_id);
            published = true;
            info!("download {} published {}", self.download_id, path);
        }
        let complete = outputs.file_ids.iter().all(Option::is_some);
        if published || complete {
            self.record_progress(&outputs.writers).await?;
        }
        if complete {
            self.db
                .complete_download(
                    self.download_id,
                    outputs.file_ids[0].context("missing primary source")?,
                )
                .await?;
        }
        Ok(complete)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::Sha1;

    #[tokio::test]
    async fn different_piece_boundaries_verify_only_the_target_bytes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("payload");
        let mut writers = vec![
            PieceWriter::open(&path, 8).await?,
            PieceWriter::temporary(&path, 8).await?,
        ];
        let source = |id: u8, bytes: &[u8], offset, length: usize| DownloadSource {
            info_hash: [id; 20],
            piece_length: length as i64,
            total_size: bytes.len() as i64,
            file_offset_in_torrent: offset,
            file_size: 8,
            tracker_url_tiers: vec![],
            piece_hashes: bytes
                .chunks(length)
                .map(|chunk| Sha1::digest(chunk).into())
                .collect(),
            meta_version: crate::torrent::v2::TorrentVersion::V1Only,
        };
        let sources = vec![
            source(1, b"xxabcdefghyy", 2, 4),
            source(2, b"abcdefgh", 0, 4),
        ];
        let cancel = CancellationToken::new();
        let mut download = MultiSourceDownload::new(
            1,
            path.clone(),
            8,
            OwnDb::connect_in_memory().await?,
            cancel.clone(),
            sources,
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0; 20],
            6881,
        );
        for (id, piece_index, data, count) in [
            (1, 0, b"xxab", 2),
            (1, 0, b"xxab", 2),
            (2, 0, b"abcd", 2),
            (1, 1, b"zzzz", 2),
            (1, 1, b"cdef", 6),
            (1, 2, b"ghyy", 8),
        ] {
            download
                .handle_event(
                    SwarmEvent::BlockReceived {
                        info_hash: [id; 20],
                        piece_index,
                        offset: 0,
                        data: data.to_vec(),
                    },
                    &mut writers,
                )
                .await?;
            assert_eq!(writers[0].bytes_verified, count);
        }
        assert_eq!(writers[1].read(0..8).await?, b"abcdefgh");
        cancel.cancel();
        assert_eq!(std::fs::read(path)?, b"abcdefgh");
        Ok(())
    }

    #[tokio::test]
    async fn three_swarms_share_verified_bytes_and_publish_two_versions() -> Result<()> {
        use crate::db::own::{DownloadInput, NewTorrent, TorrentFileInsert};
        use crate::torrent::v2::TorrentVersion;
        let dir = tempfile::tempdir()?;
        let primary = dir.path().join("image.iso");
        let db = OwnDb::connect_in_memory().await?;
        let mut sources = Vec::new();
        let mut inputs = Vec::new();
        for (id, bytes, length) in [
            (3, b"abcdefgh", 4usize),
            (2, b"abcdWXYZ", 4),
            (1, b"abcdefgh", 8),
        ] {
            let hashes: Vec<[u8; 20]> = bytes
                .chunks(length)
                .map(|piece| Sha1::digest(piece).into())
                .collect();
            sources.push(DownloadSource {
                info_hash: [id; 20],
                piece_length: length as i64,
                total_size: 8,
                file_offset_in_torrent: 0,
                file_size: 8,
                tracker_url_tiers: vec![],
                piece_hashes: hashes.clone(),
                meta_version: TorrentVersion::V1Only,
            });
            inputs.push(DownloadInput {
                info_hash: [id; 20],
                file_index: 0,
                file_offset: 0,
                torrent: Some(NewTorrent {
                    name: "image.iso".into(),
                    piece_length: length as i64,
                    total_size: 8,
                    tracker_tiers: vec![],
                    info_dict: vec![],
                    files: vec![TorrentFileInsert {
                        file_index: 0,
                        path: "image.iso".into(),
                        size: 8,
                        disk_path: String::new(),
                        is_padding: false,
                    }],
                    hashes,
                }),
            });
        }
        let id = db
            .create_download(primary.to_str().unwrap(), 8, &inputs)
            .await?;
        let cancel = CancellationToken::new();
        let mut download = MultiSourceDownload::new(
            id,
            primary.clone(),
            8,
            db.clone(),
            cancel.clone(),
            sources,
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0; 20],
            6881,
        );
        // Source 1 has no peers. Its larger piece must be assembled from
        // the correct version even though the other version finishes first.
        let (tx, rx) = mpsc::channel(4);
        download.swarm_event_rx = rx;
        let task = tokio::spawn(download.run());
        for (source, index, data) in [(2, 1, b"WXYZ"), (2, 0, b"abcd")] {
            tx.send(SwarmEvent::BlockReceived {
                info_hash: [source; 20],
                piece_index: index,
                offset: 0,
                data: data.to_vec(),
            })
            .await?;
        }
        let alternate = dir
            .path()
            .join(format!("image.iso.{}", hex::encode([2; 20])));
        // Wait for publication while deliberately withholding the last
        // primary piece. No primary bytes may be exposed yet.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if db.get_download_sources(id).await?[1].output_path.is_some() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        assert_eq!(std::fs::read(&alternate)?, b"abcdWXYZ");
        assert!(!primary.exists());
        assert_eq!(db.get_active_downloads().await?[0].state, "downloading");
        tx.send(SwarmEvent::BlockReceived {
            info_hash: [3; 20],
            piece_index: 1,
            offset: 0,
            data: b"efgh".to_vec(),
        })
        .await?;
        drop(tx);
        assert!(matches!(task.await??, DownloadOutcome::Complete));
        cancel.cancel();
        assert_eq!(std::fs::read(&primary)?, b"abcdefgh");
        assert_eq!(std::fs::read(&alternate)?, b"abcdWXYZ");
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 2);
        let rows = db.get_download_sources(id).await?;
        for (row, path) in rows.iter().zip([&primary, &alternate, &primary]) {
            assert_eq!(row.output_path.as_deref(), path.to_str());
        }
        let row = db.get_active_downloads().await?.remove(0);
        assert_eq!((row.bytes_downloaded, row.bytes_verified), (12, 24));
        assert_eq!(row.state, "complete");
        let coordinator = crate::swarm::download_coordinator::DownloadCoordinator::new(
            db,
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0; 20],
            6881,
        );
        let status = coordinator.list_downloads().await?.remove(0);
        assert_eq!(status.progress_pct(), 100.0);
        assert_eq!(status.output_paths.len(), 2);
        Ok(())
    }
}
