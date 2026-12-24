// Cross-swarm piece scheduler - the core differentiator.
//
// For a target file, joins all torrent swarms simultaneously and downloads
// pieces from whichever swarm has availability. Handles piece-length
// mismatches between different torrents via file-relative byte ranges.

#[cfg(test)]
use crate::bep::bep_0027::Discovery;
use crate::bep::bep_0052::{merkle::MerkleVerification, metainfo::TorrentVersion};
use crate::db::own::{DownloadInput, DownloadState, TorrentRow};
use crate::swarm::network::SwarmIdentity;
use crate::torrent::{Metainfo, Verification};
use anyhow::{Context, Result, ensure};
use log::info;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::time::{Duration, interval};
use tokio_util::sync::CancellationToken;

use crate::bep::bep_0003::piece::PieceHash;
use crate::bep::bep_0003::piece_map::PieceMap;
use crate::db::own::OwnDb;
use crate::storage::output::OutputFile;
#[cfg(test)]
mod hint_tests;
mod local;
mod shared;
pub(crate) mod staged;
mod web;
use crate::bep::bep_0019::WebTorrent;
pub(super) use shared::SwarmPool;
use shared::{Piece, Transfer, Window};

const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

/// A file selected from a validated torrent. Keep its wire piece grid distinct
/// from its contribution to the tracker's byte counters.
pub struct DownloadSource {
    web: Option<Arc<WebTorrent>>,
    info_hash: [u8; 20],
    total_size: i64,
    payload_size: u64,
    file_offset: i64,
    size: i64,
    map: PieceMap,
    tracker_url_tiers: Arc<Vec<Vec<String>>>,
    identity: SwarmIdentity,
    proof: PieceProof,
}

enum PieceProof {
    Empty,
    Merkle(crate::bep::bep_0030::MerkleTorrent),
    V1(Arc<[[u8; 20]]>),
    V2 {
        count: u32,
        file: MerkleVerification,
    },
    Hybrid {
        hashes: Arc<[[u8; 20]]>,
        file: MerkleVerification,
    },
}

impl PieceProof {
    fn count(&self) -> u32 {
        match self {
            Self::V1(hashes) | Self::Hybrid { hashes, .. } => hashes.len() as u32,
            Self::V2 { count, .. } => *count,
            Self::Empty => 0,
            Self::Merkle(tree) => tree.piece_count(),
        }
    }

    fn v1_hash(&self, piece: u32) -> Option<[u8; 20]> {
        match self {
            Self::V1(hashes) | Self::Hybrid { hashes, .. } => hashes.get(piece as usize).copied(),
            Self::Merkle(tree) => tree.authenticated_leaf(piece),
            Self::V2 { .. } | Self::Empty => None,
        }
    }
}

pub enum DownloadOutcome {
    Complete,
    Cancelled,
}

struct Outputs {
    files: Vec<OutputFile>,
    file_ids: Vec<Option<i64>>,
    versions: HashMap<[u8; 32], (String, i64)>,
}

impl Outputs {
    fn verified(&self) -> i64 {
        self.files
            .iter()
            .map(|output| output.bytes_verified as i64)
            .sum()
    }
}

pub struct MultiSourceDownload {
    web: web::WebDownloads,
    download_id: i64,
    target_path: PathBuf,
    target_size: i64,
    db: OwnDb,
    cancel: CancellationToken,
    sources: Vec<Arc<DownloadSource>>,
    transfer: Transfer,
    bytes_downloaded: i64,
    seeding_tx: Option<tokio::sync::mpsc::Sender<crate::swarm::commands::Command>>,
}

/// A magnet may select thousands of files. Compute the wire offsets,
/// discovery policy and shared piece table once for the entire selection.
pub(super) struct SourceLayout<M> {
    web: Option<Arc<WebTorrent>>,
    meta: M,
    positions: Vec<(i64, usize)>,
    total_size: i64,
    payload_size: u64,
    count: u32,
    hashes: Option<Arc<[[u8; 20]]>>,
    identity: SwarmIdentity,
    tiers: Arc<Vec<Vec<String>>>,
}

impl<M: std::borrow::Borrow<Metainfo>> SourceLayout<M> {
    pub(super) fn index(owner: M) -> Result<Self> {
        let meta = owner.borrow();
        let version = meta.version();
        let alignment = version.implicit_alignment(meta.piece_length);
        let mut positions = Vec::with_capacity(meta.file_metas.len());
        let mut offset = 0_i64;
        let mut payload = 0;
        for file in &meta.file_metas {
            positions.push((offset, payload));
            let end = offset
                .checked_add(file.size)
                .context("invalid file offset")?;
            offset = alignment.map_or(end, |grid| grid.aligned_end(end));
            if version != TorrentVersion::Hybrid || !file.is_padding() {
                payload += 1;
            }
        }
        let hashes = match &meta.verification {
            Verification::V1(hashes) | Verification::Hybrid { hashes, .. } => {
                Some(Arc::from(hashes.as_slice()))
            }
            Verification::V2(_) | Verification::Merkle(_) => None,
        };
        Ok(Self {
            web: meta.web_seeds.bind(meta, &positions)?,
            positions,
            hashes,
            total_size: meta.total_size(),
            payload_size: meta
                .file_metas
                .iter()
                .filter(|f| !f.is_padding() && !f.is_symlink())
                .map(|f| f.size as u64)
                .sum(),
            count: meta.piece_count(),
            identity: SwarmIdentity::from_info(
                meta.info_hash,
                version,
                Some(&meta.info_dict_bytes),
            )?,
            tiers: Arc::new(meta.tracker_url_tiers.clone()),
            meta: owner,
        })
    }

    pub(super) fn select(&self, file_index: i32) -> Result<DownloadSource> {
        let meta = self.meta.borrow();
        let i = usize::try_from(file_index)?;
        let file = meta
            .file_metas
            .get(i)
            .context("invalid source file index")?;
        ensure!(
            !file.is_padding() && !file.is_symlink() && file.size >= 0,
            "non-regular source file"
        );
        let (file_offset, position) = self.positions[i];
        let version = meta.version();
        let length = meta.piece_length;
        let total_size = self.total_size;
        let end = file_offset
            .checked_add(file.size)
            .context("invalid file size")?;
        let gap = (length - end % length) % length;
        // V1 files may share a piece with a neighbour. Only omit the tail
        // when the entire gap is explicit zero padding (BEP 47).
        let padded = file.size > 0
            && gap > 0
            && meta.file_metas[i + 1..]
                .iter()
                .find(|f| f.size > 0)
                .is_some_and(|f| f.is_padding() && f.size == gap.min(total_size - end));
        let wire_end = if version.has_v2() || padded {
            end
        } else {
            total_size
        };
        let proof = match (file.size, &self.hashes, meta.v2()) {
            (0, ..) => PieceProof::Empty,
            (_, Some(hashes), None) => PieceProof::V1(hashes.clone()),
            (_, None, Some(v2)) => PieceProof::V2 {
                count: self.count,
                file: v2.verification_for(position, file.size)?,
            },
            (_, Some(hashes), Some(v2)) => PieceProof::Hybrid {
                hashes: hashes.clone(),
                file: v2.verification_for(position, file.size)?,
            },
            (_, None, None) => match &meta.verification {
                Verification::Merkle(tree) => PieceProof::Merkle(tree.clone()),
                _ => anyhow::bail!("missing piece hashes"),
            },
        };
        let map = PieceMap::new(length, wire_end, file_offset, file.size);
        ensure!(
            file.size == 0 || *map.pieces().end() < proof.count(),
            "invalid source piece grid"
        );
        Ok(DownloadSource {
            info_hash: meta.info_hash,
            total_size,
            payload_size: self.payload_size,
            file_offset,
            size: file.size,
            map,
            web: self.web.clone(),
            tracker_url_tiers: self.tiers.clone(),
            proof,
            identity: self.identity.clone(),
        })
    }
}

impl DownloadSource {
    #[cfg(test)]
    pub(super) fn shares_table(&self, other: &Self) -> bool {
        matches!((&self.proof,&other.proof),(PieceProof::V1(a),PieceProof::V1(b)) if Arc::ptr_eq(a,b))
    }
    pub(super) fn select(meta: &Metainfo, file_index: i32) -> Result<Self> {
        SourceLayout::index(meta)?.select(file_index)
    }

    /// Compatibility for v1 records predating persisted metainfo, and legacy
    /// hybrids whose original info dictionary contains only v1 hashes.
    pub(super) fn legacy(
        hash: [u8; 20],
        row: &TorrentRow,
        payload_size: u64,
        offset: i64,
        size: i64,
        hashes: Arc<[[u8; 20]]>,
    ) -> Result<Self> {
        Ok(Self {
            info_hash: hash,
            total_size: row.total_size,
            payload_size,
            size,
            file_offset: offset,
            map: PieceMap::new(row.piece_length, row.total_size, offset, size),
            web: None,
            tracker_url_tiers: Arc::new(row.tracker_url_tiers.clone()),
            identity: SwarmIdentity::from_info(
                hash,
                TorrentVersion::V1Only,
                row.info_dict.as_deref(),
            )?,
            proof: PieceProof::V1(hashes),
        })
    }

    pub(super) fn with_direct(self, peers: Option<Arc<crate::bep::bep_0009::PeerHints>>) -> Self {
        Self {
            identity: self.identity.with_direct(peers),
            ..self
        }
    }

    pub(super) fn registration(&self, index: i32, torrent: Option<Metainfo>) -> DownloadInput {
        DownloadInput {
            info_hash: self.info_hash,
            file_index: index,
            file_offset: self.file_offset,
            direct: self.identity.initial_peers(),
            torrent,
        }
    }

    pub(super) fn matches_layout(&self, size: i64, offset: i64) -> bool {
        self.size == size && self.file_offset == offset
    }

    pub(super) fn file_length(&self) -> i64 {
        self.size
    }

    fn piece_map(&self) -> PieceMap {
        self.map
    }

    pub(super) fn verifies(&self, index: u32, bytes: &[u8]) -> bool {
        self.authenticate(index, bytes).unwrap_or(false)
    }

    /// A failure under both digests can be retried with another peer.
    /// Success under only one proves the two identities disagree.
    fn authenticate(&self, index: u32, bytes: &[u8]) -> Result<bool> {
        if !self.map.pieces().contains(&index) || bytes.len() != self.map.piece_size(index) as usize
        {
            return Ok(false);
        }
        let relative = index - self.map.pieces().start();
        let v1 = || {
            self.proof.v1_hash(index).is_some_and(|hash| {
                PieceHash::from(hash)
                    .matches_padded(bytes, self.map.piece_size_in(index, self.total_size))
            })
        };
        Ok(match &self.proof {
            PieceProof::Empty => false,
            PieceProof::V1(_) => v1(),
            PieceProof::Merkle(tree) => {
                tree.verifies(index, bytes, self.map.piece_size_in(index, self.total_size))
            }
            PieceProof::V2 { file, .. } => file.verify_piece(relative, bytes),
            PieceProof::Hybrid { file, .. } => {
                let matches_v1 = v1();
                ensure!(
                    file.verify_piece(relative, bytes) == matches_v1,
                    "inconsistent hybrid piece {index}"
                );
                matches_v1
            }
        })
    }

    /// A boundary fragment is reusable only when the complete original piece
    /// was verified under the same v1 digest, with the same byte placement.
    /// A v2 target always verifies its own Merkle path.
    fn accepts_range(
        &self,
        piece: u32,
        bytes: &[u8],
        donor: &Self,
        donor_piece: u32,
    ) -> Result<bool> {
        if self.authenticate(piece, bytes)? {
            return Ok(true);
        }
        let (range, begin) = self.map.file_slice(piece);
        Ok(
            matches!(self.proof, PieceProof::V1(_) | PieceProof::Merkle(_))
                && bytes.len() < self.map.piece_size(piece) as usize
                && donor.map.file_slice(donor_piece) == (range, begin)
                && self.map.piece_size(piece) == donor.map.piece_size(donor_piece)
                && self
                    .proof
                    .v1_hash(piece)
                    .is_some_and(|hash| donor.proof.v1_hash(donor_piece) == Some(hash)),
        )
    }

    async fn write_piece(&self, index: u32, data: &[u8], output: &mut OutputFile) -> Result<()> {
        let (range, offset) = self.piece_map().file_slice(index);
        output
            .write(
                range.start,
                data.get(offset..offset + (range.end - range.start) as usize)
                    .context("short shared piece")?,
            )
            .await
    }
}

impl MultiSourceDownload {
    fn new(
        download_id: i64,
        target_path: PathBuf,
        target_size: i64,
        db: OwnDb,
        cancel: CancellationToken,
        sources: Vec<Arc<DownloadSource>>,
        web: web::WebDownloads,
        transfer: Transfer,
    ) -> Self {
        Self {
            download_id,
            target_path,
            target_size,
            db,
            cancel,
            sources,
            web,
            transfer,
            bytes_downloaded: 0,
            seeding_tx: None,
        }
    }

    pub(super) fn peer_counters(&self) -> Vec<Arc<std::sync::atomic::AtomicUsize>> {
        self.transfer.peer_counters()
    }

    // Preserve transport accounting across a process restart. Verified ranges
    // still come only from reauthenticating the staged file in open_outputs.
    pub(super) fn with_downloaded(self, bytes_downloaded: i64) -> Self {
        Self {
            bytes_downloaded,
            ..self
        }
    }

    pub(super) fn with_seeding(
        mut self,
        seeding_tx: Option<tokio::sync::mpsc::Sender<crate::swarm::commands::Command>>,
    ) -> Self {
        self.seeding_tx = seeding_tx;
        self
    }

    pub(super) fn joined(
        download_id: i64,
        target_path: PathBuf,
        target_size: i64,
        db: OwnDb,
        cancel: CancellationToken,
        sources: Vec<DownloadSource>,
        swarms: &mut SwarmPool,
    ) -> Self {
        let transfer = swarms.open(&sources, download_id);
        let sources = transfer.bind(sources);
        let web = transfer.web_downloads();
        Self::new(
            download_id,
            target_path,
            target_size,
            db,
            cancel,
            sources,
            web,
            transfer,
        )
    }

    pub async fn run(mut self) -> Result<DownloadOutcome> {
        let Some(permit) = self.cancel.run_until_cancelled(self.transfer.admit()).await else {
            return self.cancelled().await;
        };
        let _slots = permit?;
        let mut outputs = self.open_outputs().await?;
        if self.publish_ready(&mut outputs).await? {
            return Ok(DownloadOutcome::Complete);
        }
        let mut windows = self.transfer.windows(&self.sources, &outputs.files);
        let mut progress_timer = interval(PROGRESS_INTERVAL);
        loop {
            for i in 0..windows.len() {
                let avoid: Vec<std::ops::Range<u64>> = windows
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| *j != i)
                    .flat_map(|(j, w)| w.active_ranges(&self.sources[j]))
                    .collect();
                windows[i]
                    .fill(&self.sources[i], &outputs.files[i], &avoid)
                    .await?;
            }
            self.web.fill(&self.sources, &outputs.files);
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    for output in &mut outputs.files {
                        output.discard().await;
                    }
                    return self.cancelled().await;
                }
                _ = progress_timer.tick() => {
                    self.record_progress(&outputs).await?;
                    // A busy writer can consume the whole interval. Let peers run first.
                    progress_timer.reset();
                }
                response = self.web.receive() => {
                    let (origin, batch) = response?;
                    self.accept_web(origin, batch, &mut outputs.files).await?;
                    if self.publish_ready(&mut outputs).await? {
                        return Ok(DownloadOutcome::Complete);
                    }
                }
                result = Window::receive(&mut windows) => {
                    let Some((origin, piece)) = result? else { continue };
                    self.accept(origin, piece, &mut outputs.files).await?;
                    if self.publish_ready(&mut outputs).await? {
                        return Ok(DownloadOutcome::Complete);
                    }
                }
            }
        }
    }

    async fn cancelled(&self) -> Result<DownloadOutcome> {
        for source in &self.sources {
            OutputFile::remove_staging(&self.target_path, self.download_id, &source.info_hash)
                .await;
        }
        self.db
            .update_download_state(self.download_id, DownloadState::Cancelled)
            .await?;
        Ok(DownloadOutcome::Cancelled)
    }

    async fn record_progress(&self, outputs: &Outputs) -> Result<()> {
        self.db
            .update_download_progress(self.download_id, self.bytes_downloaded, outputs.verified())
            .await
    }

    /// A batch can include network bytes from a rejected mirror.
    /// Never count synthesized padding, peer cache hits or a second
    /// copy of the web bytes as peer traffic.
    async fn accept_web(
        &mut self,
        origin: usize,
        batch: crate::bep::bep_0019::Batch,
        files: &mut [OutputFile],
    ) -> Result<()> {
        self.bytes_downloaded += i64::try_from(batch.payload)?;
        self.transfer.web_payload(origin, batch.payload);
        for (index, bytes) in batch.pieces {
            let piece = Piece {
                index,
                bytes: Arc::new(bytes),
                transferred: 0,
            };
            self.accept(origin, piece, files).await?;
        }
        Ok(())
    }

    async fn accept(
        &mut self,
        origin: usize,
        piece: Piece,
        files: &mut [OutputFile],
    ) -> Result<()> {
        self.bytes_downloaded += piece.transferred;
        let source = &self.sources[origin];
        if !files[origin].covers(source.map.file_slice(piece.index).0) {
            source
                .write_piece(piece.index, &piece.bytes, &mut files[origin])
                .await?;
            self.share_verified(origin, piece.index, Some(piece.bytes), files)
                .await?;
        }
        Ok(())
    }

    /// Each version tracks its verified ranges. A newly completed
    /// piece can unlock a larger piece in another layout, and vice versa.
    async fn share_verified(
        &mut self,
        origin: usize,
        index: u32,
        mut whole: Option<Arc<Vec<u8>>>,
        files: &mut [OutputFile],
    ) -> Result<()> {
        let mut ready = VecDeque::from([(origin, index)]);
        while let Some((donor, index)) = ready.pop_front() {
            let source = &self.sources[donor];
            self.transfer.verified(donor, files[donor].bytes_verified);
            self.transfer
                .offer(donor, source, index, &files[donor], whole.take())
                .await?;
            let (changed, _) = source.piece_map().file_slice(index);
            for (dest, target) in self.sources.iter().enumerate() {
                if dest == donor {
                    continue;
                }
                for piece in target.piece_map().intersecting(&changed) {
                    let (range, piece_offset) = target.piece_map().file_slice(piece);
                    if files[dest].covers(range.clone()) {
                        continue;
                    }
                    if files[donor].covers(range.clone()) {
                        let data = files[donor].read(range.clone()).await?;
                        if !target.accepts_range(piece, &data, source, index)? {
                            continue;
                        }
                        files[dest].write(range.start, &data).await?;
                        ready.push_back((dest, piece));
                        continue;
                    }
                    // Multi-donor assembly: when a target piece is self-verifiable
                    // (entirely inside this file) and no single donor covers all of
                    // `range`, assemble contiguous verified slices across all donors
                    // and cryptographically authenticate against `target`.
                    if piece_offset != 0
                        || (range.end - range.start)
                            != u64::from(target.piece_map().piece_size(piece))
                    {
                        continue;
                    }
                    let mut segments: Vec<(usize, std::ops::Range<u64>)> = Vec::new();
                    let mut cursor = range.start;
                    while cursor < range.end {
                        // Prefer already-verified bytes in `dest`, then `donor`, then
                        // whichever other donor extends furthest past `cursor`.
                        let best = files[dest]
                            .covering_end(cursor)
                            .map(|end| (dest, end))
                            .or_else(|| files[donor].covering_end(cursor).map(|end| (donor, end)))
                            .or_else(|| {
                                files
                                    .iter()
                                    .enumerate()
                                    .filter(|&(k, _)| k != dest && k != donor)
                                    .filter_map(|(k, f)| f.covering_end(cursor).map(|end| (k, end)))
                                    .max_by_key(|&(_, end)| end)
                            });
                        let Some((src_idx, cover_end)) = best else {
                            break;
                        };
                        let seg_end = cover_end.min(range.end);
                        segments.push((src_idx, cursor..seg_end));
                        cursor = seg_end;
                    }
                    if cursor != range.end {
                        continue;
                    }
                    let mut assembled = Vec::with_capacity((range.end - range.start) as usize);
                    for (src_idx, seg) in segments {
                        assembled.extend_from_slice(&files[src_idx].read(seg).await?);
                    }
                    if !target.authenticate(piece, &assembled)? {
                        continue;
                    }
                    files[dest].write(range.start, &assembled).await?;
                    ready.push_back((dest, piece));
                }
            }
        }
        Ok(())
    }

    async fn open_outputs(&mut self) -> Result<Outputs> {
        let rows = self.db.get_download_sources(self.download_id).await?;
        let mut outputs = Outputs {
            files: Vec::new(),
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
                if let Some(output) = OutputFile::restore(path.as_ref(), size, digest).await? {
                    self.transfer.restored(i, size);
                    outputs.file_ids[i] = Some(id);
                    outputs.versions.insert(digest, (path.clone(), id));
                    outputs.files.push(output);
                    continue;
                }
            }
            let (mut output, resumed) =
                OutputFile::staged(&self.target_path, self.download_id, &source.info_hash, size)
                    .await?;
            if resumed && size > 0 {
                for index in source.piece_map().pieces() {
                    let (range, piece_offset) = source.piece_map().file_slice(index);
                    if piece_offset != 0
                        || (range.end - range.start)
                            != u64::from(source.piece_map().piece_size(index))
                    {
                        continue;
                    }
                    let data = output.read_unverified(range.clone()).await?;
                    if source.authenticate(index, &data)? {
                        output.mark_verified(range)?;
                    }
                }
                if output.bytes_verified > 0 {
                    self.transfer.verified(i, output.bytes_verified);
                }
            }
            outputs.files.push(output);
        }
        self.recover_local(&rows, &mut outputs).await?;
        for i in 0..outputs.files.len() {
            if outputs.files[i].bytes_verified == 0 {
                continue;
            }
            for index in self.sources[i].piece_map().pieces() {
                if outputs.files[i].covers(self.sources[i].map.file_slice(index).0) {
                    self.share_verified(i, index, None, &mut outputs.files)
                        .await?;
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
        for (i, (source, output)) in self.sources.iter().zip(&mut outputs.files).enumerate() {
            if outputs.file_ids[i].is_some() || output.bytes_verified != self.target_size as u64 {
                continue;
            }
            if let PieceProof::Merkle(tree) = &source.proof {
                self.db
                    .save_merkle_proofs(&source.info_hash, tree, source.map.pieces())
                    .await?;
            }
            let digest = output.digest().await?;
            let existing = outputs.versions.get(&digest);
            let (path, file_id) = if i != 0
                && let Some(existing) = existing
            {
                output.discard().await;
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
                        OutputFile::restore(prior.as_ref(), self.target_size as u64, digest)
                            .await?;
                    if previous.is_none() {
                        output.publish(&path, &digest).await?;
                    } else {
                        match tokio::fs::hard_link(prior, &path).await {
                            Ok(()) => output.discard().await,
                            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                                output.publish(&path, &digest).await?
                            }
                            Err(e) => return Err(e.into()),
                        }
                    }
                } else {
                    output.publish(&path, &digest).await?;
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
                    .upsert_file_location_with_mtime(
                        file_id,
                        &path,
                        meta.ino() as i64,
                        meta.dev() as i64,
                        Some(crate::storage::file_store::metadata_mtime_ns(&meta)),
                    )
                    .await?;
                outputs.versions.insert(digest, (path.clone(), file_id));
                (path, file_id)
            };
            self.db
                .set_download_output(self.download_id, &source.info_hash, &path, file_id)
                .await?;
            self.transfer.published(i, output.bytes_verified);
            outputs.file_ids[i] = Some(file_id);
            published = true;
            if let Some(ref tx) = self.seeding_tx {
                let _ = tx
                    .send(crate::swarm::commands::Command::SeedPublished {
                        topic: source.info_hash,
                        pieces: source.map.pieces(),
                    })
                    .await;
            }
            info!("download {} published {}", self.download_id, path);
        }
        let complete = outputs.file_ids.iter().all(Option::is_some);
        if complete {
            self.db
                .complete_download(
                    self.download_id,
                    outputs.file_ids[0].context("missing primary source")?,
                    self.bytes_downloaded,
                    outputs.verified(),
                )
                .await?;
        } else if published {
            self.record_progress(outputs).await?;
        }
        Ok(complete)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tracker::TrackerClient;
    use sha1::{Digest, Sha1};

    fn pool(db: OwnDb) -> SwarmPool {
        SwarmPool::new(
            db,
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0; 20],
            std::num::NonZeroU16::new(6881),
        )
    }

    impl MultiSourceDownload {
        async fn feed(
            &mut self,
            origin: usize,
            index: u32,
            data: &[u8],
            files: &mut [OutputFile],
        ) -> Result<bool> {
            let mut assembly = shared::Assembly::new(self.sources[origin].clone(), index);
            let _ = assembly.request();
            if let Some(bytes) = assembly.block(0, data.to_vec())? {
                self.accept(
                    origin,
                    Piece {
                        index,
                        bytes,
                        transferred: data.len() as i64,
                    },
                    files,
                )
                .await?;
            }
            Ok(assembly.ready())
        }
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0052_hybrid() -> Result<()> {
        use serde_json::json;
        use sha2::Sha256;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("a");
        let mut run = Vec::new();
        for (v1, v2) in [(true, true), (false, false), (true, false), (false, true)] {
            let leaf = Sha256::digest(if v2 { b"a" } else { b"b" });
            let piece = Sha1::digest(if v1 { b"a" } else { b"b" });
            let info = [
                b"d9:file treed1:ad0:d6:lengthi1e11:pieces root32:".as_slice(),
                &leaf,
                b"eee6:lengthi1e12:meta versioni2e4:name1:a12:piece lengthi16384e6:pieces20:",
                &piece,
                b"e",
            ]
            .concat();
            let meta = Metainfo::restore(&info, vec![], vec![])?;
            let source = DownloadSource::select(&meta, 0)?;
            let db = OwnDb::connect_in_memory().await?;
            let stop = CancellationToken::new();
            let mut download = MultiSourceDownload::joined(
                1,
                path.clone(),
                1,
                db.clone(),
                stop.clone(),
                vec![source],
                &mut pool(db),
            );
            let mut outputs = [OutputFile::temporary(&path, 1).await?];
            if run.is_empty() {
                run.push(json!({"state":{"written":outputs[0].bytes_verified>0}}));
            }
            let result = download.feed(0, 0, b"a", &mut outputs).await;
            stop.cancel();
            let pending = matches!(result, Ok(true));
            run.push(json!({"action":"verify","args":[v1,v2],"state":{
                "failed":result.is_err(),"retry":pending,"written":outputs[0].bytes_verified>0
            }}));
        }
        crate::bep::conformance::trace_model("bep_0052_hybrid", 52, run);
        Ok(())
    }

    #[test]
    fn merkle_fragments_require_two_authenticated_matching_boundaries() -> Result<()> {
        let member = |index, known, first: &[u8]| -> Result<DownloadSource> {
            let leaves: [[u8; 20]; 2] = [Sha1::digest(first).into(), Sha1::digest(b"tail").into()];
            let mut info=b"d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi1e4:pathl1:beed6:lengthi6e4:pathl1:ceee4:name3:set12:piece lengthi4e9:root hash20:".to_vec();
            info.extend(Sha1::digest(leaves.concat()));
            info.push(b'e');
            let meta = Metainfo::restore(&info, vec![], vec![])?;
            if known {
                let Verification::Merkle(tree) = &meta.verification else {
                    anyhow::bail!("missing Merkle tree")
                };
                assert!(tree.install(&leaves));
            }
            DownloadSource::select(&meta, index)
        };
        for recipient in [false, true] {
            let target = member(0, recipient, b"aabc")?;
            for sender in [false, true] {
                for same in [false, true] {
                    for aligned in [false, true] {
                        let donor = member(
                            i32::from(!aligned),
                            sender,
                            if same { b"aabc" } else { b"aaxy" },
                        )?;
                        assert_eq!(
                            target.accepts_range(0, b"a", &donor, 0)?,
                            recipient && sender && same && aligned
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn different_piece_boundaries_verify_only_the_target_bytes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("payload");
        let mut files = vec![
            OutputFile::open(&path, 8).await?,
            OutputFile::temporary(&path, 8).await?,
        ];
        let source = |id: u8, bytes: &[u8], offset, length: usize| DownloadSource {
            info_hash: [id; 20],
            total_size: bytes.len() as i64,
            payload_size: bytes.len() as u64,
            file_offset: offset,
            size: 8,
            map: PieceMap::new(length as i64, bytes.len() as i64, offset, 8),
            web: None,
            tracker_url_tiers: Arc::default(),
            proof: PieceProof::V1(
                bytes
                    .chunks(length)
                    .map(|chunk| Sha1::digest(chunk).into())
                    .collect(),
            ),
            identity: SwarmIdentity::new([id; 20], Discovery::Public),
        };
        let sources = vec![
            source(1, b"xxabcdefghyy", 2, 4),
            source(2, b"abcdefgh", 0, 4),
        ];
        let cancel = CancellationToken::new();
        let db = OwnDb::connect_in_memory().await?;
        let mut download = MultiSourceDownload::joined(
            1,
            path.clone(),
            8,
            db.clone(),
            cancel.clone(),
            sources,
            &mut pool(db.clone()),
        );
        for (id, piece_index, data, count) in [
            (1, 0, b"xxab", 2),
            (1, 0, b"xxab", 2),
            (2, 0, b"abcd", 2),
            (1, 1, b"zzzz", 2),
            (1, 1, b"cdef", 6),
            (1, 2, b"ghyy", 8),
        ] {
            download.feed(id - 1, piece_index, data, &mut files).await?;
            assert_eq!(files[0].bytes_verified, count);
        }
        let mut first = download.transfer.subscriber(0);
        let mut other = download.transfer.subscriber(1);
        assert_eq!(first.snapshot().count_ones(), 3);
        assert_eq!(other.snapshot().count_ones(), 2);
        assert_eq!(first.read(0, 0, 4).await?, b"xxab");
        assert_eq!(first.read(2, 0, 4).await?, b"ghyy");
        assert_eq!(other.read(1, 0, 4).await?, b"efgh");
        assert_eq!(files[1].read(0..8).await?, b"abcdefgh");
        cancel.cancel();
        assert_eq!(std::fs::read(path)?, b"abcdefgh");
        Ok(())
    }

    #[tokio::test]
    async fn open_outputs_resumes_only_cryptographically_valid_staged_pieces() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let target = dir.path().join("resumed.bin");
        let full = b"aaaabbbbcccc";
        let hash = [0x44u8; 20];
        let source = DownloadSource {
            info_hash: hash,
            total_size: full.len() as i64,
            payload_size: full.len() as u64,
            file_offset: 0,
            size: full.len() as i64,
            map: PieceMap::new(4, full.len() as i64, 0, full.len() as i64),
            web: None,
            tracker_url_tiers: Arc::default(),
            proof: PieceProof::V1(
                full.chunks(4)
                    .map(|chunk| Sha1::digest(chunk).into())
                    .collect(),
            ),
            identity: SwarmIdentity::new(hash, Discovery::Public),
        };

        // Pre-populate persistent staging file with piece 0 valid, piece 1 CORRUPT, piece 2 valid.
        let part_path = OutputFile::staging_path(&target, 42, &hash).unwrap();
        std::fs::write(&part_path, b"aaaaXXXXcccc")?;

        let db = OwnDb::connect_in_memory().await?;
        let cancel = CancellationToken::new();
        let mut download = MultiSourceDownload::joined(
            42,
            target.clone(),
            full.len() as i64,
            db.clone(),
            cancel.clone(),
            vec![source],
            &mut pool(db.clone()),
        );
        let outputs = download.open_outputs().await?;
        assert_eq!(outputs.files[0].bytes_verified, 8);
        assert!(outputs.files[0].covers(0..4));
        assert!(!outputs.files[0].covers(4..8));
        assert!(outputs.files[0].covers(8..12));
        let mut peer = download.transfer.subscriber(0);
        assert_eq!(peer.snapshot().as_bytes(), &[0b1010_0000]);
        assert_eq!(peer.read(0, 1, 2).await?, b"aa");
        assert!(peer.read(1, 0, 4).await.is_err());
        assert!(peer.read(2, 2, 3).await.is_err());
        drop(download);
        assert!(peer.read(0, 0, 4).await.is_err());
        cancel.cancel();
        Ok(())
    }

    #[tokio::test]
    async fn property_multi_donor_assembles_large_pieces_and_rejects_mismatch() -> Result<()> {
        use rand::rngs::StdRng;
        use rand::{RngCore, SeedableRng};

        let mut rng = StdRng::seed_from_u64(0xD040_BEEF_0001);
        let dir = tempfile::tempdir()?;

        // (file_len, donor_a_piece, donor_b_piece, target_c_piece)
        let layouts: &[(usize, usize, usize, usize)] =
            &[(16, 4, 4, 8), (24, 4, 6, 12), (32, 8, 8, 16)];

        for (case_idx, &(file_len, piece_a, piece_b, piece_c)) in layouts.iter().enumerate() {
            let mut full = vec![0u8; file_len];
            rng.fill_bytes(&mut full);

            let make_src = |id: u8, bytes: &[u8], piece_len: usize| DownloadSource {
                info_hash: [id; 20],
                total_size: bytes.len() as i64,
                payload_size: bytes.len() as u64,
                file_offset: 0,
                size: bytes.len() as i64,
                map: PieceMap::new(piece_len as i64, bytes.len() as i64, 0, bytes.len() as i64),
                web: None,
                tracker_url_tiers: Arc::default(),
                proof: PieceProof::V1(
                    bytes
                        .chunks(piece_len)
                        .map(|chunk| Sha1::digest(chunk).into())
                        .collect(),
                ),
                identity: SwarmIdentity::new([id; 20], Discovery::Public),
            };

            let sources = vec![
                make_src(1, &full, piece_a),
                make_src(2, &full, piece_b),
                make_src(3, &full, piece_c),
            ];
            let db = OwnDb::connect_in_memory().await?;
            let cancel = CancellationToken::new();
            let target = dir.path().join(format!("assembled_{case_idx}.bin"));
            let mut download = MultiSourceDownload::joined(
                case_idx as i64 + 1,
                target.clone(),
                file_len as i64,
                db.clone(),
                cancel.clone(),
                sources,
                &mut pool(db.clone()),
            );
            let mut files = vec![
                OutputFile::temporary(&target, file_len as u64).await?,
                OutputFile::temporary(&target, file_len as u64).await?,
                OutputFile::temporary(&target, file_len as u64).await?,
            ];

            // Feed complementary non-complete subsets to Donor A and Donor B so
            // neither donor alone ever covers a complete piece of Target C,
            // including uneven overlapping piece grids (4 + 6 -> 12).
            for (idx, chunk) in full.chunks(piece_a).enumerate() {
                let start = idx * piece_a;
                // Give Donor A every piece starting in the first half of each Target C piece.
                if (start % piece_c) < (piece_c / 2) {
                    download.feed(0, idx as u32, chunk, &mut files).await?;
                }
            }
            assert_eq!(
                files[2].bytes_verified, 0,
                "case {case_idx}: target C must have 0 bytes before complementary donor arrives"
            );
            for (idx, chunk) in full.chunks(piece_b).enumerate() {
                let end = ((idx + 1) * piece_b).min(file_len);
                // Give Donor B every piece ending in the second half of each Target C piece.
                if ((end - 1) % piece_c) >= (piece_c / 2) {
                    download.feed(1, idx as u32, chunk, &mut files).await?;
                }
            }
            assert_eq!(
                files[2].bytes_verified, file_len as u64,
                "case {case_idx}: target C must assemble 100% from donors A + B"
            );
            assert_eq!(files[2].read(0..file_len as u64).await?, full);
            cancel.cancel();
        }

        // Mismatch test: Donor B has a different version -> Target C must reject assembly.
        let full_v1 = b"AAAAAAAABBBBBBBB";
        let full_v2 = b"AAAAAAAAXXXXXXXX";
        let make_src = |id: u8, bytes: &[u8], piece_len: usize| DownloadSource {
            info_hash: [id; 20],
            total_size: bytes.len() as i64,
            payload_size: bytes.len() as u64,
            file_offset: 0,
            size: bytes.len() as i64,
            map: PieceMap::new(piece_len as i64, bytes.len() as i64, 0, bytes.len() as i64),
            web: None,
            tracker_url_tiers: Arc::default(),
            proof: PieceProof::V1(
                bytes
                    .chunks(piece_len)
                    .map(|chunk| Sha1::digest(chunk).into())
                    .collect(),
            ),
            identity: SwarmIdentity::new([id; 20], Discovery::Public),
        };
        let db = OwnDb::connect_in_memory().await?;
        let cancel = CancellationToken::new();
        let target = dir.path().join("mismatch.bin");
        let mut download = MultiSourceDownload::joined(
            99,
            target.clone(),
            16,
            db.clone(),
            cancel.clone(),
            vec![
                make_src(10, full_v1, 8),
                make_src(11, full_v2, 8),
                make_src(12, full_v1, 16),
            ],
            &mut pool(db.clone()),
        );
        let mut files = vec![
            OutputFile::temporary(&target, 16).await?,
            OutputFile::temporary(&target, 16).await?,
            OutputFile::temporary(&target, 16).await?,
        ];
        download.feed(0, 0, &full_v1[..8], &mut files).await?;
        download.feed(1, 1, &full_v2[8..], &mut files).await?;
        assert_eq!(
            files[2].bytes_verified, 0,
            "mismatched multi-donor bytes must be rejected by target C"
        );
        cancel.cancel();

        // Truly complementary donors (neither can propagate to the other):
        // Donor A = "AAAAXXXX", Donor B = "YYYYBBBB", Target C (V1 & V2) = "AAAABBBB".
        let donor_a = b"AAAAXXXX";
        let donor_b = b"YYYYBBBB";
        let target_ab = b"AAAABBBB";
        let v2_root = crate::bep::bep_0052::merkle::merkle_root(target_ab);
        let v2_target = DownloadSource {
            info_hash: [22; 20],
            total_size: 8,
            payload_size: 8,
            file_offset: 0,
            size: 8,
            map: PieceMap::new(16_384, 8, 0, 8),
            web: None,
            tracker_url_tiers: Arc::default(),
            proof: PieceProof::V2 {
                count: 1,
                file: MerkleVerification::from_layer(v2_root, 16_384, 8, None).unwrap(),
            },
            identity: SwarmIdentity::new([22; 20], Discovery::Public),
        };
        let db2 = OwnDb::connect_in_memory().await?;
        let cancel2 = CancellationToken::new();
        let target2 = dir.path().join("complementary.bin");
        let mut dl2 = MultiSourceDownload::joined(
            100,
            target2.clone(),
            8,
            db2.clone(),
            cancel2.clone(),
            vec![
                make_src(20, donor_a, 4),
                make_src(21, donor_b, 4),
                make_src(23, target_ab, 8),
                v2_target,
            ],
            &mut pool(db2.clone()),
        );
        let mut files2 = vec![
            OutputFile::temporary(&target2, 8).await?,
            OutputFile::temporary(&target2, 8).await?,
            OutputFile::temporary(&target2, 8).await?,
            OutputFile::temporary(&target2, 8).await?,
        ];
        dl2.feed(0, 0, &donor_a[..4], &mut files2).await?;
        dl2.feed(1, 1, &donor_b[4..], &mut files2).await?;
        // Neither donor A nor donor B can cover the other's half!
        assert_eq!(files2[0].bytes_verified, 4);
        assert_eq!(files2[1].bytes_verified, 4);
        // Yet BOTH the V1 target and the V2 target assemble 8/8 bytes from A + B!
        assert_eq!(files2[2].bytes_verified, 8);
        assert_eq!(files2[2].read(0..8).await?, target_ab);
        assert_eq!(files2[3].bytes_verified, 8);
        assert_eq!(files2[3].read(0..8).await?, target_ab);
        cancel2.cancel();
        Ok(())
    }
}
