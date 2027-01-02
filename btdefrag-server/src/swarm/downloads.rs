// Top-level coordinator for all active downloads.
//
// Owns MultiSourceDownload instances and manages their lifecycle.

use super::magnet::ResolvedMagnet;
use anyhow::{Context, Result, ensure};
use btdefrag_proto::TorrentReference;
use log::info;
#[cfg(test)]
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::bep::bep_0003::bencode::Bencoded;
use crate::bep::bep_0027::Discovery;
use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::db::own::{Admission, DownloadInput, DownloadState, OwnDb};
use crate::swarm::inbound::SwarmRoutes;
use crate::swarm::multi_source::{DownloadOutcome, DownloadSource, MultiSourceDownload, SwarmPool};
use crate::torrent::Metainfo;
use crate::tracker::TrackerClient;

mod distributed_feed;
mod feed;
mod stored;
#[cfg(test)]
mod webseed;
use stored::Resumption;

struct ActiveDownload {
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<bool>,
    peers: Vec<Arc<std::sync::atomic::AtomicUsize>>,
}

pub struct Downloads {
    db: OwnDb,
    tracker_client: Arc<TrackerClient>,
    peer_id: [u8; 20],
    listen_port: Option<std::num::NonZeroU16>,
    routes: SwarmRoutes,
    active_downloads: HashMap<i64, ActiveDownload>,
    swarms: SwarmPool,
    seeding_tx: Option<crate::swarm::commands::CommandQueue>,
}

/// Info about a download for listing.
pub struct DownloadStatus {
    content_sha256: Option<Vec<u8>>,
    output_paths: Vec<String>,
    download_id: i64,
    target_path: String,
    target_size: i64,
    state: crate::db::own::DownloadState,
    bytes_downloaded: i64,
    bytes_verified: i64,
    source_count: i32,
    peers_connected: Option<u32>,
}

impl DownloadStatus {
    pub fn belongs_to(&self, id: i64) -> bool {
        self.download_id == id
    }

    pub fn is_complete(&self) -> bool {
        self.state == DownloadState::Complete
    }

    pub fn is_downloading(&self) -> bool {
        self.state == DownloadState::Downloading
    }

    pub fn is_pending(&self) -> bool {
        self.state == DownloadState::Pending
    }

    pub fn is_failed(&self) -> bool {
        self.state == DownloadState::Failed
    }

    pub fn verified(&self, bytes: i64) -> bool {
        self.bytes_verified == bytes
    }

    pub fn published(&self, copies: usize) -> bool {
        self.output_paths.len() == copies
    }

    pub fn progress_pct(&self) -> f64 {
        if self.target_size == 0 && self.state == DownloadState::Complete {
            return 100.0;
        }
        if self.target_size <= 0 {
            return 0.0;
        }
        self.bytes_verified as f64 / self.target_size as f64 * 100.0
    }
}

impl From<DownloadStatus> for btdefrag_proto::btdefrag::DownloadInfo {
    fn from(status: DownloadStatus) -> Self {
        let progress_pct = status.progress_pct();
        Self {
            download_id: status.download_id,
            target_path: status.target_path,
            output_paths: status.output_paths,
            target_size: status.target_size,
            state: status.state.to_string(),
            bytes_downloaded: status.bytes_downloaded,
            bytes_verified: status.bytes_verified,
            progress_pct,
            source_count: status.source_count,
            peers_connected: i32::try_from(status.peers_connected.unwrap_or(0)).unwrap_or(i32::MAX),
        }
    }
}

impl From<DownloadStatus> for btdefrag_web_types::DownloadSummary {
    fn from(status: DownloadStatus) -> Self {
        let progress_pct = status.progress_pct();
        Self {
            sha256: status.content_sha256.map(hex::encode),
            download_id: status.download_id,
            target_path: status.target_path,
            target_size: status.target_size,
            state: status.state.to_string(),
            bytes_downloaded: status.bytes_downloaded,
            bytes_verified: status.bytes_verified,
            progress_pct,
            source_count: status.source_count,
            peers_connected: status.peers_connected.unwrap_or(0),
        }
    }
}

/// A wire identity can be exactly twenty bytes. A full v2 identity must
/// match the complete digest even when the wire prefix already matches.
enum ExpectedHash {
    Wire([u8; 20]),
    Sha256([u8; 32]),
}

impl TryFrom<&str> for ExpectedHash {
    type Error = anyhow::Error;

    fn try_from(text: &str) -> Result<Self> {
        match text.len() {
            40 => {
                let mut digest = [0; 20];
                hex::decode_to_slice(text, &mut digest)?;
                Ok(Self::Wire(digest))
            }
            64 => {
                let mut digest = [0; 32];
                hex::decode_to_slice(text, &mut digest)?;
                Ok(Self::Sha256(digest))
            }
            _ => anyhow::bail!("expected a 40 or 64 digit hexadecimal info hash"),
        }
    }
}

impl ExpectedHash {
    fn authenticates(&self, meta: &Metainfo) -> bool {
        match self {
            Self::Wire(hash) => meta.identity().accepts_wire_hash(*hash),
            Self::Sha256(hash) => meta.v2().is_some_and(|v| v.identity_bytes() == hash),
        }
    }
}

pub struct SourceMembership {
    expected: ExpectedHash,
    file_index: i32,
    torrent_path: String,
}

impl TryFrom<btdefrag_proto::btdefrag::DownloadSourceMsg> for SourceMembership {
    type Error = anyhow::Error;

    fn try_from(msg: btdefrag_proto::btdefrag::DownloadSourceMsg) -> Result<Self> {
        ensure!(msg.file_index >= 0, "file index must be nonnegative");
        Ok(Self {
            expected: ExpectedHash::try_from(msg.info_hash.as_str())?,
            file_index: msg.file_index,
            torrent_path: msg.torrent_path,
        })
    }
}

/// Resolve metadata outside the coordinator mutex. No DB writes or download
/// tasks start until every requested source has been authenticated.
pub struct SourceCatalog {
    db: OwnDb,
    routes: SwarmRoutes,
    magnets: super::magnet::MagnetLookup,
}

impl SourceCatalog {
    pub(super) async fn magnet(
        &self,
        magnet: &crate::bep::bep_0009::Magnet,
    ) -> Result<ResolvedMagnet> {
        if let Some(row) = self.db.known_swarm(magnet.identity()).await?
            && let Some(info) = row.info_dict.as_deref()
        {
            ensure!(
                magnet.identity().verify(info),
                "stored magnet identity mismatch"
            );
            let layers = self.db.get_all_piece_layers(&row.info_hash).await?;
            let mut tiers = row.tracker_url_tiers;
            let public = Discovery::try_from(info)?.allows_exchange();
            if public {
                for url in magnet.trackers() {
                    if !tiers.iter().flatten().any(|t| t == url) {
                        tiers.push(vec![url.to_owned()]);
                    }
                }
            }
            let meta = Metainfo::restore(info, layers, tiers)?
                .with_web_seeds(self.db.web_seeds(&row.info_hash).await?);
            ensure!(
                meta.info_hash.as_slice() == row.info_hash
                    && meta.v2().map(|v| v.identity_bytes()) == row.info_hash_v2.as_deref(),
                "cached info does not match stored torrent identity"
            );
            if let crate::torrent::Verification::Merkle(tree) = &meta.verification {
                self.db.load_merkle_proofs(&meta.info_hash, tree).await?;
            }
            let peers = if public {
                self.magnets.direct(magnet).await
            } else {
                Vec::new()
            };
            Ok(ResolvedMagnet::new(
                meta,
                self.db.preferred_topic(magnet.identity()).await?,
                peers,
            ))
        } else {
            self.magnets.routed(magnet).await
        }
    }

    async fn parse_source(
        &self,
        membership: SourceMembership,
        target_size: i64,
    ) -> Result<(DownloadInput, DownloadSource)> {
        let SourceMembership {
            expected,
            file_index,
            torrent_path,
        } = membership;
        let (meta, direct) = match TorrentReference::from(torrent_path.as_str()) {
            TorrentReference::Magnet(uri) => {
                let link = self.select(uri).await?;
                ensure!(
                    link.selection
                        .permits(file_index, link.meta.file_metas.len())?,
                    "file excluded by magnet selection"
                );
                (link.meta, link.peers)
            }
            TorrentReference::File(path) => {
                let bytes = tokio::fs::read(path)
                    .await
                    .with_context(|| format!("read {torrent_path}"))?;
                let meta = Metainfo::parse(&bytes)?;
                ensure!(expected.authenticates(&meta), "info hash mismatch");
                if let crate::torrent::Verification::Merkle(tree) = &meta.verification {
                    self.db.load_merkle_proofs(&meta.info_hash, tree).await?;
                }
                let discovery = Discovery::try_from(meta.info_dict_bytes.as_slice())?;
                self.routes.bootstrap(&bytes, discovery).await?;
                (meta, None)
            }
        };
        ensure!(expected.authenticates(&meta), "info hash mismatch");
        let source = DownloadSource::select(&meta, file_index)?.with_direct(direct);
        ensure!(
            source.file_length() == target_size,
            "source does not match the target size"
        );
        Ok((source.registration(file_index, Some(meta)), source))
    }

    pub async fn prepare(
        &self,
        target_size: i64,
        memberships: Vec<SourceMembership>,
    ) -> Result<PreparedDownload> {
        ensure!(
            target_size > 0 && !memberships.is_empty(),
            "expected positive size and at least one source"
        );
        target_size
            .checked_mul(i64::try_from(memberships.len())?)
            .context("combined download size overflow")?;
        let mut seen = std::collections::HashSet::new();
        let mut sources = Vec::new();
        let mut inputs = Vec::new();
        for membership in memberships {
            let (input, source) = self.parse_source(membership, target_size).await?;
            ensure!(seen.insert(input.info_hash), "duplicate torrent source");
            inputs.push(input);
            sources.push(source);
        }
        Ok(PreparedDownload {
            target_size,
            inputs,
            sources,
        })
    }
}

use crate::bep::bep_0009::{Magnet, PeerHints};
use crate::bep::bep_0053::FileSelection;

pub struct MagnetDownload {
    selection: FileSelection,
    meta: Metainfo,
    peers: Option<Arc<PeerHints>>,
}

impl SourceCatalog {
    pub async fn select(&self, text: &str) -> Result<MagnetDownload> {
        let magnet = Magnet::try_from(text)?;
        self.select_magnet(&magnet).await
    }

    pub(crate) async fn select_magnet(&self, magnet: &Magnet) -> Result<MagnetDownload> {
        let selection = FileSelection::try_from(magnet)?;
        Ok(self.magnet(magnet).await?.selecting(selection))
    }
}

impl ResolvedMagnet {
    fn selecting(self, selection: FileSelection) -> MagnetDownload {
        let (meta, hints) = self.into_parts();
        MagnetDownload {
            selection,
            meta,
            peers: Some(hints),
        }
    }
}
impl MagnetDownload {
    /// Keep output names under the user-selected directory. An index prefix
    /// disambiguates duplicate basenames without following any torrent-supplied
    /// directory components or symlinks.
    pub async fn start(
        self,
        coordinator: &mut Downloads,
        directory: &std::path::Path,
    ) -> Result<Vec<i64>> {
        self.start_checked(coordinator, directory, Admission::Direct)
            .await
    }

    async fn start_checked(
        self,
        coordinator: &mut Downloads,
        directory: &std::path::Path,
        admission: Admission<'_>,
    ) -> Result<Vec<i64>> {
        let directory = tokio::fs::canonicalize(directory)
            .await
            .context("magnet output directory")?;
        ensure!(directory.is_dir(), "magnet output must be a directory");
        let active = coordinator.db.selected_files(&self.meta.info_hash).await?;
        let layout = super::multi_source::SourceLayout::index(&self.meta)?;
        let mut pending = Vec::new();
        for index in self
            .selection
            .pending(self.meta.file_metas.len(), &active)?
        {
            let file = &self.meta.file_metas[index as usize];
            if file.is_padding() || file.is_symlink() {
                continue;
            }
            let name = std::path::Path::new(&file.path)
                .file_name()
                .and_then(|name| name.to_str())
                .context("invalid output file name")?;
            let path = directory.join(format!("{index}-{name}"));
            let source = layout.select(index)?.with_direct(self.peers.clone());
            pending.push((
                index,
                path.to_str()
                    .context("invalid output directory")?
                    .to_owned(),
                source,
            ));
        }
        if pending.is_empty() {
            // A repeated selection still has to retire its old URL or
            // check its publisher before supplementing existing contacts.
            coordinator.db.create_downloads(&[], admission).await?;
            // Even an already-selected file can supply new public contacts.
            if let Some(&index) = active.iter().next() {
                coordinator
                    .swarms
                    .supplement(&layout.select(index)?.with_direct(self.peers));
            }
            return Ok(Vec::new());
        }
        coordinator
            .launch_selection(pending, Some(self.meta), admission)
            .await
    }
}

pub struct PreparedDownload {
    target_size: i64,
    inputs: Vec<DownloadInput>,
    sources: Vec<DownloadSource>,
}

impl PreparedDownload {
    pub async fn start(self, coordinator: &mut Downloads, path: &str) -> Result<i64> {
        let id = coordinator
            .db
            .create_download(path, self.target_size, &self.inputs)
            .await?;
        coordinator.reap();
        coordinator.launch(id, path, self.target_size, self.sources, 0);
        Ok(id)
    }
}

impl Downloads {
    /// Capture the shared routes without holding the downloads mutex
    /// while counting pieces on the seed and download views.
    pub(crate) fn live_swarm(
        &self,
        hash: [u8; 20],
    ) -> impl Future<Output = Option<btdefrag_web_types::SwarmSnapshot>> + use<> {
        let routes = self.routes.clone();
        async move { routes.snapshot(&hash).await }
    }

    pub fn new(
        db: OwnDb,
        tracker_client: Arc<TrackerClient>,
        routes: SwarmRoutes,
        peer_id: [u8; 20],
        listen_port: Option<std::num::NonZeroU16>,
    ) -> Self {
        Self {
            swarms: SwarmPool::new(
                db.clone(),
                tracker_client.clone(),
                routes.clone(),
                peer_id,
                listen_port,
            ),
            db,
            tracker_client,
            peer_id,
            listen_port,
            routes,
            active_downloads: HashMap::new(),
            seeding_tx: None,
        }
    }

    pub fn with_seeding(mut self, seeding_tx: crate::swarm::commands::CommandQueue) -> Self {
        self.seeding_tx = Some(seeding_tx);
        self
    }

    pub fn with_webseeds(self, enabled: bool) -> Self {
        if !enabled {
            return self;
        }
        let web = crate::bep::bep_0019::WebAccess::new(self.tracker_client.clone());
        Self {
            swarms: self.swarms.with_webseeds(web),
            ..self
        }
    }

    pub fn sources(&self) -> SourceCatalog {
        SourceCatalog {
            db: self.db.clone(),
            routes: self.routes.clone(),
            magnets: super::magnet::MagnetLookup::new(
                self.routes.clone(),
                self.tracker_client.clone(),
                self.peer_id,
                self.listen_port,
            ),
        }
    }

    #[cfg(test)]
    async fn stored_source(&self, hash: [u8; 20], index: i32) -> Result<DownloadSource> {
        Resumption::default().source(&self.db, hash, index).await
    }

    /// Resolve the layout and preferred topic once, even for a large selection.
    pub(crate) async fn start_downloads_from_db(
        &mut self,
        hash: &[u8; 20],
        targets: Vec<(i32, String)>,
    ) -> Result<Vec<i64>> {
        let direct = self
            .db
            .get_torrent_preferred_topic(hash)
            .await?
            .map(|topic| Arc::new(PeerHints::from((topic, Vec::new()))));
        let mut catalog = Resumption::default();
        let mut pending = Vec::with_capacity(targets.len());
        let mut indices = Vec::with_capacity(targets.len());
        for (index, path) in targets {
            let source = catalog
                .source(&self.db, *hash, index)
                .await?
                .with_direct(direct.clone());
            indices.push(index);
            pending.push((index, path, source));
        }
        self.launch_selection(
            pending,
            None,
            Admission::Unbound {
                hash,
                indices: &indices,
            },
        )
        .await
    }

    /// Persist every source before starting the first transfer.
    async fn launch_selection(
        &mut self,
        pending: Vec<(i32, String, DownloadSource)>,
        mut meta: Option<Metainfo>,
        admission: Admission<'_>,
    ) -> Result<Vec<i64>> {
        let inputs: Vec<_> = pending
            .iter()
            .map(|(index, _, source)| source.registration(*index, meta.take()))
            .collect();
        let files: Vec<_> = pending
            .iter()
            .zip(&inputs)
            .map(|((_, path, source), input)| {
                (
                    path.as_str(),
                    source.file_length(),
                    std::slice::from_ref(input),
                )
            })
            .collect();
        let ids = self.db.create_downloads(&files, admission).await?;
        self.reap();
        for (&id, (_, path, source)) in ids.iter().zip(pending) {
            self.launch(id, &path, source.file_length(), vec![source], 0);
        }
        Ok(ids)
    }

    pub async fn resume_downloads(&mut self) -> Result<usize> {
        self.reap();
        let mut resumed = 0;
        let mut catalog = Resumption::default();
        for row in self.db.get_active_downloads().await? {
            if row.state != DownloadState::Downloading
                || self.active_downloads.contains_key(&row.id)
            {
                continue;
            }
            let mut sources = Vec::new();
            let inputs = self.db.get_download_sources(row.id).await?;
            let expected = inputs.len();
            for input in inputs {
                let Ok(hash) = input.info_hash.try_into() else {
                    continue;
                };
                match catalog.source(&self.db, hash, input.file_index).await {
                    Ok(source)
                        if source.matches_layout(row.target_size, input.file_offset_in_torrent) =>
                    {
                        let peers = serde_json::from_str::<Option<PeerHints>>(&input.direct_peers)
                            .unwrap_or_default()
                            .map(Arc::new);
                        sources.push(source.with_direct(peers))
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
                self.db
                    .update_download_state(row.id, DownloadState::Failed)
                    .await?;
                continue;
            }
            self.launch(
                row.id,
                &row.target_path,
                row.target_size,
                sources,
                row.bytes_downloaded,
            );
            resumed += 1;
        }
        Ok(resumed)
    }

    /// Reap once per selection. Scanning every live handle on every file
    /// makes a large magnet addition quadratic in the number of files.
    fn reap(&mut self) {
        self.active_downloads
            .retain(|_, active| !active.task.is_finished());
        self.swarms.reap();
    }

    fn launch(
        &mut self,
        id: i64,
        path: &str,
        size: i64,
        sources: Vec<DownloadSource>,
        downloaded: i64,
    ) {
        let cancel = CancellationToken::new();
        let target_path = PathBuf::from(path);
        let download = MultiSourceDownload::joined(
            id,
            target_path,
            size,
            self.db.clone(),
            cancel.clone(),
            sources,
            &mut self.swarms,
        )
        .with_downloaded(downloaded)
        .with_seeding(self.seeding_tx.clone());
        let peers = download.peer_counters();
        let db = self.db.clone();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            let result = download.run().await;
            stop.cancel();
            if let Err(ref error) = result {
                log::error!("download {id} failed: {error:#}");
                // Keep staging for retry. open_outputs authenticates it again;
                // only explicit cancellation should discard unfinished work.
                if let Err(e) = db.update_download_state(id, DownloadState::Failed).await {
                    log::error!("download {id}: {e:#}");
                }
            }
            matches!(result, Ok(DownloadOutcome::Cancelled))
        });
        self.active_downloads.insert(
            id,
            ActiveDownload {
                cancel,
                task,
                peers,
            },
        );
        info!("started download {id} -> {path}");
    }

    /// Published, staged-only and total pieces. A live offer can disappear on
    /// cancellation or failed revalidation; never grant durable seed authority here.
    pub(crate) async fn piece_counts(
        db: &OwnDb,
        downloads: Option<&Arc<tokio::sync::Mutex<Self>>>,
        hash: &[u8],
    ) -> Result<(u32, u32, u32)> {
        let (published, total) = db.count_have_pieces(hash).await?;
        Self::with_staged(db, downloads, hash, published, total).await
    }

    /// Reuse an existing availability count when enriching a Browse snapshot.
    pub(crate) async fn with_staged(
        db: &OwnDb,
        downloads: Option<&Arc<tokio::sync::Mutex<Self>>>,
        hash: &[u8],
        published: u32,
        total: u32,
    ) -> Result<(u32, u32, u32)> {
        let Some(downloads) = downloads.filter(|_| published < total) else {
            return Ok((published, 0, total));
        };
        let staged = downloads.lock().await.swarms.staged(hash, total);
        let Some(mut staged) = staged else {
            return Ok((published, 0, total));
        };
        let offered = staged.count_ones();
        if published == 0 || offered == 0 {
            return Ok((published, offered, total));
        }
        let durable = db.get_have_piece_indices(hash).await?;
        for &index in &durable {
            staged.clear(index as u32);
        }
        Ok((durable.len() as u32, staged.count_ones(), total))
    }

    /// Count only live connections for this transfer, without loading unrelated rows.
    pub(crate) fn connected_peers(&self, id: i64) -> u32 {
        self.active_downloads
            .get(&id)
            .filter(|active| !active.task.is_finished())
            .map(|active| {
                let count: usize = active
                    .peers
                    .iter()
                    .map(|p| p.load(std::sync::atomic::Ordering::Relaxed))
                    .sum();
                u32::try_from(count).unwrap_or(u32::MAX)
            })
            .unwrap_or(0)
    }

    /// List current attempts, retaining unrelated stopped transfers.
    pub async fn list_downloads(&self) -> Result<Vec<DownloadStatus>> {
        let rows = self.db.get_active_downloads().await?;
        let mut result = Vec::new();
        let mut selections = HashSet::new();

        for row in rows {
            let sources = self.db.get_download_sources(row.id).await?;
            // Legacy retries created new IDs. Walk newest first and suppress only
            // superseded stops, never live work or completed outputs. Source order
            // matters: the first source owns the primary path.
            if !sources.is_empty() {
                let selection = sources
                    .iter()
                    .map(|source| {
                        (
                            source.info_hash.clone(),
                            source.file_index,
                            source.file_offset_in_torrent,
                        )
                    })
                    .collect::<Vec<_>>();
                if !selections.insert((row.target_path.clone(), row.target_size, selection))
                    && matches!(row.state, DownloadState::Cancelled | DownloadState::Failed)
                {
                    continue;
                }
            }
            let mut output_paths = Vec::new();
            for path in sources
                .iter()
                .filter_map(|source| source.output_path.as_ref())
            {
                if !output_paths.contains(path) {
                    output_paths.push(path.clone());
                }
            }
            let peers_connected = self.connected_peers(row.id);
            result.push(DownloadStatus {
                content_sha256: row.content_sha256,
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
                peers_connected: Some(peers_connected),
            });
        }

        Ok(result)
    }

    /// Cancel an active or failed download and clean up persisted staging files.
    pub async fn cancel_download(&mut self, download_id: i64) -> Result<bool> {
        if let Some(active) = self.active_downloads.remove(&download_id)
            && !active.task.is_finished()
        {
            active.cancel.cancel();
            return Ok(active.task.await?);
        }
        let cancelled = self.db.cancel_resumable_download(download_id).await?;
        if cancelled
            && let Some(row) = self
                .db
                .get_active_downloads()
                .await?
                .into_iter()
                .find(|r| r.id == download_id)
        {
            let sources = self.db.get_download_sources(download_id).await?;
            for source in sources {
                if let Ok(hash) = <[u8; 20]>::try_from(source.info_hash.as_slice()) {
                    crate::storage::output::OutputFile::remove_staging(
                        std::path::Path::new(&row.target_path),
                        download_id,
                        &hash,
                    )
                    .await;
                }
            }
        }
        Ok(cancelled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0053_resume() -> Result<()> {
        use serde_json::json;
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("restart.db");
        let db = OwnDb::connect(&file).await?;
        let paths = (b'a'..=b'r')
            .map(|n| format!("d6:lengthi1e4:pathl1:{}ee", n as char))
            .collect::<String>();
        let info = [
            b"d5:filesl".as_slice(),
            paths.as_bytes(),
            b"e4:name3:set12:piece lengthi32e6:pieces20:",
            &Sha1::digest([5; 18]),
            b"e",
        ]
        .concat();
        let meta = Metainfo::restore(&info, vec![], vec![])?;
        let hash = meta.info_hash;
        let source = DownloadSource::select(&meta, 0)?;
        db.create_download("a", 1, &[source.registration(0, Some(meta))])
            .await?;
        drop(db);
        // Drop the entire resume pass, then start with the last file. The
        // first lookup in either order must rebuild the same checked ranges.
        let mut trace = Vec::new();
        for first in [0, 17] {
            let db = OwnDb::connect(&file).await?;
            let mut catalog = Resumption::default();
            let mut sources = Vec::new();
            let mut tables = 0;
            let empty = json!({"files":sources.len(),"tables":tables});
            trace.push(if trace.is_empty() {
                json!({"state":empty})
            } else {
                json!({"action":"reopen","args":[],"state":empty})
            });
            for index in (first..18).chain(0..first) {
                let source = catalog.source(&db, hash, index).await?;
                if !sources.iter().any(|other| source.shares_table(other)) {
                    tables += 1;
                }
                let correct =
                    source.matches_layout(1, i64::from(index)) && source.verifies(0, &[5; 18]);
                sources.push(source);
                trace.push(json!({"action":"select","args":[],"state":{"files":sources.len(),"tables":tables,"correct":correct}}));
            }
        }
        crate::bep::conformance::trace_model("bep_0053_resume", 53, trace);
        Ok(())
    }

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
            expected: ExpectedHash::Wire(info_hash),
            file_index,
            torrent_path: path.to_string_lossy().into_owned(),
        };
        let db = OwnDb::connect_in_memory().await?;
        let mut coordinator = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0; 20],
            std::num::NonZeroU16::new(6881),
        );
        for (h, i, size) in [(hash, 2, 5), (hash, 1, 6), ([0; 20], 1, 5)] {
            assert!(
                coordinator
                    .sources()
                    .prepare(size, vec![membership(h, i)])
                    .await
                    .is_err()
            );
        }
        let (input, _) = coordinator
            .sources()
            .parse_source(membership(hash, 1), 5)
            .await?;
        let invalid = DownloadInput {
            info_hash: [0; 20],
            file_index: 0,
            file_offset: 0,
            direct: None,
            torrent: None,
        };
        assert!(
            db.create_download(target, 5, &[input, invalid])
                .await
                .is_err()
        );
        assert!(db.get_active_downloads().await?.is_empty());
        assert!(db.get_torrent_info(&hash).await?.is_none());

        let (input, _) = coordinator
            .sources()
            .parse_source(membership(hash, 1), 5)
            .await?;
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
                .all(|row| row.state == DownloadState::Cancelled)
        );
        assert_eq!(db.get_inactive_torrents().await?.len(), 1);
        Ok(())
    }
}

#[cfg(test)]
mod route;
#[cfg(test)]
mod shared;
#[cfg(test)]
mod v2;

#[cfg(test)]
mod selection;
