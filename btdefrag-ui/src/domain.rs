use std::fmt;
use std::sync::Arc;

use btdefrag_web_types::{
    ActionOutcome, ContributingFileDetail, DashboardSnapshot, DownloadingFileDetail,
    FileTorrentRef, InactiveFileDetail, ManagedFileSummary, TorrentDetailSnapshot, TorrentSummary,
};
use rune_kit_core::BadgeVariant;

/// Unique identifier for a managed file row in btdefrag.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileId(i64);

impl FileId {
    pub fn new(id: i64) -> Self {
        Self(id)
    }

    pub fn detach_path(&self) -> String {
        format!("/api/files/{}/detach", self.0)
    }

    pub fn unregister_path(&self) -> String {
        format!("/api/files/{}", self.0)
    }

    pub fn torrent_detach_path(&self, hash: &InfoHashHex) -> String {
        format!("/api/torrents/{}/files/{}/detach", hash.full(), self.0)
    }

    pub fn detach_key(&self) -> ActionKey {
        ActionKey::new(format!("detach:{}", self.0))
    }

    pub fn unregister_key(&self) -> ActionKey {
        ActionKey::new(format!("unregister:{}", self.0))
    }

    pub fn torrent_detach_key(&self, hash: &InfoHashHex) -> ActionKey {
        ActionKey::new(format!("tdetach:{}:{}", hash.full(), self.0))
    }
}

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Zero-based file index inside a torrent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileIndex(i32);

impl FileIndex {
    pub fn new(index: i32) -> Self {
        Self(index)
    }

    pub fn download_path(&self, hash: &InfoHashHex) -> String {
        format!("/api/torrents/{}/files/{}/download", hash.full(), self.0)
    }

    pub fn download_key(&self, hash: &InfoHashHex) -> ActionKey {
        ActionKey::new(format!("download:{}:{}", hash.full(), self.0))
    }
}

impl fmt::Display for FileIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Lowercase 40-character hexadecimal SHA-1 info hash (or raw wire value normalized on entry).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct InfoHashHex(String);

impl InfoHashHex {
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into().to_ascii_lowercase())
    }

    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            Some(Self::new(trimmed))
        } else {
            None
        }
    }

    pub fn short(&self) -> &str {
        self.0.get(..8).unwrap_or(self.0.as_str())
    }

    pub fn full(&self) -> &str {
        &self.0
    }

    pub fn detail_path(&self) -> String {
        format!("/torrents/{}", self.0)
    }

    pub fn api_path(&self) -> String {
        format!("/api/torrents/{}", self.0)
    }
}

impl fmt::Display for InfoHashHex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Byte count formatted identically to the legacy dashboard (`B`, `KiB`, `MiB`, `GiB`, `TiB`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ByteSize(i64);

impl ByteSize {
    pub fn new(bytes: i64) -> Self {
        Self(bytes)
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const KIB: i64 = 1024;
        const MIB: i64 = 1024 * KIB;
        const GIB: i64 = 1024 * MIB;
        const TIB: i64 = 1024 * GIB;

        let bytes = self.0;
        if bytes >= TIB {
            write!(f, "{:.1} TiB", bytes as f64 / TIB as f64)
        } else if bytes >= GIB {
            write!(f, "{:.1} GiB", bytes as f64 / GIB as f64)
        } else if bytes >= MIB {
            write!(f, "{:.1} MiB", bytes as f64 / MIB as f64)
        } else if bytes >= KIB {
            write!(f, "{:.1} KiB", bytes as f64 / KIB as f64)
        } else {
            write!(f, "{bytes} B")
        }
    }
}

/// Piece completion ratio (`have/total`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PieceRatio {
    have: u64,
    total: u64,
}

impl PieceRatio {
    pub fn new(have: u64, total: u64) -> Self {
        Self { have, total }
    }
}

impl fmt::Display for PieceRatio {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.have, self.total)
    }
}

/// Verified-byte download progress ratio.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProgressRatio {
    verified: i64,
    total: i64,
}

impl ProgressRatio {
    pub fn new(verified: i64, total: i64) -> Self {
        Self { verified, total }
    }

    pub fn fraction(&self) -> f32 {
        if self.total <= 0 {
            0.0
        } else {
            (self.verified as f64 / self.total as f64).clamp(0.0, 1.0) as f32
        }
    }

    pub fn percent_text(&self) -> String {
        format!("{:.1}%", self.fraction() as f64 * 100.0)
    }

    pub fn summary(&self) -> String {
        format!(
            "{} — {} / {}",
            self.percent_text(),
            ByteSize::new(self.verified),
            ByteSize::new(self.total)
        )
    }
}

/// Closed set of daemon torrent states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TorrentStatus {
    Seeding,
    Registered,
    Verifying,
    Stopped,
    Unknown,
}

impl TorrentStatus {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "seeding" => Self::Seeding,
            "registered" => Self::Registered,
            "verifying" => Self::Verifying,
            "stopped" => Self::Stopped,
            _ => Self::Unknown,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Seeding => "seeding",
            Self::Registered => "registered",
            Self::Verifying => "verifying",
            Self::Stopped => "stopped",
            Self::Unknown => "unknown",
        }
    }

    pub fn badge_variant(self) -> BadgeVariant {
        match self {
            Self::Seeding => BadgeVariant::Success,
            Self::Registered => BadgeVariant::Neutral,
            Self::Verifying => BadgeVariant::Warning,
            Self::Stopped => BadgeVariant::Danger,
            Self::Unknown => BadgeVariant::Neutral,
        }
    }
}

/// Client-side SPA route derived from `Cx::current_url()` or navigation actions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Dashboard,
    TorrentDetail(InfoHashHex),
    NotFound(String),
}

impl Route {
    pub fn parse(raw_url: &str) -> Self {
        let path = extract_path(raw_url);
        let normalized = path.trim_end_matches('/');
        if normalized.is_empty() || normalized == "/" {
            return Self::Dashboard;
        }
        if let Some(rest) = normalized.strip_prefix("/torrents/") {
            if !rest.is_empty() && !rest.contains('/') {
                return Self::TorrentDetail(InfoHashHex::new(rest));
            }
        }
        Self::NotFound(if path.is_empty() {
            "/".to_owned()
        } else {
            path.to_owned()
        })
    }

    pub fn canonical_path(&self) -> String {
        match self {
            Self::Dashboard => "/".to_owned(),
            Self::TorrentDetail(hash) => hash.detail_path(),
            Self::NotFound(path) => path.clone(),
        }
    }
}

fn extract_path(raw_url: &str) -> &str {
    let without_fragment = raw_url.split('#').next().unwrap_or(raw_url);
    let without_query = without_fragment
        .split('?')
        .next()
        .unwrap_or(without_fragment);
    if let Some(scheme_end) = without_query.find("://") {
        let after_scheme = &without_query[scheme_end + 3..];
        match after_scheme.find('/') {
            Some(slash) => &after_scheme[slash..],
            None => "/",
        }
    } else if without_query.is_empty() {
        "/"
    } else {
        without_query
    }
}

/// Deduplication key for an in-flight mutation button.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ActionKey(String);

impl ActionKey {
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }
}

impl fmt::Display for ActionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Behavioural mutation command sent from views through `Backend`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActionKind {
    DetachFile(FileId),
    UnregisterFile(FileId),
    DetachTorrentFile {
        hash: InfoHashHex,
        file_id: FileId,
    },
    DownloadFile {
        hash: InfoHashHex,
        file_index: FileIndex,
    },
}

impl ActionKind {
    pub fn key(&self) -> ActionKey {
        match self {
            Self::DetachFile(id) => id.detach_key(),
            Self::UnregisterFile(id) => id.unregister_key(),
            Self::DetachTorrentFile { hash, file_id } => file_id.torrent_detach_key(hash),
            Self::DownloadFile { hash, file_index } => file_index.download_key(hash),
        }
    }

    pub fn method_and_path(&self) -> (&'static str, String) {
        match self {
            Self::DetachFile(id) => ("POST", id.detach_path()),
            Self::UnregisterFile(id) => ("DELETE", id.unregister_path()),
            Self::DetachTorrentFile { hash, file_id } => {
                ("POST", file_id.torrent_detach_path(hash))
            }
            Self::DownloadFile { hash, file_index } => ("POST", file_index.download_path(hash)),
        }
    }
}

/// Global user-facing feedback notice displayed in the toast region.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToastNotice {
    ok: bool,
    message: String,
}

impl ToastNotice {
    pub fn new(ok: bool, message: impl Into<String>) -> Self {
        Self {
            ok,
            message: message.into(),
        }
    }

    pub fn from_outcome(outcome: ActionOutcome) -> Self {
        Self::new(outcome.ok, outcome.message)
    }

    pub fn is_ok(&self) -> bool {
        self.ok
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

/// Parses an error body as `ActionOutcome` JSON when possible, falling back to plain text or `HTTP {status}`.
pub fn parse_http_error_message(status: u16, body: &str) -> String {
    let trimmed = body.trim();
    if let Ok(outcome) = serde_json::from_str::<ActionOutcome>(trimmed) {
        if !outcome.message.trim().is_empty() {
            return outcome.message;
        }
    }
    if !trimmed.is_empty() && !trimmed.starts_with('<') {
        trimmed.to_owned()
    } else {
        format!("HTTP {status}")
    }
}

// --- Immutable view data converted from `btdefrag-web-types` at the HTTP edge ---

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DashboardStatsData {
    managed_files: u64,
    tracked_torrents: u64,
    seeding_torrents: u64,
}

impl DashboardStatsData {
    pub fn new(managed_files: u64, tracked_torrents: u64, seeding_torrents: u64) -> Self {
        Self {
            managed_files,
            tracked_torrents,
            seeding_torrents,
        }
    }

    pub fn cards(&self) -> [(String, &'static str); 3] {
        [
            (self.managed_files.to_string(), "managed files"),
            (self.tracked_torrents.to_string(), "tracked torrents"),
            (self.seeding_torrents.to_string(), "seeding"),
        ]
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TorrentSummaryItem {
    pub info_hash: InfoHashHex,
    pub name: String,
    pub status: TorrentStatus,
    pub pieces: PieceRatio,
    pub uploaded: ByteSize,
    pub peer_count: i64,
    contributing_files: u64,
    downloading_files: u64,
}

impl TorrentSummaryItem {
    pub fn files_summary(&self) -> (String, bool) {
        match (self.contributing_files, self.downloading_files) {
            (0, 0) => ("none".to_owned(), true),
            (0, dl) => (format!("{dl} downloading"), false),
            (f, 0) => (format!("{f} file{}", if f == 1 { "" } else { "s" }), false),
            (f, dl) => (
                format!(
                    "{f} file{} + {dl} downloading",
                    if f == 1 { "" } else { "s" }
                ),
                false,
            ),
        }
    }
}

impl From<TorrentSummary> for TorrentSummaryItem {
    fn from(wire: TorrentSummary) -> Self {
        Self {
            info_hash: InfoHashHex::new(wire.info_hash),
            name: wire.name,
            status: TorrentStatus::parse(&wire.state),
            pieces: PieceRatio::new(wire.have_pieces, wire.total_pieces),
            uploaded: ByteSize::new(wire.uploaded),
            peer_count: wire.peer_count,
            contributing_files: wire.contributing_files,
            downloading_files: wire.downloading_files,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TorrentRefItem {
    pub info_hash: InfoHashHex,
    pub name: String,
}

impl TorrentRefItem {
    pub fn accessible_label(&self) -> String {
        format!("{} ({})", self.name, self.info_hash.full())
    }
}

impl From<FileTorrentRef> for TorrentRefItem {
    fn from(wire: FileTorrentRef) -> Self {
        Self {
            info_hash: InfoHashHex::new(wire.info_hash),
            name: wire.name,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManagedFileItem {
    pub id: FileId,
    pub size: ByteSize,
    pub paths: Vec<String>,
    pub torrents: Vec<TorrentRefItem>,
}

impl From<ManagedFileSummary> for ManagedFileItem {
    fn from(wire: ManagedFileSummary) -> Self {
        Self {
            id: FileId::new(wire.id),
            size: ByteSize::new(wire.size),
            paths: wire.paths,
            torrents: wire
                .torrents
                .into_iter()
                .map(TorrentRefItem::from)
                .collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DashboardViewData {
    pub stats: DashboardStatsData,
    pub torrents: Vec<TorrentSummaryItem>,
    pub files: Vec<ManagedFileItem>,
}

impl DashboardViewData {
    pub fn from_wire(wire: DashboardSnapshot) -> Arc<Self> {
        Arc::new(Self {
            stats: DashboardStatsData::new(
                wire.stats.managed_files,
                wire.stats.tracked_torrents,
                wire.stats.seeding_torrents,
            ),
            torrents: wire
                .torrents
                .into_iter()
                .map(TorrentSummaryItem::from)
                .collect(),
            files: wire.files.into_iter().map(ManagedFileItem::from).collect(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContributingFileItem {
    pub file_id: FileId,
    pub file_index: FileIndex,
    pub path_in_torrent: String,
    pub size: ByteSize,
    pub pieces: PieceRatio,
    pub disk_paths: Vec<String>,
}

impl From<ContributingFileDetail> for ContributingFileItem {
    fn from(wire: ContributingFileDetail) -> Self {
        Self {
            file_id: FileId::new(wire.file_id),
            file_index: FileIndex::new(wire.file_index),
            path_in_torrent: wire.path_in_torrent,
            size: ByteSize::new(wire.size),
            pieces: PieceRatio::new(wire.have_pieces, wire.total_pieces),
            disk_paths: wire.disk_paths,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownloadingFileItem {
    pub file_index: FileIndex,
    pub path_in_torrent: String,
    pub size: ByteSize,
    pub bytes_downloaded: ByteSize,
    pub bytes_verified: ByteSize,
    pub progress: ProgressRatio,
}

impl From<DownloadingFileDetail> for DownloadingFileItem {
    fn from(wire: DownloadingFileDetail) -> Self {
        Self {
            file_index: FileIndex::new(wire.file_index),
            path_in_torrent: wire.path_in_torrent,
            size: ByteSize::new(wire.size),
            bytes_downloaded: ByteSize::new(wire.bytes_downloaded),
            bytes_verified: ByteSize::new(wire.bytes_verified),
            progress: ProgressRatio::new(wire.bytes_verified, wire.total_size),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InactiveFileItem {
    pub file_index: FileIndex,
    pub path_in_torrent: String,
    pub size: ByteSize,
}

impl From<InactiveFileDetail> for InactiveFileItem {
    fn from(wire: InactiveFileDetail) -> Self {
        Self {
            file_index: FileIndex::new(wire.file_index),
            path_in_torrent: wire.path_in_torrent,
            size: ByteSize::new(wire.size),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TorrentDetailViewData {
    pub info_hash: InfoHashHex,
    pub name: String,
    pub status: TorrentStatus,
    pub pieces: PieceRatio,
    pub uploaded: ByteSize,
    pub peer_count: i64,
    pub piece_length: ByteSize,
    pub total_size: ByteSize,
    pub trackers: Vec<String>,
    pub tracked_files: Vec<ContributingFileItem>,
    pub downloading_files: Vec<DownloadingFileItem>,
    pub inactive_files: Vec<InactiveFileItem>,
}

impl TorrentDetailViewData {
    pub fn from_wire(wire: TorrentDetailSnapshot) -> Arc<Self> {
        Arc::new(Self {
            info_hash: InfoHashHex::new(wire.info_hash),
            name: wire.name,
            status: TorrentStatus::parse(&wire.state),
            pieces: PieceRatio::new(wire.have_pieces, wire.total_pieces),
            uploaded: ByteSize::new(wire.uploaded),
            peer_count: wire.peer_count,
            piece_length: ByteSize::new(wire.piece_length),
            total_size: ByteSize::new(wire.total_size),
            trackers: wire.trackers,
            tracked_files: wire
                .tracked_files
                .into_iter()
                .map(ContributingFileItem::from)
                .collect(),
            downloading_files: wire
                .downloading_files
                .into_iter()
                .map(DownloadingFileItem::from)
                .collect(),
            inactive_files: wire
                .inactive_files
                .into_iter()
                .map(InactiveFileItem::from)
                .collect(),
        })
    }

    pub fn has_active_downloads(&self) -> bool {
        !self.downloading_files.is_empty()
    }
}
