use std::fmt;
use std::sync::Arc;

use btdefrag_web_types::{
    ActionOutcome, ContributingFileDetail, DashboardSnapshot, DownloadSummary,
    DownloadingFileDetail, FileTorrentRef, InactiveFileDetail, ManagedFileSummary,
    ScanStatusSummary, TorrentDetailSnapshot, TorrentSummary, TrackerListSettingsSnapshot,
    TrackerListSourceStatus,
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

    pub fn pause_path(&self) -> String {
        format!("/api/files/{}/pause", self.0)
    }

    pub fn resume_path(&self) -> String {
        format!("/api/files/{}/resume", self.0)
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

    pub fn pause_key(&self) -> ActionKey {
        ActionKey::new(format!("pause:{}", self.0))
    }

    pub fn resume_key(&self) -> ActionKey {
        ActionKey::new(format!("resume:{}", self.0))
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

/// Unique identifier for an active or historical download row in btdefrag.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DownloadId(i64);

impl DownloadId {
    pub fn new(id: i64) -> Self {
        Self(id)
    }

    pub fn cancel_path(&self) -> String {
        format!("/api/downloads/{}/cancel", self.0)
    }

    pub fn cancel_key(&self) -> ActionKey {
        ActionKey::new(format!("cancel:{}", self.0))
    }
}

impl fmt::Display for DownloadId {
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

/// A content address, not a torrent wire hash.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FileHash(String);

impl FileHash {
    pub fn parse(s: &str) -> Option<Self> {
        (s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .then(|| Self(s.to_ascii_lowercase()))
    }
    pub fn full(&self) -> &str {
        &self.0
    }
    pub fn detail_path(&self) -> String {
        format!("/files/{}", self.0)
    }
    pub fn api_path(&self) -> String {
        format!("/api/files/{}", self.0)
    }
}

/// Lowercase 40-character hexadecimal wire info hash.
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

    pub fn start_path(&self) -> String {
        format!("/api/torrents/{}/start", self.0)
    }

    pub fn stop_path(&self) -> String {
        format!("/api/torrents/{}/stop", self.0)
    }

    pub fn start_key(&self) -> ActionKey {
        ActionKey::new(format!("start:{}", self.0))
    }

    pub fn stop_key(&self) -> ActionKey {
        ActionKey::new(format!("stop:{}", self.0))
    }

    pub fn cancel_magnet_path(&self) -> String {
        format!("/api/magnets/{}", self.0)
    }

    pub fn cancel_magnet_key(&self) -> ActionKey {
        ActionKey::new(format!("cancel-magnet:{}", self.0))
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

    pub fn has_any(&self) -> bool {
        self.have > 0
    }

    pub fn is_partial(&self) -> bool {
        self.total > 0 && self.have < self.total
    }

    pub fn is_complete(&self) -> bool {
        self.total > 0 && self.have >= self.total
    }

    pub fn fraction(&self) -> f32 {
        if self.total == 0 {
            0.0
        } else {
            (self.have as f64 / self.total as f64).clamp(0.0, 1.0) as f32
        }
    }

    pub fn percent_text(&self) -> String {
        format!("{:.0}%", self.fraction() as f64 * 100.0)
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

/// Closed set of BitTorrent metainfo versions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TorrentMetaVersion {
    V1,
    V2,
    Hybrid,
    Merkle,
    #[default]
    Unknown,
}

impl TorrentMetaVersion {
    pub fn parse(raw: &str) -> Self {
        match raw.to_ascii_lowercase().as_str() {
            "v1" => Self::V1,
            "v2" => Self::V2,
            "hybrid" | "v1+v2" => Self::Hybrid,
            "merkle" => Self::Merkle,
            _ => Self::Unknown,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::V2 => "v2",
            Self::Hybrid => "v1+v2",
            Self::Merkle => "merkle",
            Self::Unknown => "",
        }
    }

    pub fn badge_variant(self) -> BadgeVariant {
        match self {
            Self::V2 => BadgeVariant::Accent,
            Self::Hybrid => BadgeVariant::Success,
            Self::V1 | Self::Merkle | Self::Unknown => BadgeVariant::Neutral,
        }
    }

    pub fn is_known(self) -> bool {
        self != Self::Unknown
    }
}

/// Closed set of daemon torrent states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TorrentStatus {
    FetchingMetadata,
    AwaitingRegistration,
    Failed,
    Seeding,
    Registered,
    Verifying,
    Stopped,
    Unknown,
}

impl TorrentStatus {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "awaiting_registration" => Self::AwaitingRegistration,
            "fetching_metadata" | "resolving" => Self::FetchingMetadata,
            "failed" => Self::Failed,
            "seeding" => Self::Seeding,
            "registered" => Self::Registered,
            "verifying" => Self::Verifying,
            "stopped" => Self::Stopped,
            _ => Self::Unknown,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::FetchingMetadata => "fetching metadata",
            Self::AwaitingRegistration => "awaiting registration",
            Self::Failed => "failed",
            Self::Seeding => "seeding",
            Self::Registered => "registered",
            Self::Verifying => "verifying",
            Self::Stopped => "stopped",
            Self::Unknown => "unknown",
        }
    }

    pub fn badge_variant(self) -> BadgeVariant {
        match self {
            Self::FetchingMetadata | Self::AwaitingRegistration => BadgeVariant::Accent,
            Self::Failed => BadgeVariant::Danger,
            Self::Seeding => BadgeVariant::Success,
            Self::Registered => BadgeVariant::Neutral,
            Self::Verifying => BadgeVariant::Warning,
            Self::Stopped => BadgeVariant::Danger,
            Self::Unknown => BadgeVariant::Neutral,
        }
    }

    pub fn is_pending_magnet(self) -> bool {
        self.is_resolving() || self == Self::Failed
    }

    pub fn is_resolving(self) -> bool {
        matches!(self, Self::FetchingMetadata | Self::AwaitingRegistration)
    }
}

/// Closed set of daemon download lifecycle states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DownloadStatus {
    Pending,
    Downloading,
    Complete,
    Failed,
    Cancelled,
    Unknown,
}

impl DownloadStatus {
    pub fn parse(raw: &str) -> Self {
        match raw.to_ascii_lowercase().as_str() {
            "pending" => Self::Pending,
            "downloading" => Self::Downloading,
            "complete" | "completed" => Self::Complete,
            "failed" => Self::Failed,
            "cancelled" | "canceled" => Self::Cancelled,
            _ => Self::Unknown,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Downloading => "downloading",
            Self::Complete => "complete",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
        }
    }

    pub fn tone(self) -> BadgeVariant {
        match self {
            Self::Pending => BadgeVariant::Neutral,
            Self::Downloading => BadgeVariant::Accent,
            Self::Complete => BadgeVariant::Success,
            Self::Failed => BadgeVariant::Danger,
            Self::Cancelled => BadgeVariant::Warning,
            Self::Unknown => BadgeVariant::Neutral,
        }
    }

    pub fn is_active(self) -> bool {
        matches!(self, Self::Pending | Self::Downloading)
    }
}

/// qBittorrent-style transfer filter chips on the dashboard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TransferFilter {
    #[default]
    All,
    Seeding,
    Downloading,
    Partial,
    Paused,
    Stopped,
}

impl TransferFilter {
    pub const ALL: [Self; 6] = [
        Self::All,
        Self::Seeding,
        Self::Downloading,
        Self::Partial,
        Self::Paused,
        Self::Stopped,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Seeding => "Seeding",
            Self::Downloading => "Downloading",
            Self::Partial => "Partial",
            Self::Paused => "Paused",
            Self::Stopped => "Stopped",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::All => "filter-all",
            Self::Seeding => "filter-seeding",
            Self::Downloading => "filter-downloading",
            Self::Partial => "filter-partial",
            Self::Paused => "filter-paused",
            Self::Stopped => "filter-stopped",
        }
    }

    pub fn matches_torrent(self, t: &TorrentSummaryItem) -> bool {
        match self {
            Self::All => true,
            Self::Seeding => t.status == TorrentStatus::Seeding,
            Self::Downloading => t.has_active_downloads() || t.status.is_resolving(),
            Self::Partial => {
                !t.status.is_pending_magnet() && t.pieces.has_any() && t.pieces.is_partial()
            }
            Self::Paused => false,
            Self::Stopped => matches!(
                t.status,
                TorrentStatus::Stopped | TorrentStatus::Registered | TorrentStatus::Failed
            ),
        }
    }

    pub fn matches_download(self, d: &DownloadItem) -> bool {
        match self {
            Self::All => true,
            Self::Downloading => d.status.is_active(),
            Self::Seeding | Self::Partial | Self::Paused => false,
            Self::Stopped => matches!(d.status, DownloadStatus::Cancelled | DownloadStatus::Failed),
        }
    }

    pub fn matches_file(self, f: &ManagedFileItem) -> bool {
        match self {
            Self::All => true,
            Self::Paused => f.paused,
            Self::Partial => f.is_partial(),
            Self::Seeding => {
                !f.paused
                    && f.torrents
                        .iter()
                        .any(|t| t.status == TorrentStatus::Seeding)
            }
            Self::Downloading => false,
            Self::Stopped => {
                !f.paused
                    && f.torrents.iter().all(|t| {
                        matches!(t.status, TorrentStatus::Stopped | TorrentStatus::Registered)
                    })
            }
        }
    }
}

/// Client-side SPA route derived from `Cx::current_url()` or navigation actions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Files,
    Browse(btdefrag_web_types::LibraryQuery),
    FileDetail(FileHash),
    Dashboard,
    TorrentDetail(InfoHashHex),
    Settings,
    NotFound(String),
}

impl Route {
    pub fn parse(raw_url: &str) -> Self {
        let path = extract_path(raw_url);
        let normalized = path.trim_end_matches('/');
        if normalized.is_empty() || normalized == "/files" {
            let mut query = btdefrag_web_types::LibraryQuery::default();
            if let Some((_, params)) = raw_url
                .split('#')
                .next()
                .unwrap_or_default()
                .split_once('?')
            {
                for (key, value) in url::form_urlencoded::parse(params.as_bytes()) {
                    match &*key {
                        "folder" => query.folder = value.into_owned(),
                        "q" => query.q = value.into_owned(),
                        "after" => query.after = value.into_owned(),
                        "before" => query.before = value.into_owned(),
                        _ => {}
                    }
                }
            }
            return Self::browse(query);
        }
        if let Some(hash) = normalized.strip_prefix("/files/").and_then(FileHash::parse) {
            return Self::FileDetail(hash);
        }
        if normalized == "/torrents" {
            return Self::Dashboard;
        }
        if normalized == "/settings" {
            return Self::Settings;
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

    pub fn browse(query: btdefrag_web_types::LibraryQuery) -> Self {
        if query == Default::default() {
            Self::Files
        } else {
            Self::Browse(query)
        }
    }
    pub fn library_query(&self) -> Option<btdefrag_web_types::LibraryQuery> {
        match self {
            Self::Files => Some(Default::default()),
            Self::Browse(q) => Some(q.clone()),
            _ => None,
        }
    }
    pub fn scan_window(mut path: String, after: Option<i64>) -> String {
        if let Some(id) = after {
            path.push(if path.contains('?') { '&' } else { '?' });
            path.push_str(&format!("scan_after={id}"));
        }
        path
    }

    pub fn library_path(base: &str, q: &btdefrag_web_types::LibraryQuery) -> String {
        let mut form = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in [
            ("folder", &q.folder),
            ("q", &q.q),
            ("after", &q.after),
            ("before", &q.before),
        ] {
            if !value.is_empty() {
                form.append_pair(key, value);
            }
        }
        let params = form.finish();
        if params.is_empty() {
            base.to_owned()
        } else {
            format!("{base}?{params}")
        }
    }
    pub fn canonical_path(&self) -> String {
        match self {
            Self::Files => "/files".into(),
            Self::Browse(q) => Self::library_path("/files", q),
            Self::FileDetail(hash) => hash.detail_path(),
            Self::Dashboard => "/torrents".to_owned(),
            Self::TorrentDetail(hash) => hash.detail_path(),
            Self::Settings => "/settings".to_owned(),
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

fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    let needle = needle.trim();
    if needle.is_empty() {
        return true;
    }
    haystack
        .to_ascii_lowercase()
        .contains(&needle.to_ascii_lowercase())
}

/// Percent-encodes a query parameter value using RFC 3986 unreserved bytes.
pub fn encode_query_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(hex_upper(byte >> 4));
            out.push(hex_upper(byte & 0x0f));
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        10..=15 => (b'A' + (nibble - 10)) as char,
        _ => '0',
    }
}

/// Builds the upload endpoint path with an optional percent-encoded `data_directory` query param.
pub fn upload_torrent_path(data_directory: Option<&str>) -> String {
    match data_directory.map(str::trim).filter(|s| !s.is_empty()) {
        Some(dir) => format!(
            "/api/torrents/upload?data_directory={}",
            encode_query_component(dir)
        ),
        None => "/api/torrents/upload".to_owned(),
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
    AddMagnet {
        uri: String,
        data_directory: Option<String>,
    },
    CancelMagnet(InfoHashHex),
    UploadTorrent {
        filename: String,
        bytes: Vec<u8>,
        data_directory: Option<String>,
    },
    CancelScan {
        id: i64,
        lease: i64,
    },
    PauseScan {
        id: i64,
        lease: i64,
    },
    RetryScanReads {
        id: i64,
        lease: i64,
    },
    ResumeScan {
        id: i64,
        lease: i64,
    },
    ScanDirectory {
        path: String,
        include_dotfiles: bool,
    },
    StartTorrent(InfoHashHex),
    StopTorrent(InfoHashHex),
    PauseFile(FileId),
    ResumeFile(FileId),
    CancelDownload(DownloadId),
    SaveTrackerListUrls(Vec<String>),
    RefreshTrackerLists,
}

impl ActionKind {
    pub fn key(&self) -> ActionKey {
        match self {
            Self::DetachFile(id) => id.detach_key(),
            Self::UnregisterFile(id) => id.unregister_key(),
            Self::DetachTorrentFile { hash, file_id } => file_id.torrent_detach_key(hash),
            Self::DownloadFile { hash, file_index } => file_index.download_key(hash),
            Self::AddMagnet { .. } => ActionKey::new("add-magnet"),
            Self::CancelMagnet(hash) => hash.cancel_magnet_key(),
            Self::UploadTorrent { .. } => ActionKey::new("upload-torrent"),
            Self::CancelScan { id, .. } => ActionKey::new(format!("cancel-scan-{id}")),
            Self::PauseScan { id, .. } => ActionKey::new(format!("pause-scan-{id}")),
            Self::RetryScanReads { .. } | Self::ResumeScan { .. } | Self::ScanDirectory { .. } => {
                ActionKey::new("scan-directory")
            }
            Self::StartTorrent(hash) => hash.start_key(),
            Self::StopTorrent(hash) => hash.stop_key(),
            Self::PauseFile(id) => id.pause_key(),
            Self::ResumeFile(id) => id.resume_key(),
            Self::CancelDownload(id) => id.cancel_key(),
            Self::SaveTrackerListUrls(_) | Self::RefreshTrackerLists => {
                ActionKey::new("tracker-settings")
            }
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
            Self::AddMagnet { .. } => ("POST", "/api/torrents/magnet".to_owned()),
            Self::CancelMagnet(hash) => ("DELETE", hash.cancel_magnet_path()),
            Self::UploadTorrent { data_directory, .. } => {
                ("POST", upload_torrent_path(data_directory.as_deref()))
            }
            Self::CancelScan { id, lease } => {
                ("POST", format!("/api/scans/{id}/cancel?lease={lease}"))
            }
            Self::PauseScan { id, lease } => {
                ("POST", format!("/api/scans/{id}/pause?lease={lease}"))
            }
            Self::RetryScanReads { id, lease } => (
                "POST",
                format!("/api/scans/{id}/resume?lease={lease}&retry_reads=true"),
            ),
            Self::ResumeScan { id, lease } => {
                ("POST", format!("/api/scans/{id}/resume?lease={lease}"))
            }
            Self::ScanDirectory { .. } => ("POST", "/api/scan".to_owned()),
            Self::StartTorrent(hash) => ("POST", hash.start_path()),
            Self::StopTorrent(hash) => ("POST", hash.stop_path()),
            Self::PauseFile(id) => ("POST", id.pause_path()),
            Self::ResumeFile(id) => ("POST", id.resume_path()),
            Self::CancelDownload(id) => ("POST", id.cancel_path()),
            Self::SaveTrackerListUrls(_) => ("PUT", "/api/settings/trackers".to_owned()),
            Self::RefreshTrackerLists => ("POST", "/api/settings/trackers/refresh".to_owned()),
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
    matched_files: u64,
    tracked_torrents: u64,
    seeding_torrents: u64,
    active_downloads: u64,
    paused_files: u64,
    resolving_magnets: u64,
}

impl DashboardStatsData {
    pub fn new(
        managed_files: u64,
        matched_files: u64,
        tracked_torrents: u64,
        seeding_torrents: u64,
        active_downloads: u64,
        paused_files: u64,
        resolving_magnets: u64,
    ) -> Self {
        Self {
            managed_files,
            matched_files,
            tracked_torrents,
            seeding_torrents,
            active_downloads,
            paused_files,
            resolving_magnets,
        }
    }

    pub fn matched_files(&self) -> u64 {
        self.matched_files
    }
    pub fn files_note(&self) -> Option<String> {
        let mut parts = Vec::new();
        if self.matched_files > 0 {
            parts.push(format!("{} matched", self.matched_files));
        }
        if self.paused_files > 0 {
            parts.push(format!("{} paused", self.paused_files));
        }
        (!parts.is_empty()).then(|| parts.join(" \u{00b7} "))
    }

    pub fn torrents_note(&self) -> Option<String> {
        (self.resolving_magnets > 0).then(|| format!("{} resolving", self.resolving_magnets))
    }

    pub fn cards(&self) -> [(String, &'static str, Option<String>); 4] {
        [
            (
                self.managed_files.to_string(),
                "scanned files",
                self.files_note(),
            ),
            (
                self.tracked_torrents.to_string(),
                "tracked torrents",
                self.torrents_note(),
            ),
            (self.seeding_torrents.to_string(), "seeding", None),
            (self.active_downloads.to_string(), "active downloads", None),
        ]
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanStatusItem {
    pub pipeline: Option<btdefrag_web_types::ScanPipeline>,
    pub active: bool,
    pub phase: String,
    pub path: String,
    pub files_found: u64,
    pub files_registered: u64,
    pub files_skipped: u64,
    pub current_path: String,
    pub rates: Option<btdefrag_web_types::ScanRates>,
    pub errors: Vec<String>,
    pub error: Option<String>,
}

impl ScanStatusItem {
    pub fn stages(&self) -> Vec<(&'static str, String)> {
        let Some(p) = self.pipeline.as_ref().filter(|_| self.active) else {
            return Vec::new();
        };
        let with_age = |detail: String, ms: u64| {
            if ms >= 5000 {
                format!("{detail} · no output for {}s", ms / 1000)
            } else {
                detail
            }
        };
        let discovery = if p.discovery_complete {
            "Complete"
        } else if self.phase == "walking" {
            "Starting"
        } else {
            "Searching"
        };
        let mut discovery = format!("{discovery} · {} found", self.files_found);
        if !p.discovery_complete
            && let Some(step) = p.discovery_step
        {
            use btdefrag_web_types::DiscoveryStep;
            discovery.push_str(match step {
                DiscoveryStep::Restoring => " · loading checkpoint",
                DiscoveryStep::Frontier => " · loading next directory",
                DiscoveryStep::Enumerating => " · reading directory",
                DiscoveryStep::WaitingForWriter => " · waiting for database writer",
                DiscoveryStep::OpeningTransaction => " · opening write transaction",
                DiscoveryStep::Saving => " · saving discoveries",
                DiscoveryStep::Unknown => "",
            });
        }
        let pending = self.files_found.saturating_sub(p.prepared);
        let mut preparation = if p.preparation_complete {
            "Complete".to_owned()
        } else if pending == 0 && !p.discovery_complete {
            "Waiting for files".to_owned()
        } else {
            format!("{} active · {pending} unfinished", p.active_jobs)
        };
        if p.preparation_bytes > 0 {
            preparation.push_str(&format!(" · {}", ByteSize::new(p.preparation_bytes as i64)));
        }
        if p.capacity_waiters > 0 {
            preparation.push_str(&format!(
                " · {} waiting for hash capacity",
                p.capacity_waiters
            ));
        }
        if let Some(age) = p.oldest_job_ms
            && age >= 1000
        {
            preparation.push_str(&format!(" · oldest job {}s", age / 1000));
        }
        let mut registration = if p.registration_complete {
            "Complete".to_owned()
        } else if p.pending_edits && p.edits.is_none() {
            format!("{} pending · edits queued", p.pending_registration)
        } else if p.pending_registration > 0 {
            format!("{} pending", p.pending_registration)
        } else if p.preparation_complete {
            "Finishing".to_owned()
        } else {
            "Waiting for hashes".to_owned()
        };
        if p.registration_bytes > 0 {
            registration.push_str(&format!(
                " · {}",
                ByteSize::new(p.registration_bytes as i64)
            ));
        }
        if let Some(age) = p.oldest_receipt_ms
            && age >= 1000
        {
            registration.push_str(&format!(" · oldest {}s", age / 1000));
        }
        use btdefrag_web_types::{AdditionStep, EditStep};
        if let Some(step) = p.additions {
            registration.push_str(match step {
                AdditionStep::Loading => " · loading additions",
                AdditionStep::WaitingForWriter => " · additions waiting for database writer",
                AdditionStep::OpeningTransaction => " · opening write transaction",
                AdditionStep::Registering => " · saving additions",
            });
        }
        if let Some(step) = p.edits {
            registration.push_str(match step {
                EditStep::Loading => " · loading edits",
                EditStep::Sending => " · waiting to send edits",
                EditStep::Queued => " · edits waiting for catalog",
                EditStep::Applying => " · catalog applying edits",
            });
        }
        let matching = if self.phase == "reconciling" {
            use btdefrag_web_types::MatchStep;
            let mut detail = "Checking torrent matches".to_owned();
            if let Some(m) = p.matching {
                detail = match m.step {
                    MatchStep::Preparing => "Preparing file matches".into(),
                    MatchStep::Snapshot => "Loading candidates".into(),
                    MatchStep::Relocating => "Checking moved files".into(),
                    MatchStep::Comparing => "Comparing candidates".into(),
                    MatchStep::Revalidating => "Rechecking changed candidates".into(),
                    MatchStep::Publishing => "Saving match results".into(),
                    MatchStep::Memberships => format!(
                        "Reconciling file links · {} batches checked",
                        m.membership_pages
                    ),
                    MatchStep::VerificationQueue => "Loading verification queue".into(),
                    MatchStep::Verifying => "Verifying pieces".into(),
                    MatchStep::Retrying => "Retrying verification".into(),
                    MatchStep::Finishing => "Finishing scan".into(),
                    MatchStep::Unknown => detail,
                };
                if m.attempt > 1 {
                    detail.push_str(&format!(" · match attempt {}", m.attempt));
                }
                if m.checks > 0 {
                    detail.push_str(&format!(" · {} checks finished", m.checks));
                }
                if m.retries > 0 {
                    detail.push_str(&format!(" · {} verification retries", m.retries));
                }
                if p.last_progress_ms_ago >= 5000 {
                    detail.push_str(&format!(
                        " · last update {}s ago",
                        p.last_progress_ms_ago / 1000
                    ));
                }
            }
            format!("{detail} · {}s total", p.reconciliation_ms / 1000)
        } else if p.early_pages > 0 {
            format!("{} early batches checked", p.early_pages)
        } else {
            "Waiting for matches".to_owned()
        };
        vec![
            ("Discovery", with_age(discovery, p.discovery_idle_ms)),
            ("Hashing", with_age(preparation, p.preparation_idle_ms)),
            (
                "Registration",
                with_age(registration, p.registration_idle_ms),
            ),
            ("Reconciliation", matching),
        ]
    }

    pub fn failure_line(&self) -> Option<String> {
        let f = self.pipeline.as_ref()?.failures?;
        let reasons = [
            (f.discovery, "discovery"),
            (f.exhausted_reads, "read retry limit"),
            (f.preparation, "other preparation"),
            (f.registration, "registration"),
            (f.reconciliation, "reconciliation"),
        ];
        let counts = reasons
            .into_iter()
            .filter(|(n, _)| *n > 0)
            .map(|(n, label)| format!("{label}: {n}"))
            .collect::<Vec<_>>();
        (!counts.is_empty()).then(|| format!("Failed · {}", counts.join(" · ")))
    }

    pub fn activity_line(&self) -> Option<String> {
        let p = self.pipeline.as_ref()?;
        let seconds = p.elapsed_ms / 1000;
        let mut line = format!(
            "{}:{:02}:{:02} elapsed",
            seconds / 3600,
            seconds / 60 % 60,
            seconds % 60
        );
        if self.active && p.last_progress_ms_ago >= 5000 {
            line.push_str(&format!(
                " · no counter change for {}s",
                p.last_progress_ms_ago / 1000
            ));
        }
        if p.retries > 0 || p.pending_retries > 0 {
            line.push_str(&format!(
                " · {} retries, {} waiting",
                p.retries, p.pending_retries
            ));
        }
        if p.errors > 0 && self.active {
            line.push_str(&format!(" · {} errors", p.errors));
        }
        Some(line)
    }

    pub fn progress_fraction(&self) -> Option<f32> {
        if self.active
            && self
                .pipeline
                .as_ref()
                .is_some_and(|p| !p.discovery_complete || p.registration_complete)
        {
            return None;
        }
        if self.phase == "registering" && self.files_found > 0 {
            let done = self.files_registered + self.files_skipped;
            Some((done as f64 / self.files_found as f64).clamp(0.0, 1.0) as f32)
        } else if self.phase == "reconciling" || self.phase == "done" {
            Some(1.0)
        } else {
            None
        }
    }

    pub fn throughput(&self) -> Option<String> {
        let rates = self.rates.as_ref()?;
        if self.phase != "registering" || rates.elapsed_ms < 1000 {
            return None;
        }
        let seconds = rates.elapsed_ms as f64 / 1000.0;
        let mib = rates.bytes_hashed as f64 / 1048576.0 / seconds;
        let files = (self.files_registered + self.files_skipped) as f64 / seconds;
        let remaining = ByteSize::new(rates.bytes_remaining as i64);
        let mut line = format!("{mib:.1} MiB/s · {files:.1} files/s · {remaining} remaining");
        if self
            .pipeline
            .as_ref()
            .is_some_and(|p| !p.discovery_complete || p.last_progress_ms_ago >= 5000)
        {
            return Some(format!("{mib:.1} MiB/s · {files:.1} files/s average"));
        }
        if rates.bytes_processed > 0 && rates.bytes_remaining > 0 {
            let minutes = (seconds * rates.bytes_remaining as f64
                / rates.bytes_processed as f64
                / 60.)
                .ceil() as u64;
            line.push_str(&format!(" · ETA {}h {:02}m", minutes / 60, minutes % 60));
        }
        Some(line)
    }

    pub fn phase_label(&self) -> &'static str {
        match self.phase.as_str() {
            "walking" => "Walking directory\u{2026}",
            "registering" if self.pipeline.is_some() => "Scanning",
            "registering" => "Hashing files\u{2026}",
            "reconciling" => "Matching against v1/v2 torrents\u{2026}",
            "cancelled" => "Scan cancelled",
            "paused" => "Scan paused",
            "done" => "Scan complete",
            "error" => "Scan failed",
            _ => "Scanning",
        }
    }

    pub fn summary_line(&self) -> String {
        if let Some(ref err) = self.error {
            return err.clone();
        }
        let processed = self.files_registered + self.files_skipped;
        match self.phase.as_str() {
            "cancelled" => "Checkpoint discarded. Registered files were kept.".into(),
            "paused" => "Progress saved. File sharing is unchanged.".into(),
            "walking" => format!("Scanning {}", self.path),
            "registering" => format!(
                "{processed}/{} files ({} new, {} unchanged)",
                self.files_found, self.files_registered, self.files_skipped
            ),
            "reconciling" => format!(
                "Checking {} scanned file(s) against registered torrents",
                self.files_found
            ),
            "done" => {
                let mut base = format!(
                    "{} found \u{00b7} {} newly indexed \u{00b7} {} unchanged",
                    self.files_found, self.files_registered, self.files_skipped
                );
                if !self.errors.is_empty() {
                    base.push_str(&format!(
                        " \u{00b7} {} error(s)",
                        self.pipeline
                            .as_ref()
                            .map_or(self.errors.len() as u64, |p| p.errors)
                    ));
                }
                base
            }
            _ => self.path.clone(),
        }
    }
}

impl From<ScanStatusSummary> for ScanStatusItem {
    fn from(wire: ScanStatusSummary) -> Self {
        Self {
            pipeline: wire.pipeline,
            active: wire.active,
            phase: wire.phase,
            path: wire.path,
            files_found: wire.files_found,
            files_registered: wire.files_registered,
            files_skipped: wire.files_skipped,
            current_path: wire.current_path,
            rates: wire.rates,
            errors: wire.errors,
            error: wire.error,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct DownloadItem {
    pub sha256: Option<FileHash>,
    pub download_id: DownloadId,
    pub target_path: String,
    pub status: DownloadStatus,
    pub progress_pct: f64,
    pub bytes_verified: ByteSize,
    pub bytes_total: ByteSize,
    pub source_count: i32,
    pub peers_connected: u32,
}

impl Eq for DownloadItem {}

impl DownloadItem {
    pub fn display_name(&self) -> &str {
        self.target_path
            .rsplit(['/', '\\'])
            .find(|seg| !seg.is_empty())
            .unwrap_or(&self.target_path)
    }

    pub fn progress_fraction(&self) -> f32 {
        (self.progress_pct / 100.0).clamp(0.0, 1.0) as f32
    }

    pub fn progress_text(&self) -> String {
        format!("{:.1}%", self.progress_pct.clamp(0.0, 100.0))
    }

    pub fn progress_summary(&self) -> String {
        format!(
            "{} — {} / {}",
            self.progress_text(),
            self.bytes_verified,
            self.bytes_total
        )
    }

    pub fn matches_query(&self, query: &str) -> bool {
        self.sha256
            .as_ref()
            .is_some_and(|h| contains_ignore_ascii_case(h.full(), query))
            || contains_ignore_ascii_case(&self.target_path, query)
            || contains_ignore_ascii_case(self.status.label(), query)
            || contains_ignore_ascii_case(&self.download_id.to_string(), query)
    }
}

impl From<DownloadSummary> for DownloadItem {
    fn from(wire: DownloadSummary) -> Self {
        let computed_pct = if wire.progress_pct > 0.0 || wire.target_size <= 0 {
            wire.progress_pct
        } else {
            (wire.bytes_verified as f64 / wire.target_size as f64) * 100.0
        };
        Self {
            sha256: wire.sha256.as_deref().and_then(FileHash::parse),
            download_id: DownloadId::new(wire.download_id),
            target_path: wire.target_path,
            status: DownloadStatus::parse(&wire.state),
            progress_pct: computed_pct.clamp(0.0, 100.0),
            bytes_verified: ByteSize::new(wire.bytes_verified),
            bytes_total: ByteSize::new(wire.target_size),
            source_count: wire.source_count,
            peers_connected: wire.peers_connected,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TorrentSummaryItem {
    pub info_hash: InfoHashHex,
    pub name: String,
    pub status: TorrentStatus,
    pub meta_version: TorrentMetaVersion,
    pub pieces: PieceRatio,
    has_published_pieces: bool,
    pub uploaded: ByteSize,
    pub peer_count: i64,
    contributing_files: u64,
    downloading_files: u64,
    download_progress: Option<ProgressRatio>,
    pub status_detail: Option<String>,
}

impl TorrentSummaryItem {
    pub fn has_active_downloads(&self) -> bool {
        self.downloading_files > 0
    }

    pub fn progress(&self) -> (f32, String) {
        match self.download_progress {
            Some(ratio) => (
                ratio.fraction(),
                format!("Download {}", ratio.percent_text()),
            ),
            None => (self.pieces.fraction(), self.pieces.percent_text()),
        }
    }

    pub fn files_summary(&self) -> (String, bool) {
        if let Some(ref detail) = self.status_detail {
            return (detail.clone(), false);
        }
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

    pub fn can_stop(&self) -> bool {
        self.status == TorrentStatus::Seeding
    }

    pub fn can_start(&self) -> bool {
        matches!(
            self.status,
            TorrentStatus::Stopped | TorrentStatus::Registered
        ) && self.has_published_pieces
    }

    pub fn can_cancel_magnet(&self) -> bool {
        self.status.is_pending_magnet()
    }

    pub fn matches_query(&self, query: &str) -> bool {
        contains_ignore_ascii_case(&self.name, query)
            || contains_ignore_ascii_case(self.info_hash.full(), query)
            || contains_ignore_ascii_case(self.status.label(), query)
            || (self.meta_version.is_known()
                && contains_ignore_ascii_case(self.meta_version.label(), query))
            || self
                .status_detail
                .as_deref()
                .is_some_and(|detail| contains_ignore_ascii_case(detail, query))
    }
}

impl From<TorrentSummary> for TorrentSummaryItem {
    fn from(wire: TorrentSummary) -> Self {
        Self {
            info_hash: InfoHashHex::new(wire.info_hash),
            name: wire.name,
            status: TorrentStatus::parse(&wire.state),
            meta_version: TorrentMetaVersion::parse(&wire.meta_version),
            pieces: PieceRatio::new(
                wire.have_pieces.saturating_add(wire.staged_pieces),
                wire.total_pieces,
            ),
            has_published_pieces: wire.have_pieces > 0,
            uploaded: ByteSize::new(wire.uploaded),
            peer_count: wire.peer_count,
            contributing_files: wire.contributing_files,
            downloading_files: wire.downloading_files,
            download_progress: wire
                .download_progress
                .map(|p| ProgressRatio::new(p.bytes_verified, p.total_bytes)),
            status_detail: wire.status_detail,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TorrentRefItem {
    pub peer_count: i64,
    pub uploaded: ByteSize,
    pub info_hash: InfoHashHex,
    pub name: String,
    pub status: TorrentStatus,
    pub meta_version: TorrentMetaVersion,
    pub file_index: FileIndex,
    pub path_in_torrent: String,
    pub torrent_file_size: ByteSize,
    pub pieces: PieceRatio,
}

impl TorrentRefItem {
    pub fn accessible_label(&self) -> String {
        format!("{} ({})", self.name, self.info_hash.full())
    }

    pub fn is_partial(&self) -> bool {
        self.pieces.is_partial()
    }
}

impl From<FileTorrentRef> for TorrentRefItem {
    fn from(wire: FileTorrentRef) -> Self {
        Self {
            peer_count: wire.peer_count,
            uploaded: ByteSize::new(wire.uploaded),
            info_hash: InfoHashHex::new(wire.info_hash),
            name: wire.name,
            status: TorrentStatus::parse(&wire.state),
            meta_version: TorrentMetaVersion::parse(&wire.meta_version),
            file_index: FileIndex::new(wire.file_index),
            path_in_torrent: wire.path_in_torrent,
            torrent_file_size: ByteSize::new(wire.torrent_file_size),
            pieces: PieceRatio::new(wire.have_pieces, wire.total_pieces),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManagedFileItem {
    pub sha256: Option<FileHash>,
    pub id: FileId,
    pub size: ByteSize,
    pub paused: bool,
    pub paths: Vec<String>,
    pub torrents: Vec<TorrentRefItem>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FileViewData {
    pub file: ManagedFileItem,
    pub locations: Vec<btdefrag_web_types::LocationSnapshot>,
    pub size: i64,
}
impl From<btdefrag_web_types::FileDetailSnapshot> for FileViewData {
    fn from(wire: btdefrag_web_types::FileDetailSnapshot) -> Self {
        Self {
            size: wire.file.size,
            file: wire.file.into(),
            locations: wire.locations,
        }
    }
}

impl ManagedFileItem {
    pub fn display_name(&self) -> String {
        self.paths
            .first()
            .and_then(|p| p.rsplit(['/', '\\']).next())
            .map(str::to_owned)
            .or_else(|| self.torrents.first().map(|t| t.path_in_torrent.clone()))
            .unwrap_or_else(|| format!("File #{}", self.id))
    }
    pub fn is_partial(&self) -> bool {
        !self.paused && self.torrents.iter().any(TorrentRefItem::is_partial)
    }

    pub fn matches_query(&self, query: &str) -> bool {
        self.sha256
            .as_ref()
            .is_some_and(|h| contains_ignore_ascii_case(h.full(), query))
            || contains_ignore_ascii_case(&self.id.to_string(), query)
            || self
                .paths
                .iter()
                .any(|p| contains_ignore_ascii_case(p, query))
            || self.torrents.iter().any(|t| {
                contains_ignore_ascii_case(&t.name, query)
                    || contains_ignore_ascii_case(t.info_hash.full(), query)
                    || contains_ignore_ascii_case(&t.path_in_torrent, query)
                    || (t.meta_version.is_known()
                        && contains_ignore_ascii_case(t.meta_version.label(), query))
            })
            || (self.is_partial() && contains_ignore_ascii_case("partial", query))
    }
}

impl From<ManagedFileSummary> for ManagedFileItem {
    fn from(wire: ManagedFileSummary) -> Self {
        Self {
            sha256: FileHash::parse(&wire.sha256),
            id: FileId::new(wire.id),
            size: ByteSize::new(wire.size),
            paused: wire.paused,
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
    pub unfinished_scans: btdefrag_web_types::ScanRunPage,
    pub stats: DashboardStatsData,
    pub torrents: Vec<TorrentSummaryItem>,
    pub files: Vec<ManagedFileItem>,
    pub downloads: Vec<DownloadItem>,
    pub scan: Option<ScanStatusItem>,
}

impl DashboardViewData {
    pub fn from_wire(wire: DashboardSnapshot) -> Arc<Self> {
        Arc::new(Self {
            stats: DashboardStatsData::new(
                wire.stats.managed_files,
                wire.stats.matched_files,
                wire.stats.tracked_torrents,
                wire.stats.seeding_torrents,
                wire.stats.active_downloads,
                wire.stats.paused_files,
                wire.stats.resolving_magnets,
            ),
            torrents: wire
                .torrents
                .into_iter()
                .map(TorrentSummaryItem::from)
                .collect(),
            files: wire.files.into_iter().map(ManagedFileItem::from).collect(),
            downloads: wire.downloads.into_iter().map(DownloadItem::from).collect(),
            scan: wire.scan.map(ScanStatusItem::from),
            unfinished_scans: wire.unfinished_scans,
        })
    }

    pub fn has_active_downloads(&self) -> bool {
        self.downloads.iter().any(|d| d.status.is_active())
    }

    pub fn has_active_scan(&self) -> bool {
        self.scan.as_ref().is_some_and(|s| s.active)
    }

    pub fn has_resolving_magnets(&self) -> bool {
        self.torrents.iter().any(|t| t.status.is_resolving())
    }

    pub fn filter_count(&self, filter: TransferFilter) -> usize {
        self.torrents
            .iter()
            .filter(|t| filter.matches_torrent(t))
            .count()
            + self
                .downloads
                .iter()
                .filter(|d| filter.matches_download(d))
                .count()
            + self.files.iter().filter(|f| filter.matches_file(f)).count()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContributingFileItem {
    pub sha256: Option<FileHash>,
    pub file_id: FileId,
    pub file_index: FileIndex,
    pub path_in_torrent: String,
    pub size: ByteSize,
    pub pieces: PieceRatio,
    pub paused: bool,
    pub disk_paths: Vec<String>,
}

impl From<ContributingFileDetail> for ContributingFileItem {
    fn from(wire: ContributingFileDetail) -> Self {
        Self {
            sha256: FileHash::parse(&wire.sha256),
            file_id: FileId::new(wire.file_id),
            file_index: FileIndex::new(wire.file_index),
            path_in_torrent: wire.path_in_torrent,
            size: ByteSize::new(wire.size),
            pieces: PieceRatio::new(wire.have_pieces, wire.total_pieces),
            paused: wire.paused,
            disk_paths: wire.disk_paths,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownloadingFileItem {
    pub download_id: DownloadId,
    pub file_index: FileIndex,
    pub path_in_torrent: String,
    pub size: ByteSize,
    pub status: DownloadStatus,
    pub bytes_downloaded: ByteSize,
    pub bytes_verified: ByteSize,
    pub progress: ProgressRatio,
    pub peers_connected: u32,
}

impl From<DownloadingFileDetail> for DownloadingFileItem {
    fn from(wire: DownloadingFileDetail) -> Self {
        Self {
            download_id: DownloadId::new(wire.download_id),
            file_index: FileIndex::new(wire.file_index),
            path_in_torrent: wire.path_in_torrent,
            size: ByteSize::new(wire.size),
            status: DownloadStatus::parse(&wire.state),
            bytes_downloaded: ByteSize::new(wire.bytes_downloaded),
            bytes_verified: ByteSize::new(wire.bytes_verified),
            progress: ProgressRatio::new(wire.bytes_verified, wire.total_size),
            peers_connected: wire.peers_connected,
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
    pub meta_version: TorrentMetaVersion,
    pub pieces: PieceRatio,
    has_published_pieces: bool,
    pub uploaded: ByteSize,
    pub peer_count: i64,
    pub piece_length: ByteSize,
    pub total_size: ByteSize,
    pub trackers: Vec<String>,
    pub tracked_files: Vec<ContributingFileItem>,
    pub downloading_files: Vec<DownloadingFileItem>,
    pub inactive_files: Vec<InactiveFileItem>,
    pub status_detail: Option<String>,
}

impl TorrentDetailViewData {
    pub fn from_wire(wire: TorrentDetailSnapshot) -> Arc<Self> {
        Arc::new(Self {
            info_hash: InfoHashHex::new(wire.info_hash),
            name: wire.name,
            status: TorrentStatus::parse(&wire.state),
            meta_version: TorrentMetaVersion::parse(&wire.meta_version),
            pieces: PieceRatio::new(
                wire.have_pieces.saturating_add(wire.staged_pieces),
                wire.total_pieces,
            ),
            has_published_pieces: wire.have_pieces > 0,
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
            status_detail: wire.status_detail,
        })
    }

    pub fn has_active_downloads(&self) -> bool {
        self.downloading_files.iter().any(|d| d.status.is_active())
    }

    pub fn is_resolving_magnet(&self) -> bool {
        self.status.is_resolving()
    }

    pub fn can_cancel_magnet(&self) -> bool {
        self.status.is_pending_magnet()
    }

    pub fn can_stop(&self) -> bool {
        self.status == TorrentStatus::Seeding
    }

    pub fn can_start(&self) -> bool {
        matches!(
            self.status,
            TorrentStatus::Stopped | TorrentStatus::Registered
        ) && self.has_published_pieces
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrackerListSourceItem {
    pub url: String,
    pub tracker_count: usize,
    pub last_error: Option<String>,
    pub last_fetched_at: Option<String>,
}

impl From<TrackerListSourceStatus> for TrackerListSourceItem {
    fn from(wire: TrackerListSourceStatus) -> Self {
        Self {
            url: wire.url,
            tracker_count: wire.tracker_count,
            last_error: wire.last_error,
            last_fetched_at: wire.last_fetched_at,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrackerListSettingsViewData {
    pub urls: Vec<String>,
    pub active_tracker_count: usize,
    pub trackers: Vec<String>,
    pub sources: Vec<TrackerListSourceItem>,
    pub last_refreshed_at: Option<String>,
}

impl TrackerListSettingsViewData {
    pub fn from_wire(wire: TrackerListSettingsSnapshot) -> Arc<Self> {
        Arc::new(Self {
            urls: wire.urls,
            active_tracker_count: wire.active_tracker_count,
            trackers: wire.trackers,
            sources: wire
                .sources
                .into_iter()
                .map(TrackerListSourceItem::from)
                .collect(),
            last_refreshed_at: wire.last_refreshed_at,
        })
    }
}
