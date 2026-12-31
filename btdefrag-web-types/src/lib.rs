use serde::{Deserialize, Serialize};

mod browse;
pub use browse::*;

/// Per-file limit shared by the web picker and the HTTP endpoint.
pub const MAX_TORRENT_UPLOAD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LibraryQuery {
    pub folder: String,
    pub q: String,
    pub after: String,
    pub before: String,
}

impl LibraryQuery {
    /// A short hexadecimal filename is still searchable without a qualifier.
    pub fn hash_prefix(&self) -> Option<&str> {
        hash_prefix(&self.q)
    }
}

fn hash_prefix(q: &str) -> Option<&str> {
    q.strip_prefix("sha256:")
        .or_else(|| (q.len() >= 8 && q.bytes().all(|b| b.is_ascii_hexdigit())).then_some(q))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LibraryPage {
    #[serde(default)]
    pub unfinished_scans: ScanRunPage,
    pub entries: Vec<LibraryEntry>,
    pub previous: Option<String>,
    pub next: Option<String>,
    pub scan: Option<ScanStatusSummary>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LibraryEntry {
    Folder {
        path: String,
    },
    File {
        path: String,
        sha256: String,
        size: i64,
        paused: bool,
        locations: i64,
        swarms: i64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivitySnapshot {
    #[serde(default)]
    pub default_download_dir: Option<String>,
    #[serde(default)]
    pub uploads: Vec<UploadActivity>,
    pub unfinished_scans: ScanRunPage,
    pub pending: Vec<TorrentSummary>,
    pub downloads: Vec<DownloadSummary>,
    pub scan: Option<ScanStatusSummary>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadActivity {
    pub info_hash: String,
    pub name: String,
    pub phase: UploadPhase,
    #[serde(default)]
    pub checks: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadPhase {
    Queued,
    Matching,
    Waiting,
    Confirming,
    Verifying,
    Complete,
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DashboardSnapshot {
    #[serde(default)]
    pub unfinished_scans: ScanRunPage,
    pub stats: DashboardStats,
    pub torrents: Vec<TorrentSummary>,
    pub files: Vec<ManagedFileSummary>,
    pub downloads: Vec<DownloadSummary>,
    #[serde(default)]
    pub scan: Option<ScanStatusSummary>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DashboardStats {
    pub managed_files: u64,
    #[serde(default)]
    pub matched_files: u64,
    pub tracked_torrents: u64,
    pub seeding_torrents: u64,
    pub active_downloads: u64,
    pub paused_files: u64,
    #[serde(default)]
    pub resolving_magnets: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DownloadSummary {
    #[serde(default)]
    pub sha256: Option<String>,
    pub download_id: i64,
    pub target_path: String,
    pub target_size: i64,
    pub state: String,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
    pub progress_pct: f64,
    pub source_count: i32,
    pub peers_connected: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DownloadProgress {
    pub bytes_verified: i64,
    pub total_bytes: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TorrentSummary {
    pub info_hash: String,
    pub name: String,
    pub state: String,
    #[serde(default)]
    pub meta_version: String,
    pub have_pieces: u64,
    /// Authenticated live offers not already counted in have_pieces.
    #[serde(default)]
    pub staged_pieces: u64,
    pub total_pieces: u64,
    pub uploaded: i64,
    pub peer_count: i64,
    pub contributing_files: u64,
    pub downloading_files: u64,
    #[serde(default)]
    pub download_progress: Option<DownloadProgress>,
    #[serde(default)]
    pub status_detail: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ManagedFileSummary {
    #[serde(default)]
    pub sha256: String,
    pub id: i64,
    pub size: i64,
    pub paused: bool,
    pub paths: Vec<String>,
    pub torrents: Vec<FileTorrentRef>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FileDetailSnapshot {
    pub file: ManagedFileSummary,
    pub locations: Vec<LocationSnapshot>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LocationSnapshot {
    pub path: String,
    pub state: LocationState,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocationState {
    Present(u64),
    Missing,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FileTorrentRef {
    #[serde(default)]
    pub peer_count: i64,
    #[serde(default)]
    pub uploaded: i64,
    pub info_hash: String,
    pub name: String,
    pub state: String,
    #[serde(default)]
    pub meta_version: String,
    #[serde(default)]
    pub file_index: i32,
    #[serde(default)]
    pub path_in_torrent: String,
    #[serde(default)]
    pub torrent_file_size: i64,
    #[serde(default)]
    pub have_pieces: u64,
    #[serde(default)]
    pub total_pieces: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TorrentDetailSnapshot {
    pub info_hash: String,
    pub name: String,
    pub state: String,
    #[serde(default)]
    pub meta_version: String,
    pub have_pieces: u64,
    /// Authenticated live offers not already counted in have_pieces.
    #[serde(default)]
    pub staged_pieces: u64,
    pub total_pieces: u64,
    pub uploaded: i64,
    pub peer_count: i64,
    pub piece_length: i64,
    pub total_size: i64,
    pub trackers: Vec<String>,
    pub tracked_files: Vec<ContributingFileDetail>,
    pub downloading_files: Vec<DownloadingFileDetail>,
    pub inactive_files: Vec<InactiveFileDetail>,
    #[serde(default)]
    pub status_detail: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContributingFileDetail {
    #[serde(default)]
    pub sha256: String,
    pub file_id: i64,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
    pub have_pieces: u64,
    pub total_pieces: u64,
    pub paused: bool,
    pub disk_paths: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DownloadingFileDetail {
    pub download_id: i64,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
    pub state: String,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
    pub total_size: i64,
    pub peers_connected: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InactiveFileDetail {
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionOutcome {
    pub ok: bool,
    pub message: String,
}

/// Original indices in one registered torrent. The server chooses the paths.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadFilesRequest {
    pub file_indices: Vec<i32>,
}

/// A rejected batch. The same outcome fields remain readable by single-file clients.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadConflict {
    pub ok: bool,
    pub message: String,
    pub unavailable_indices: Vec<i32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AddMagnetRequest {
    pub uri: String,
    #[serde(default, alias = "output_directory")]
    pub data_directory: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AddMagnetOutcome {
    pub ok: bool,
    pub message: String,
    #[serde(default)]
    pub info_hash: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub download_ids: Vec<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UploadTorrentOutcome {
    pub ok: bool,
    pub message: String,
    pub info_hash: Option<String>,
    pub name: Option<String>,
    pub state: Option<String>,
    pub pieces_have: Option<u32>,
    pub pieces_total: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerListSourceStatus {
    pub url: String,
    pub tracker_count: usize,
    pub last_error: Option<String>,
    pub last_fetched_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerListSettingsSnapshot {
    pub urls: Vec<String>,
    pub active_tracker_count: usize,
    pub trackers: Vec<String>,
    pub sources: Vec<TrackerListSourceStatus>,
    pub last_refreshed_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateTrackerListSettingsRequest {
    pub urls: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanDirectoryRequest {
    pub path: String,
    #[serde(default)]
    pub include_dotfiles: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanRates {
    pub bytes_hashed: u64,
    pub bytes_remaining: u64,
    pub elapsed_ms: u64,
    pub bytes_processed: u64,
}

/// Unretired checkpoints, not a claim that a worker is currently running.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanRunPage {
    pub runs: Vec<ScanRun>,
    pub next: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanRun {
    #[serde(default)]
    pub exhausted_reads: bool,
    #[serde(default)]
    pub paused: bool,
    pub id: i64,
    pub lease: i64,
    pub first_root: String,
    pub root_count: u64,
    pub include_dotfiles: bool,
    pub discovery_pending: bool,
    pub registration_pending: bool,
    pub verification_pending: bool,
    pub recovery_issue: Option<ScanRootIssue>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanRootIssue {
    Unavailable,
    Changed,
    Incomplete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscoveryStep {
    Restoring,
    Frontier,
    Enumerating,
    WaitingForWriter,
    OpeningTransaction,
    Saving,
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdditionStep {
    Loading,
    WaitingForWriter,
    OpeningTransaction,
    Registering,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EditStep {
    Loading,
    Sending,
    Queued,
    Applying,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchStep {
    #[default]
    Preparing,
    Snapshot,
    Relocating,
    Comparing,
    Boundaries,
    Revalidating,
    Publishing,
    Memberships,
    VerificationQueue,
    Verifying,
    Retrying,
    Finishing,
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanMatching {
    pub step: MatchStep,
    pub attempt: u8,
    /// Completed candidate turns in this attempt, counted by path, including cached misses.
    #[serde(default)]
    pub candidates_checked: u64,
    #[serde(default)]
    pub candidates_total: u64,
    /// Workers holding a probe permit for this scan, excluding queued work.
    #[serde(default)]
    pub active_probes: u8,
    pub membership_pages: u64,
    /// Completed verification turns, not successful torrents or pieces.
    pub checks: u64,
    pub retries: u64,
}

/// Terminal outcomes for this scan, never pending retry attempts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanFailures {
    pub discovery: u64,
    pub exhausted_reads: u64,
    pub preparation: u64,
    pub registration: u64,
    pub reconciliation: u64,
}

impl ScanFailures {
    pub fn total(self) -> u64 {
        self.discovery
            + self.exhausted_reads
            + self.preparation
            + self.registration
            + self.reconciliation
    }
}

/// Current scan attempt, not cumulative across restarts. Preparation includes
/// cached identities and terminal failures. Pending counts include in-flight work.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanPipeline {
    pub lease: Option<i64>,
    pub run_id: Option<i64>,
    pub elapsed_ms: u64,
    pub last_progress_ms_ago: u64,
    /// Time since last observed output while the stage has work, not job age.
    pub discovery_idle_ms: u64,
    pub preparation_idle_ms: u64,
    pub registration_idle_ms: u64,
    pub reconciliation_ms: u64,
    pub matching: Option<ScanMatching>,
    pub discovery_complete: bool,
    pub discovery_step: Option<DiscoveryStep>,
    #[serde(default)]
    pub discovery_pages: u64,
    pub preparation_complete: bool,
    pub registration_complete: bool,
    pub reconciliation_complete: bool,
    pub prepared: u64,
    pub active_jobs: u64,
    /// Age since dispatch, including capacity waits and uncollected results.
    pub oldest_job_ms: Option<u64>,
    #[serde(default)]
    pub capacity_waiters: u64,
    pub pending_retries: u64,
    pub retries: u64,
    pub pending_registration: u64,
    /// Sum of discovery sizes, including entire in-flight files, not estimated I/O.
    #[serde(default)]
    pub preparation_bytes: u64,
    #[serde(default)]
    pub registration_bytes: u64,
    pub oldest_receipt_ms: Option<u64>,
    pub pending_edits: bool,
    pub additions: Option<AdditionStep>,
    pub edits: Option<EditStep>,
    pub early_pages: u64,
    pub failures: Option<ScanFailures>,
    pub errors: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanStatusSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<ScanPipeline>,
    pub active: bool,
    pub phase: String,
    pub path: String,
    pub files_found: u64,
    pub files_registered: u64,
    pub files_skipped: u64,
    pub current_path: String,
    #[serde(default)]
    pub rates: Option<ScanRates>,
    pub errors: Vec<String>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerListSettingsOutcome {
    pub ok: bool,
    pub message: String,
    pub settings: TrackerListSettingsSnapshot,
}
