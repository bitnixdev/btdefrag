use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DashboardSnapshot {
    pub stats: DashboardStats,
    pub torrents: Vec<TorrentSummary>,
    pub files: Vec<ManagedFileSummary>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DashboardStats {
    pub managed_files: u64,
    pub tracked_torrents: u64,
    pub seeding_torrents: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TorrentSummary {
    pub info_hash: String,
    pub name: String,
    pub state: String,
    pub have_pieces: u64,
    pub total_pieces: u64,
    pub uploaded: i64,
    pub peer_count: i64,
    pub contributing_files: u64,
    pub downloading_files: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ManagedFileSummary {
    pub id: i64,
    pub size: i64,
    pub paths: Vec<String>,
    pub torrents: Vec<FileTorrentRef>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FileTorrentRef {
    pub info_hash: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TorrentDetailSnapshot {
    pub info_hash: String,
    pub name: String,
    pub state: String,
    pub have_pieces: u64,
    pub total_pieces: u64,
    pub uploaded: i64,
    pub peer_count: i64,
    pub piece_length: i64,
    pub total_size: i64,
    pub trackers: Vec<String>,
    pub tracked_files: Vec<ContributingFileDetail>,
    pub downloading_files: Vec<DownloadingFileDetail>,
    pub inactive_files: Vec<InactiveFileDetail>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContributingFileDetail {
    pub file_id: i64,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
    pub have_pieces: u64,
    pub total_pieces: u64,
    pub disk_paths: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DownloadingFileDetail {
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
    pub total_size: i64,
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
