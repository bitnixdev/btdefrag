// CQRS command definitions for the seeding coordinator.
//
// All mutation operations flow as messages through a channel to the
// CommandProcessor actor, which owns the mutable state (active_swarms, etc.).

use anyhow::Result;
use tokio::sync::{mpsc, oneshot};

use btdefrag_proto::btdefrag::{AddTorrentProgress, ScanProgress};

use crate::swarm::coordinator::{AddTorrentResult, AttachResult, DetachResult, FillFileResult};

/// Commands that mutate seeding state. Each variant carries a oneshot sender
/// for the reply so the API handler can await the result.
pub enum Command {
    AddTorrent {
        torrent_path: String,
        data_directory: String,
        progress_tx: mpsc::Sender<AddTorrentProgress>,
        reply: oneshot::Sender<Result<AddTorrentResult>>,
    },
    AttachPaths {
        info_hash: [u8; 20],
        paths: Vec<String>,
        reply: oneshot::Sender<Result<AttachResult>>,
    },
    DetachPaths {
        info_hash: Option<[u8; 20]>,
        paths: Vec<String>,
        reply: oneshot::Sender<Result<DetachResult>>,
    },
    StopTorrent {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Result<()>>,
    },
    StopFile {
        disk_path: String,
        reply: oneshot::Sender<Result<Vec<String>>>,
    },
    RemoveFile {
        disk_path: String,
        reply: oneshot::Sender<Result<Vec<String>>>,
    },
    UnregisterFile {
        file_id: i64,
        file_path: String,
        reply: oneshot::Sender<Result<(bool, String)>>,
    },
    Scan {
        paths: Vec<String>,
        include_dotfiles: bool,
        progress_tx: mpsc::Sender<ScanProgress>,
        reply: oneshot::Sender<Result<ScanCommandResult>>,
    },
    FillFile {
        target_path: String,
        source_info_hash: [u8; 20],
        source_file_index: i32,
        reply: oneshot::Sender<Result<FillFileResult>>,
    },
}

pub struct ScanCommandResult {
    pub files_found: u64,
    pub files_registered: u64,
    pub files_skipped: u64,
    pub errors: Vec<String>,
    pub file_paths: Vec<String>,
}
