// CQRS command definitions for the seeding coordinator.
//
// All mutation operations flow as messages through a channel to the
// SeedingLoop actor, which owns the mutable state (active_swarms, etc.).

use std::path::PathBuf;

use anyhow::Result;
use tokio::sync::{mpsc, oneshot};

use btdefrag_proto::btdefrag::{AddTorrentProgress, ScanProgress};

use crate::swarm::catalog::{AddTorrentResult, AttachResult, DetachResult, FillFileResult};

/// A managed file named by its database id or by a disk path.
#[derive(Debug, PartialEq, Eq)]
pub enum FileRef {
    Id(i64),
    Path(PathBuf),
}

impl FileRef {
    /// Prefer a nonzero id. An empty path with no id is not a file.
    pub fn from_request(file_id: i64, file_path: &str) -> Result<Self, &'static str> {
        if file_id != 0 {
            Ok(Self::Id(file_id))
        } else if !file_path.is_empty() {
            Ok(Self::Path(PathBuf::from(file_path)))
        } else {
            Err("file_id or file_path required")
        }
    }
}

/// Commands that mutate seeding state. Each variant carries a oneshot sender
/// for the reply so the API handler can await the result.
pub enum Command {
    AddTorrent {
        torrent_path: String,
        data_directory: Option<String>,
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
        file: FileRef,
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

#[cfg(test)]
mod tests {
    use super::FileRef;

    #[test]
    fn file_ref_accepts_an_id_or_a_path() {
        assert_eq!(FileRef::from_request(4, "unused"), Ok(FileRef::Id(4)));
        assert_eq!(
            FileRef::from_request(0, "a/b"),
            Ok(FileRef::Path("a/b".into()))
        );
        assert_eq!(
            FileRef::from_request(0, ""),
            Err("file_id or file_path required")
        );
    }
}
