// CQRS command definitions for the seeding coordinator.
//
// All mutation operations flow as messages through a channel to the
// SeedingLoop actor, which owns the mutable state (active_swarms, etc.).

use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use anyhow::Result;
use tokio::sync::{mpsc, oneshot};

use btdefrag_proto::btdefrag::AddTorrentProgress;

pub use crate::db::own::discovery::PendingScan;
use crate::storage::resolve::CandidateReads;
use crate::storage::scan::{ScanProgress, ScanResult};
use crate::swarm::catalog::{AddTorrentResult, AttachResult, DetachResult, FillFileResult};
use crate::torrent::Metainfo;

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

/// Atomic one-way transition gate between pending-magnet cancellation and
/// durable catalog registration. Exactly one side wins.
#[derive(Clone, Debug)]
pub struct RegistrationGate(Arc<AtomicU8>);

impl Default for RegistrationGate {
    fn default() -> Self {
        Self::new()
    }
}

impl RegistrationGate {
    const PENDING: u8 = 0;
    const REGISTERING: u8 = 1;
    const CANCELLED: u8 = 2;

    pub fn new() -> Self {
        Self(Arc::new(AtomicU8::new(Self::PENDING)))
    }

    /// Attempt to claim registration ownership before durable DB writes start.
    pub fn try_begin_registration(&self) -> bool {
        self.0
            .compare_exchange(
                Self::PENDING,
                Self::REGISTERING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub(super) fn admitted(&self) -> bool {
        self.0.load(Ordering::Acquire) == Self::REGISTERING
    }

    /// Attempt to cancel before registration begins. Returns `false` if
    /// registration has already been admitted by `SeedingLoop`.
    pub fn try_cancel(&self) -> bool {
        match self.0.compare_exchange(
            Self::PENDING,
            Self::CANCELLED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => true,
            Err(Self::CANCELLED) => true,
            Err(_) => false,
        }
    }
}

/// Reserve manifest capacity before entering the common command channel.
/// Waiting uploads cannot occupy the actor's control or scan intake.
#[derive(Clone)]
pub struct CommandQueue {
    tx: mpsc::Sender<Command>,
    slots: Arc<tokio::sync::Semaphore>,
    attachments: Arc<tokio::sync::Semaphore>,
}

impl CommandQueue {
    pub fn channel(capacity: usize) -> (Self, mpsc::Receiver<Command>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            Self {
                tx,
                slots: Arc::new(tokio::sync::Semaphore::new(capacity)),
                attachments: Arc::new(tokio::sync::Semaphore::new(1)),
            },
            rx,
        )
    }

    pub async fn send(&self, command: Command) -> Result<(), mpsc::error::SendError<Command>> {
        self.tx.send(command).await
    }

    // Serialize explicit imports at the producer. A second caller cannot
    // occupy the shared queue while its predecessor is checking candidates.
    pub async fn attachment_reply(
        &self,
    ) -> (AttachmentReply, oneshot::Receiver<Result<AttachResult>>) {
        let slot = self
            .attachments
            .clone()
            .acquire_owned()
            .await
            .expect("attachment semaphore is never closed");
        WorkReply::channel(slot)
    }

    pub async fn manifest_reply(
        &self,
    ) -> (ManifestReply, oneshot::Receiver<Result<AddTorrentResult>>) {
        let slot = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .expect("manifest semaphore is never closed");
        WorkReply::channel(slot)
    }

    /// Web batches can retry a full queue without holding an open HTTP request.
    pub(crate) fn try_manifest_reply(
        &self,
    ) -> Option<(ManifestReply, oneshot::Receiver<Result<AddTorrentResult>>)> {
        self.slots
            .clone()
            .try_acquire_owned()
            .ok()
            .map(WorkReply::channel)
    }
}

/// Capacity follows the work, not the caller. A disconnected client must
/// not free a slot while its admitted search is still running.
pub struct WorkReply<T> {
    tx: oneshot::Sender<Result<T>>,
    admitted: Option<oneshot::Sender<Arc<CandidateReads>>>,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

pub type ManifestReply = WorkReply<AddTorrentResult>;
pub type AttachmentReply = WorkReply<AttachResult>;
impl<T> WorkReply<T> {
    fn channel(slot: tokio::sync::OwnedSemaphorePermit) -> (Self, oneshot::Receiver<Result<T>>) {
        let (tx, rx) = oneshot::channel();
        (
            Self {
                tx,
                admitted: None,
                _slot: slot,
            },
            rx,
        )
    }

    pub fn send(self, result: Result<T>) -> Result<(), Result<T>> {
        self.tx.send(result)
    }
}

impl ManifestReply {
    pub(crate) fn with_admission(mut self) -> (Self, oneshot::Receiver<Arc<CandidateReads>>) {
        let (tx, rx) = oneshot::channel();
        self.admitted = Some(tx);
        (self, rx)
    }

    pub(crate) fn admitted(mut self, reads: Arc<CandidateReads>) -> Self {
        if let Some(tx) = self.admitted.take() {
            let _ = tx.send(reads);
        }
        self
    }
}

/// Commands that mutate seeding state. Each variant carries a oneshot sender
/// for the reply so the API handler can await the result.
pub enum Command {
    AddTorrent {
        torrent_path: String,
        data_directory: Option<String>,
        progress_tx: mpsc::Sender<AddTorrentProgress>,
        reply: ManifestReply,
    },
    RegisterMetainfo {
        meta: Box<Metainfo>,
        data_directory: Option<String>,
        preferred_topic: Option<[u8; 20]>,
        gate: RegistrationGate,
        reply: ManifestReply,
    },
    AttachPaths {
        info_hash: [u8; 20],
        paths: Vec<String>,
        reply: AttachmentReply,
    },
    DetachPaths {
        info_hash: Option<[u8; 20]>,
        paths: Vec<String>,
        reply: oneshot::Sender<Result<DetachResult>>,
    },
    StartTorrent {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Result<()>>,
    },
    StopTorrent {
        info_hash: [u8; 20],
        reply: oneshot::Sender<Result<()>>,
    },
    StopFile {
        disk_path: String,
        reply: oneshot::Sender<Result<Vec<String>>>,
    },
    ResumeFile {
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
    StopScan {
        action: crate::storage::scan::ScanStop,
        id: i64,
        lease: i64,
        reply: oneshot::Sender<Result<()>>,
    },
    ResumeScan {
        pending: PendingScan,
        progress_tx: mpsc::Sender<ScanProgress>,
        reply: oneshot::Sender<Result<ScanResult>>,
    },
    Scan {
        paths: Vec<String>,
        include_dotfiles: bool,
        fast: bool,
        /// The gRPC response includes every path; web scans only need counts.
        include_paths: bool,
        progress_tx: mpsc::Sender<ScanProgress>,
        reply: oneshot::Sender<Result<ScanResult>>,
    },
    FillFile {
        target_path: String,
        source_info_hash: [u8; 20],
        source_file_index: i32,
        reply: oneshot::Sender<Result<FillFileResult>>,
    },
    /// Promote or refresh seeding swarms for torrents whose downloaded files
    /// were just published.
    SeedPublished {
        topic: [u8; 20],
        pieces: std::ops::RangeInclusive<u32>,
    },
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
