use std::{
    collections::HashMap,
    fs::Metadata,
    os::unix::fs::MetadataExt,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use tokio::sync::OnceCell;

use super::{FileDigest, Identity, ScanDigest, Stamp};
use crate::storage::capacity::IngestCapacity;

/// Per-scan, never a persistent source of identity. A link-count or ctime
/// change also separates reads even when an editor restores the old mtime.
#[derive(Hash, PartialEq, Eq)]
struct Link {
    stamp: Stamp,
    change: (i64, i64),
}

pub(crate) struct ScanHashes {
    capacity: IngestCapacity,
    bytes: AtomicU64,
    waiting: AtomicU64,
    links: Mutex<HashMap<Link, Arc<OnceCell<ScanDigest>>>>,
}

impl ScanHashes {
    pub(crate) fn new(capacity: IngestCapacity) -> Self {
        Self {
            capacity,
            bytes: AtomicU64::new(0),
            waiting: AtomicU64::new(0),
            links: Mutex::default(),
        }
    }

    pub(crate) fn counted_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn waiting_for_capacity(&self) -> u64 {
        self.waiting.load(Ordering::Relaxed)
    }

    async fn admission(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        struct Waiting<'a>(&'a AtomicU64);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let _waiting = Waiting(&self.waiting);
        self.capacity.hash().await
    }

    fn link(&self, stamp: Stamp, meta: &Metadata) -> Arc<OnceCell<ScanDigest>> {
        let key = Link {
            stamp,
            change: (meta.ctime(), meta.ctime_nsec()),
        };
        let mut links = self.links.lock().expect("scan links poisoned");
        if let Some(cell) = links.get(&key) {
            return cell.clone();
        }
        // Retain recent completions across registration batches without a
        // library-sized cache. At most one cell per active worker is pinned.
        if links.len() >= 256 {
            links.retain(|_, cell| Arc::strong_count(cell) > 1);
        }
        links.entry(key).or_default().clone()
    }
}

impl Identity {
    pub(super) async fn hash(
        canonical: PathBuf,
        stamp: Stamp,
        meta: &Metadata,
        scan: Option<Arc<ScanHashes>>,
    ) -> Result<Self> {
        let shared = scan
            .as_ref()
            .filter(|_| meta.nlink() > 1)
            .map(|scan| scan.link(stamp, meta));
        let read = async move {
            // Only the digest owner competes for CPU. Waiting aliases,
            // persisted hits and delayed retries occupy no permit.
            let permit = match &scan {
                Some(scan) => Some(scan.admission().await?),
                None => None,
            };
            // Dropping a JoinSet does not cancel a running blocking task.
            // Stop at a buffer boundary; keep its permit until the reader exits.
            let stop = tokio_util::sync::CancellationToken::new();
            let _cancel = stop.clone().drop_guard();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let (sha, root, size, inode, device, mtime) = FileDigest::new(&canonical)
                    .hash_until(scan.as_ref().map(|scan| &scan.bytes), || {
                        stop.is_cancelled()
                    })?;
                ensure!(
                    stamp
                        == Stamp {
                            size,
                            inode,
                            device,
                            mtime
                        },
                    std::io::Error::new(
                        std::io::ErrorKind::ResourceBusy,
                        format!("file changed before hashing: {}", canonical.display())
                    )
                );
                log::debug!("SHA-256 {} -> {}", canonical.display(), hex::encode(sha));
                Ok::<_, anyhow::Error>(ScanDigest { sha, root })
            })
            .await
            .context("hash worker failed")?
        };
        let Some(cell) = shared else {
            return Ok(Self::Hashed(read.await?));
        };
        // Failed reads do not poison other aliases. Each alias still has its
        // own registration claim, canonical path, and final metadata check.
        let mut owner = false;
        let digest = cell
            .get_or_try_init(|| {
                owner = true;
                read
            })
            .await?;
        Ok(if owner {
            Self::Hashed(*digest)
        } else {
            Self::Shared(*digest)
        })
    }
}
