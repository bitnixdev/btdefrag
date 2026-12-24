//! Live upload authority belongs to a file subscription, not a pathname.
//! Readers can outlive a subscription but cannot authorize stale reads.
use super::{DownloadSource, PieceProof};
use crate::{
    bep::bep_0003::{bitfield::Bitfield, piece::BLOCK_SIZE},
    storage::layout::upload::Witnesses,
};
use anyhow::{Context, Result, ensure};
use std::{collections::HashMap, fs::File, os::unix::fs::FileExt, sync::Arc};
use tokio::sync::watch;

struct Piece {
    job: i64,
    source: Arc<DownloadSource>,
    file: Arc<File>,
    // Neither file alone can reproduce a piece straddling two files.
    // Retain the verified assembly only for these edge pieces.
    boundary: Option<Arc<Vec<u8>>>,
}

struct Inventory {
    bits: Bitfield,
    pieces: HashMap<u32, Vec<Arc<Piece>>>,
}

#[derive(Clone)]
pub(crate) struct Staged {
    inventory: Arc<watch::Sender<Inventory>>,
    recent: Arc<Witnesses>,
}
impl Staged {
    pub(crate) fn new(count: u32) -> Self {
        Self {
            inventory: Arc::new(
                watch::channel(Inventory {
                    bits: Bitfield::empty(count),
                    pieces: HashMap::new(),
                })
                .0,
            ),
            recent: Arc::default(),
        }
    }
    pub(super) fn include_in(&self, union: &mut [u8]) {
        let current = self.inventory.borrow();
        for (byte, held) in union.iter_mut().zip(current.bits.as_bytes()) {
            *byte |= held;
        }
    }

    pub(super) fn offer(
        &self,
        job: i64,
        index: u32,
        source: Arc<DownloadSource>,
        file: Arc<File>,
        boundary: Option<Arc<Vec<u8>>>,
    ) {
        self.inventory.send_if_modified(|current| {
            let entries = current.pieces.entry(index).or_default();
            if entries.iter().any(|p| p.job == job) {
                return false;
            }
            entries.push(Arc::new(Piece {
                job,
                source,
                file,
                boundary,
            }));
            current.bits.mark(index)
        });
    }
    pub(super) fn revoke(&self, job: i64) {
        self.inventory.send_if_modified(|current| {
            let mut changed = false;
            current.pieces.retain(|&index, entries| {
                entries.retain(|p| p.job != job);
                if entries.is_empty() {
                    current.bits.clear(index);
                    changed = true;
                }
                !entries.is_empty()
            });
            changed
        });
    }
    pub(crate) fn subscribe(&self, v2: bool) -> Subscription {
        Subscription {
            inventory: self.inventory.subscribe(),
            authority: Arc::downgrade(&self.inventory),
            recent: self.recent.clone(),
            v2,
        }
    }
}

pub(crate) struct Subscription {
    inventory: watch::Receiver<Inventory>,
    authority: std::sync::Weak<watch::Sender<Inventory>>,
    recent: Arc<Witnesses>,
    v2: bool,
}
impl Subscription {
    pub(crate) fn snapshot(&mut self) -> Bitfield {
        self.inventory.borrow_and_update().bits.clone()
    }
    pub(crate) async fn changed(&mut self) -> Option<Bitfield> {
        self.inventory.changed().await.ok()?;
        Some(self.snapshot())
    }
    pub(crate) async fn read(&self, index: u32, begin: u32, length: u32) -> Result<Vec<u8>> {
        let piece = self
            .inventory
            .borrow()
            .pieces
            .get(&index)
            .and_then(|v| v.first())
            .cloned()
            .context("piece withdrawn")?;
        let source = piece.source.clone();
        let full = source.map.piece_size(index);
        let wire = if self.v2 || matches!(source.proof, PieceProof::V2 { .. }) {
            full
        } else {
            source.map.piece_size_in(index, source.total_size)
        };
        let end = begin.checked_add(length).context("block overflow")?;
        ensure!(
            (1..=BLOCK_SIZE).contains(&length) && full <= wire && end <= wire,
            "invalid staged block"
        );
        let offset = source.map.file_slice(index).0.start;
        let input = piece.clone();
        let data = self
            .recent
            .read(
                index,
                wire,
                begin,
                length,
                move |start, len| {
                    let mut bytes = vec![0; len as usize];
                    // Only the v1 wire stream includes explicit trailing padding.
                    let n = full.saturating_sub(start).min(len) as usize;
                    if n > 0 {
                        if let Some(boundary) = &input.boundary {
                            bytes[..n]
                                .copy_from_slice(&boundary[start as usize..start as usize + n]);
                        } else {
                            input
                                .file
                                .read_exact_at(&mut bytes[..n], offset + u64::from(start))?;
                        }
                    }
                    Ok(bytes)
                },
                move |bytes| source.verifies(index, &bytes[..full as usize]),
            )
            .await
            .inspect_err(|_| {
                // Withdraw only the failing backing, never a sibling's verified
                // copy. A malformed range was already rejected above.
                if let Some(authority) = self.authority.upgrade() {
                    authority.send_if_modified(|current| {
                        let Some(entries) = current.pieces.get_mut(&index) else {
                            return false;
                        };
                        entries.retain(|entry| !Arc::ptr_eq(entry, &piece));
                        if !entries.is_empty() {
                            return false;
                        }
                        current.pieces.remove(&index);
                        current.bits.clear(index)
                    });
                }
            })?;
        ensure!(
            self.inventory.has_changed().is_ok()
                && self
                    .inventory
                    .borrow()
                    .pieces
                    .get(&index)
                    .is_some_and(|entries| entries.iter().any(|p| Arc::ptr_eq(p, &piece))),
            "staged upload revoked"
        );
        Ok(data)
    }
}
