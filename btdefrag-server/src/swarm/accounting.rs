//! BEP 3 measures bytes received separately from verified data still needed.
//! One account per live swarm. A file can have several consumers, but a
//! boundary piece, reused range or restored version is never counted twice.
use super::live::LivePeers;
use crate::db::own::{OwnDb, Payload, TorrentActivity};
use crate::protocol::peer::PeerEvent;
use chrono::{DateTime, Utc};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

/// One checkpoint per swarm. SQLite gets deltas, while tracker announces
/// use the running totals for this session only.
#[derive(Default)]
pub(super) struct Activity {
    current: TorrentActivity,
    saved: TorrentActivity,
    http_uploaded: u64,
}

impl Activity {
    pub(super) fn observe(&mut self, live: &LivePeers, event: &PeerEvent) {
        self.observe_at(live, event, Utc::now());
    }

    fn observe_at(&mut self, live: &LivePeers, event: &PeerEvent, at: DateTime<Utc>) {
        if live.observe(event) {
            self.current.last_seeder_seen_at = self.current.last_seeder_seen_at.max(Some(at));
        }
        if let PeerEvent::BlockUploaded { bytes, .. } = event {
            self.current.uploaded.record(u64::from(*bytes), at);
        }
    }

    /// A shutdown or tracker change can win select! with completed
    /// uploads and peer inventories still in the queue.
    pub(super) fn drain(&mut self, live: &LivePeers, events: &mut mpsc::Receiver<PeerEvent>) {
        for _ in 0..events.len() {
            if let Ok(event) = events.try_recv() {
                self.observe(live, &event);
            }
        }
    }

    /// After the swarm closes its command channels, peers completing an
    /// accepted request can still report the send. Wait for their event
    /// senders to close, bounded so a stalled socket cannot hold up stop.
    pub(super) async fn finish(&mut self, live: &LivePeers, mut events: mpsc::Receiver<PeerEvent>) {
        let reports = async {
            while let Some(event) = events.recv().await {
                self.observe(live, &event);
            }
        };
        if tokio::time::timeout(Duration::from_secs(1), reports)
            .await
            .is_err()
        {
            events.close();
            self.drain(live, &mut events);
        }
        live.clear();
    }

    pub(super) fn uploaded(&self) -> u64 {
        self.current.uploaded.bytes
    }

    /// HTTP may serve several ranges while this actor is busy. The watch
    /// channel coalesces notifications without losing any of their bytes.
    pub(super) fn http(&mut self, total: u64) {
        self.current
            .uploaded
            .record(total - self.http_uploaded, Utc::now());
        self.http_uploaded = total;
    }

    pub(super) fn pending(&self) -> bool {
        self.current != self.saved
    }

    pub(super) async fn flush(&mut self, db: &OwnDb, hash: &[u8; 20], account: Option<&Account>) {
        if let Some(account) = account {
            // One account per source swarm, including web seeds. File
            // subscriptions can overlap or reuse data from another source.
            self.current.downloaded = account.0.borrow().downloaded;
        }
        if let Err(error) = self.current.save(db, hash, &mut self.saved).await {
            log::warn!(
                "could not save activity for {}: {error:#}",
                hex::encode(hash)
            );
        }
    }
}

#[derive(Clone)]
pub(super) struct Account(watch::Sender<Ledger>);

#[derive(Default)]
struct Ledger {
    downloaded: Payload,
    missing: u64,
    files: HashSet<i64>,
    // Only open temporary outputs need per-job bookkeeping. A closed,
    // unpublished output can no longer contribute its verified bytes.
    partial: HashMap<i64, HashMap<i64, u64>>,
    fresh: bool,
}

impl Ledger {
    fn keep(&mut self, offset: i64, bytes: u64, fresh: bool) {
        if bytes > 0 && self.files.insert(offset) {
            self.partial.remove(&offset);
            self.missing = self.missing.saturating_sub(bytes);
            self.fresh |= fresh;
        }
    }

    fn snapshot(&self) -> Announce {
        // Independent temporary versions can overlap. Count only the
        // best available copy of each file until one is published.
        let temporary: u64 = self
            .partial
            .values()
            .filter_map(|jobs| jobs.values().max())
            .sum();
        Announce {
            downloaded: self.downloaded.bytes,
            left: self.missing.saturating_sub(temporary),
            completed: self.fresh && self.missing == 0,
        }
    }
}

pub(super) struct Announce {
    pub(super) downloaded: u64,
    pub(super) left: u64,
    pub(super) completed: bool,
}

pub(super) struct Progress(watch::Receiver<Ledger>);

impl Progress {
    pub(super) fn observe(&mut self) -> Announce {
        self.0.borrow_and_update().snapshot()
    }

    pub(super) async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.0.changed().await
    }
}

impl Account {
    pub(super) fn new(payload: u64) -> Self {
        Self(
            watch::channel(Ledger {
                missing: payload,
                ..Default::default()
            })
            .0,
        )
    }

    pub(super) fn progress(&self) -> Progress {
        Progress(self.0.subscribe())
    }

    pub(super) fn received(&self, count: u64) {
        self.received_at(count, Utc::now());
    }

    fn received_at(&self, count: u64, at: DateTime<Utc>) {
        self.0
            .send_modify(|ledger| ledger.downloaded.record(count, at));
    }

    pub(super) fn restored(&self, offset: i64, count: u64) {
        self.0
            .send_modify(|ledger| ledger.keep(offset, count, false));
    }

    pub(super) fn published(&self, offset: i64, count: u64) {
        self.0
            .send_modify(|ledger| ledger.keep(offset, count, true));
    }

    pub(super) fn verified(&self, offset: i64, job: i64, count: u64) {
        self.0.send_if_modified(|ledger| {
            !ledger.files.contains(&offset)
                && ledger.partial.entry(offset).or_default().insert(job, count) != Some(count)
        });
    }

    pub(super) fn close(&self, offset: i64, job: i64) {
        self.0.send_if_modified(|ledger| {
            let Some(jobs) = ledger.partial.get_mut(&offset) else {
                return false;
            };
            let changed = jobs.remove(&job).is_some();
            if jobs.is_empty() {
                ledger.partial.remove(&offset);
            }
            changed
        });
    }
}

#[cfg(test)]
mod activity;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_and_preexisting_files_never_signal_completion() {
        let empty = Account::new(0);
        empty.published(0, 0);
        assert!(!empty.progress().observe().completed);

        let resumed = Account::new(4);
        resumed.restored(0, 0);
        resumed.restored(0, 4);
        resumed.published(0, 4);
        let state = resumed.progress().observe();
        assert_eq!((state.left, state.downloaded), (0, 0));
        assert!(!state.completed);
    }

    #[test]
    fn partial_versions_are_released_on_abort_and_replaced_on_publication() {
        let account = Account::new(7);
        let mut reports = account.progress();
        account.published(0, 0);
        account.verified(0, 1, 3);
        account.verified(0, 2, 2);
        account.verified(4, 3, 1);
        assert_eq!(reports.observe().left, 3);
        account.close(0, 1);
        assert_eq!(reports.observe().left, 4);
        account.published(0, 3);
        account.published(0, 3);
        account.verified(0, 2, 3);
        account.close(0, 2);
        assert_eq!(reports.observe().left, 3);
        account.verified(4, 3, 4);
        assert!(!reports.observe().completed);
        account.close(4, 3);
        assert_eq!(reports.observe().left, 4);
        account.published(4, 4);
        let state = reports.observe();
        assert_eq!((state.left, state.downloaded), (0, 0));
        assert!(state.completed);
    }

    #[tokio::test]
    async fn cancellation_does_not_leave_a_ready_notification() {
        let mut reports = Account::new(5).progress();
        assert!(reports.changed().await.is_err());
    }
}
