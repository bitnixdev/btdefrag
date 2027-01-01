//! A Scan command owns one producer. Readers page committed observations;
//! notifications carry totals, never filenames or acknowledgements.
use std::{
    fs::Metadata,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::PathBuf,
};

use anyhow::{Context, Result};
use btdefrag_web_types::DiscoveryStep;
use futures::Stream;
use sqlx::QueryBuilder;
use tokio::sync::{mpsc, watch};
use walkdir::WalkDir;

use super::OwnDb;
use crate::storage::file_store::metadata_mtime_ns;

mod matches;
pub(crate) use matches::{EARLY_BYTES, MatchPage};
mod observation;
mod ready;
mod refresh;
pub(crate) use refresh::{Refresh, Samples, ScanSamples};
mod retries;
mod schedule;
pub(crate) use retries::{Retry, RetryQueue};
mod recovery;
pub(crate) use observation::{Claim, Digest, Observation};
pub(crate) use ready::Receipt;
pub use recovery::PendingScan;
pub(crate) use recovery::Resume;

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub(crate) struct CancellationBlocked;
impl std::fmt::Display for CancellationBlocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("This scan still protects files awaiting verification. Finish or resume it before discarding the checkpoint.")
    }
}
impl std::error::Error for CancellationBlocked {}

const PAGE: usize = 128;
const RECLAIM_PAGE: i64 = 1024;

enum Cleanup {
    Foreground,
    Background,
}

#[derive(Clone)]
pub(crate) struct Discovery {
    db: OwnDb,
    id: i64,
    lease: i64,
    pub(crate) fast: bool,
    include_dotfiles: bool,
    // Independent from the work watch: observing a writer wait should not
    // wake the job scheduler or publish an uncommitted page.
    walk_step: std::sync::Arc<std::sync::Mutex<DiscoveryStep>>,
    first_match: std::sync::Arc<tokio::sync::Notify>,
    matched_pages: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Totals {
    pub walk_errors: u64,
    pub pages: u64,
    pub files: u64,
    pub bytes: u64,
    pub(crate) latest: Option<i64>,
    pub(crate) complete: bool,
}

#[derive(Default)]
struct Batch {
    files: Vec<(String, Metadata)>,
    children: Vec<String>,
    errors: Vec<String>,
}

async fn ensure_lease(conn: &mut sqlx::SqliteConnection, id: i64, lease: i64) -> Result<()> {
    sqlx::query_scalar::<_, i64>("SELECT id FROM scan_runs WHERE id=? AND lease=? AND retired=0")
        .bind(id)
        .bind(lease)
        .fetch_optional(conn)
        .await?
        .context("scan lease superseded")?;
    Ok(())
}

fn scoped_paths(rows: Vec<(Vec<u8>, String)>) -> Result<Vec<([u8; 20], String)>> {
    rows.into_iter()
        .map(|(hash, path)| {
            let topic = hash
                .as_slice()
                .try_into()
                .context("invalid scan exclusion topic")?;
            Ok((topic, path))
        })
        .collect()
}

impl OwnDb {
    /// Startup also runs automatic library matching before scan replay.
    /// Retired runs awaiting bounded cleanup no longer constrain that search.
    pub(crate) async fn outstanding_detaches(&self) -> Result<Vec<([u8; 20], String)>> {
        scoped_paths(
            sqlx::query_as(
                "SELECT DISTINCT e.info_hash,e.path FROM scan_topic_exclusions e
             JOIN scan_runs r ON r.id=e.run_id WHERE r.retired=0",
            )
            .fetch_all(&self.pool)
            .await?,
        )
    }

    // Retirement already committed. A crash or failed page leaves the old
    // run invisible to recovery. The next discovery drains it before reuse.
    fn reclaim_later(&self, id: i64) {
        let db = self.clone();
        tokio::spawn(async move {
            if let Err(error) = db.reclaim_scan(id).await {
                log::warn!("retired scan {id} cleanup deferred to next scan: {error:#}");
            }
        });
    }

    /// A single cascading delete at library scale holds the SQLite writer for
    /// seconds. Take a new FIFO turn per page so file controls and background
    /// verification can write during cleanup, including on crash recovery.
    async fn reclaim_scan(&self, id: i64) -> Result<()> {
        for table in [
            "scan_observations",
            "scan_frontier",
            "scan_exclusions",
            "scan_topic_exclusions",
            "scan_refreshes",
            "scan_walk_errors",
        ] {
            let sql = format!(
                "DELETE FROM {table} WHERE rowid IN
                    (SELECT rowid FROM {table} WHERE run_id=? LIMIT ?)"
            );
            loop {
                let deleted = sqlx::query(&sql)
                    .bind(id)
                    .bind(RECLAIM_PAGE)
                    .execute(&mut *self.scan_writer().await?.conn)
                    .await?
                    .rows_affected();
                if deleted < RECLAIM_PAGE as u64 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        sqlx::query("DELETE FROM scan_runs WHERE id=? AND retired=1")
            .bind(id)
            .execute(&mut *self.scan_writer().await?.conn)
            .await?;
        Ok(())
    }

    // Retirement, not physical deletion, fences every producer. Never
    // discard the only evidence protecting a live binding, including
    // frozen additive stamps left by a rolled-back late withdrawal.
    pub(crate) async fn cancel_scan(&self, id: i64, lease: i64) -> Result<bool> {
        let mut writer = self.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let retired=sqlx::query("UPDATE scan_runs SET retired=1,lease=lease+1
            WHERE id=?1 AND lease=?2 AND retired=0
            AND NOT EXISTS(SELECT 1 FROM scan_refreshes WHERE run_id=?1)
            AND NOT EXISTS(SELECT 1 FROM scan_ready r WHERE r.run_id=?1 AND (
                EXISTS(SELECT 1 FROM torrent_files WHERE disk_path=r.canonical)
                OR EXISTS(SELECT 1 FROM file_locations fl JOIN torrent_files tf ON tf.disk_path=fl.path
                    WHERE fl.device=r.staged_device AND fl.inode=r.staged_inode)
                OR EXISTS(SELECT 1 FROM scan_guard_paths g JOIN torrent_files tf ON tf.disk_path=g.path
                    WHERE g.receipt=r.id)))")
            .bind(id).bind(lease).execute(&mut *tx).await?;
        if retired.rows_affected() == 0 {
            let current: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM scan_runs WHERE id=? AND lease=? AND retired=0)",
            )
            .bind(id)
            .bind(lease)
            .fetch_one(&mut *tx)
            .await?;
            if current {
                return Err(CancellationBlocked.into());
            }
            return Ok(false);
        }
        tx.commit().await?;
        drop(writer);
        self.reclaim_later(id);
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) async fn discovery(
        &self,
        paths: &[String],
        include_dotfiles: bool,
    ) -> Result<Discovery> {
        self.discovery_with_mode(paths, include_dotfiles, false)
            .await
    }

    /// Only the catalog's single active Scan may resume a matching request.
    pub(crate) async fn discovery_with_mode(
        &self,
        paths: &[String],
        include_dotfiles: bool,
        fast: bool,
    ) -> Result<Discovery> {
        for id in sqlx::query_scalar("SELECT id FROM scan_runs WHERE retired=1")
            .fetch_all(&self.pool)
            .await?
        {
            self.reclaim_scan(id).await?;
        }
        let mut roots: Vec<_> = paths
            .iter()
            .map(std::path::absolute)
            .collect::<std::io::Result<_>>()?;
        roots.sort();
        roots.dedup();
        let request = serde_json::to_string(&(&roots, include_dotfiles))?;
        // Stat outside the writer. Unreadable roots still go through the walker
        // for normal per-path error reporting, but cannot be resumed blindly.
        let mut identities = Vec::with_capacity(roots.len());
        for root in &roots {
            let identity = match tokio::fs::metadata(root).await {
                Ok(m) => Some((m.dev() as i64, m.ino() as i64)),
                Err(err) => {
                    log::debug!("cannot identify scan root: {err}");
                    None
                }
            };
            identities.push(identity);
        }
        let mut writer = self.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let (id, lease) = sqlx::query_as::<_, (i64, i64)>(
            "INSERT INTO scan_runs(request,fast) VALUES (?,?) ON CONFLICT(request) DO UPDATE
             SET lease=lease+1,recovery_issue=NULL,fast=excluded.fast
             WHERE retired=0 AND paused=0 RETURNING id,lease",
        )
        .bind(request)
        .bind(fast)
        .fetch_optional(&mut *tx)
        .await?
        .context("scan paused; resume the saved scan instead")?;
        for (root, identity) in roots.into_iter().zip(identities) {
            sqlx::query(
                "INSERT INTO scan_frontier(run_id, path, is_root, root_device, root_inode)
                         VALUES (?, ?, 1, ?, ?) ON CONFLICT(run_id, path) DO NOTHING",
            )
            .bind(id)
            .bind(root.to_str().context("non-UTF-8 scan root")?)
            .bind(identity.map(|(device, _)| device))
            .bind(identity.map(|(_, inode)| inode))
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(Discovery {
            db: self.clone(),
            id,
            lease,
            fast,
            first_match: Default::default(),
            matched_pages: Default::default(),
            walk_step: std::sync::Mutex::new(DiscoveryStep::Restoring).into(),
            include_dotfiles,
        })
    }
}

impl Batch {
    /// Enumerate a single directory. A replay can repeat this bounded work
    /// without replaying completed descendants or following a replaced symlink.
    fn enumerate(path: String, root: bool, hidden: bool, tx: mpsc::Sender<(Self, bool)>) {
        let mut batch = Self::default();
        for item in WalkDir::new(path).follow_root_links(root).max_depth(1) {
            match item {
                Err(e) => batch.errors.push(e.to_string()),
                Ok(e)
                    if !hidden && e.depth() != 0 && e.file_name().as_bytes().starts_with(b".") =>
                {
                    continue;
                }
                Ok(e) => {
                    let Some(path) = e.path().to_str() else {
                        batch
                            .errors
                            .push(format!("non-UTF-8 path: {}", e.path().display()));
                        continue;
                    };
                    if e.file_type().is_file() {
                        match e.metadata() {
                            Ok(meta) => batch.files.push((path.to_owned(), meta)),
                            Err(err) => batch.errors.push(err.to_string()),
                        }
                    } else if e.depth() != 0 && e.file_type().is_dir() {
                        batch.children.push(path.to_owned());
                    }
                }
            }
            if batch.files.len() + batch.children.len() + batch.errors.len() >= PAGE
                && tx
                    .blocking_send((std::mem::take(&mut batch), false))
                    .is_err()
            {
                return;
            }
        }
        let _ = tx.blocking_send((batch, true));
    }
}

impl Discovery {
    pub(crate) async fn cancel(&self, id: i64, lease: i64) -> Result<bool> {
        if self.id != id || self.lease != lease {
            return Ok(false);
        }
        self.db.cancel_scan(id, lease).await
    }

    pub(crate) fn lease(&self) -> i64 {
        self.lease
    }

    /// Commit the pause before cancelling producers. An already admitted
    /// writer can finish first; every later old-lease write must fail.
    pub(crate) async fn pause(&self, id: i64, lease: i64) -> Result<bool> {
        if self.id != id || self.lease != lease {
            return Ok(false);
        }
        let mut writer = self.db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let changed = sqlx::query(
            "UPDATE scan_runs SET paused=1,lease=lease+1
            WHERE id=? AND lease=? AND retired=0 AND paused=0
            AND EXISTS(SELECT 1 FROM scan_frontier WHERE run_id=scan_runs.id AND is_root=1)
            AND NOT EXISTS(SELECT 1 FROM scan_frontier WHERE run_id=scan_runs.id AND is_root=1
                AND (root_device IS NULL OR root_inode IS NULL))",
        )
        .bind(id)
        .bind(lease)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(changed.rows_affected() == 1)
    }

    pub(crate) fn walk_step(&self) -> DiscoveryStep {
        *self.walk_step.lock().expect("discovery step poisoned")
    }
    fn walking(&self, step: DiscoveryStep) {
        *self.walk_step.lock().expect("discovery step poisoned") = step;
    }

    pub(crate) fn progress(&self) -> (i64, u64) {
        (
            self.id,
            self.matched_pages
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    pub(crate) async fn detached_paths(&self) -> Result<Vec<([u8; 20], String)>> {
        let mut tx = self.db.pool.begin().await?;
        ensure_lease(&mut tx, self.id, self.lease).await?;
        let rows = sqlx::query_as::<_, (Vec<u8>, String)>(
            "SELECT info_hash,path FROM scan_topic_exclusions WHERE run_id=?",
        )
        .bind(self.id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        scoped_paths(rows)
    }

    // The snapshot used for ranking is not authority to bind. Recheck under
    // the same writer as the slot update, including after a lease takeover.
    pub(super) async fn ensure_binding(
        &self,
        conn: &mut sqlx::SqliteConnection,
        topic: &[u8],
        path: &str,
    ) -> Result<()> {
        sqlx::query_scalar::<_, i64>(
            "SELECT id FROM scan_runs WHERE id=?1 AND lease=?2 AND retired=0
             AND NOT EXISTS(SELECT 1 FROM scan_topic_exclusions
                 WHERE run_id=?1 AND info_hash=?3 AND (path=?4 OR instr(?4,path||'/')=1))
             AND NOT EXISTS(SELECT 1 FROM scan_exclusions
                 WHERE run_id=?1 AND subtree=0 AND path=?4)
             AND NOT EXISTS(SELECT 1 FROM scan_exclusions
                 WHERE run_id=?1 AND subtree=1 AND (path=?4 OR instr(?4,path||'/')=1))",
        )
        .bind(self.id)
        .bind(self.lease)
        .bind(topic)
        .bind(path)
        .fetch_optional(conn)
        .await?
        .context("scan lease superseded or path detached")?;
        Ok(())
    }

    async fn persist(&self, batch: Batch, finished: Option<i64>) -> Result<Totals> {
        self.walking(DiscoveryStep::WaitingForWriter);
        let mut writer = self.db.scan_writer().await?;
        self.walking(DiscoveryStep::OpeningTransaction);
        let mut tx = writer.begin().await?;
        self.walking(DiscoveryStep::Saving);
        ensure_lease(&mut tx, self.id, self.lease).await?;
        let mut added = Totals::default();
        if !batch.files.is_empty() {
            let mut query = QueryBuilder::new(
                "INSERT INTO scan_observations(run_id,path,device,inode,size,mtime_ns) ",
            );
            query.push_values(&batch.files, |mut row, (path, m)| {
                row.push_bind(self.id)
                    .push_bind(path)
                    .push_bind(m.dev() as i64)
                    .push_bind(m.ino() as i64)
                    .push_bind(m.len() as i64)
                    .push_bind(metadata_mtime_ns(m));
            });
            query.push(" ON CONFLICT(run_id,path) DO NOTHING RETURNING id,size");
            for (id, size) in query
                .build_query_as::<(i64, i64)>()
                .fetch_all(&mut *tx)
                .await?
            {
                added.latest = added.latest.max(Some(id));
                added.files += 1;
                added.bytes += size as u64;
            }
        }
        if !batch.children.is_empty() {
            let mut query = QueryBuilder::new("INSERT INTO scan_frontier(run_id,path,is_root) ");
            query.push_values(&batch.children, |mut row, path| {
                row.push_bind(self.id).push_bind(path).push_bind(false);
            });
            query
                .push(" ON CONFLICT(run_id,path) DO NOTHING")
                .build()
                .execute(&mut *tx)
                .await?;
        }
        for message in batch.errors {
            added.walk_errors +=
                sqlx::query("INSERT INTO scan_walk_errors VALUES (?,?) ON CONFLICT DO NOTHING")
                    .bind(self.id)
                    .bind(message)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
        }
        self.checkpoint_totals(&mut tx, added).await?;
        if let Some(dir) = finished {
            sqlx::query("UPDATE scan_frontier SET complete=1 WHERE run_id=? AND id=?")
                .bind(self.id)
                .bind(dir)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(added)
    }

    /// Only rows returned by INSERT count. Overlapping roots, a replayed
    /// directory and a rolled-back frontier update cannot inflate totals.
    async fn checkpoint_totals(
        &self,
        conn: &mut sqlx::SqliteConnection,
        added: Totals,
    ) -> Result<()> {
        let Some(latest) = added.latest else {
            return Ok(());
        };
        let result = sqlx::query(
            "UPDATE scan_runs SET observed_files=observed_files+?1,
                    observed_bytes=observed_bytes+?2, observed_through=?3
             WHERE id=?4 AND lease=?5 AND retired=0 AND (observed_through IS NULL OR observed_through<?3)",
        )
        .bind(i64::try_from(added.files)?)
        .bind(i64::try_from(added.bytes)?)
        .bind(latest)
        .bind(self.id)
        .bind(self.lease)
        .execute(conn)
        .await?;
        anyhow::ensure!(result.rows_affected() == 1, "scan totals superseded");
        Ok(())
    }

    async fn restored_totals(&self) -> Result<Totals> {
        // MAX alone is an endpoint seek on scan_observations_page. Combining
        // it with SUM and COUNT forced a full walk on every restart.
        let (files, bytes, through, latest, walk_errors) =
            sqlx::query_as::<_, (i64, i64, Option<i64>, Option<i64>, i64)>(
                "SELECT observed_files, observed_bytes, observed_through,
                    (SELECT max(id) FROM scan_observations WHERE run_id=?1),
                    (SELECT count(*) FROM scan_walk_errors WHERE run_id=?1)
             FROM scan_runs WHERE id=?1 AND lease=?2 AND retired=0",
            )
            .bind(self.id)
            .bind(self.lease)
            .fetch_optional(&self.db.pool)
            .await?
            .context("scan lease superseded")?;
        let mut totals = Totals {
            walk_errors: walk_errors as u64,
            latest,
            files: files as u64,
            bytes: bytes as u64,
            ..Totals::default()
        };
        if latest != through {
            // Older servers did not keep totals. Read any uncounted prefix
            // without holding the writer, then check the lease on publication.
            let (count, size) = sqlx::query_as::<_, (i64, i64)>(
                "SELECT count(*), coalesce(sum(size),0) FROM scan_observations
                 WHERE run_id=? AND id>? AND id<=?",
            )
            .bind(self.id)
            .bind(through.unwrap_or(0))
            .bind(latest)
            .fetch_one(&self.db.pool)
            .await?;
            let added = Totals {
                files: count as u64,
                bytes: size as u64,
                latest,
                ..Totals::default()
            };
            let mut writer = self.db.scan_writer().await?;
            let mut tx = writer.begin().await?;
            self.checkpoint_totals(&mut tx, added).await?;
            tx.commit().await?;
            totals.files += added.files;
            totals.bytes += added.bytes;
        }
        Ok(totals)
    }

    async fn walk(&self, tx: &watch::Sender<Totals>) -> Result<()> {
        // No jobs are visible until the initial totals are published.
        self.walking(DiscoveryStep::Restoring);
        self.prepare_retries().await?;
        let mut totals = self.restored_totals().await?;
        tx.send_replace(totals);
        self.walking(DiscoveryStep::Frontier);
        while let Some((dir, path, root)) = sqlx::query_as::<_,(i64,String,bool)>(
            "SELECT id,path,is_root FROM scan_frontier WHERE run_id=? AND complete=0 ORDER BY id LIMIT 1"
        ).bind(self.id).fetch_optional(&self.db.pool).await? {
            self.walking(DiscoveryStep::Enumerating);
            let (sender, mut batches) = mpsc::channel(2);
            let hidden = self.include_dotfiles;
            let task = tokio::task::spawn_blocking(move || Batch::enumerate(path, root, hidden, sender));
            while let Some((batch,last)) = batches.recv().await {
                let added = self.persist(batch, last.then_some(dir)).await?;
                totals.pages+=1;
                self.walking(DiscoveryStep::Enumerating);
                totals.latest = totals.latest.max(added.latest);
                totals.walk_errors+=added.walk_errors;
                totals.files += added.files;
                totals.bytes += added.bytes;
                tx.send_replace(totals);
            }
            task.await?;
            self.walking(DiscoveryStep::Frontier);
        }
        totals.complete = true;
        tx.send_replace(totals);
        Ok(())
    }

    pub(crate) fn start(
        &self,
    ) -> (
        watch::Receiver<Totals>,
        impl Stream<Item = Result<(PathBuf, u64, Option<Observation>)>> + Send + 'static,
    ) {
        let (tx, mut rx) = watch::channel(Totals::default());
        let producer = self.clone();
        let reader = self.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                result = producer.walk(&tx) => result,
                _ = tx.closed() => Ok(()),
            }
        });
        let progress = rx.clone();
        let stream = async_stream::try_stream! {
            let mut jobs=schedule::Jobs::new(reader);
            loop {
                let totals=*rx.borrow_and_update();
                if let Some(row)=jobs.next(totals).await? {
                    yield (PathBuf::from(&row.claim.path),row.observed_size as u64,Some(row));
                } else if rx.changed().await.is_err() {break;}
            }
            task.await??;
        };
        (progress, stream)
    }

    // Commit the lease fence before reporting completion, even when no
    // subsequent foreground write would wait for the RETURNING statement.
    async fn retire(&self) -> Result<Cleanup> {
        let mut writer = self.db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let deferred = sqlx::query_scalar::<_, bool>(
            // A missing path on replay must not retire the only durable read
            // guard for a still-bound file. Explicit detach removes the binding.
            "UPDATE scan_runs SET retired=1 WHERE id=? AND lease=? AND retired=0
             AND NOT EXISTS(SELECT 1 FROM scan_refreshes WHERE run_id=scan_runs.id)
             AND NOT EXISTS (
               SELECT 1 FROM scan_ready r JOIN scan_guard_paths g ON g.receipt=r.id
               JOIN torrent_files tf ON tf.disk_path=g.path WHERE r.run_id=scan_runs.id
             ) RETURNING fast=1 AND observed_files>? AND NOT EXISTS (
                 SELECT 1 FROM scan_ready WHERE run_id=scan_runs.id
             )",
        )
        .bind(self.id)
        .bind(self.lease)
        .bind(RECLAIM_PAGE)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(deferred) = deferred else {
            ensure_lease(&mut tx, self.id, self.lease).await?;
            let pending: i64 =
                sqlx::query_scalar("SELECT count(*) FROM scan_refreshes WHERE run_id=?")
                    .bind(self.id)
                    .fetch_one(&mut *tx)
                    .await?;
            anyhow::ensure!(
                pending == 0,
                "scan verification pending for {pending} topic(s); retry scan or restart"
            );
            anyhow::bail!("pending edits still guard bound paths");
        };
        tx.commit().await?;
        Ok(if deferred {
            Cleanup::Background
        } else {
            Cleanup::Foreground
        })
    }

    pub(crate) async fn finish(self) -> Result<Vec<String>> {
        let errors = sqlx::query_scalar("SELECT message FROM scan_walk_errors WHERE run_id=?")
            .bind(self.id)
            .fetch_all(&self.db.pool)
            .await?;
        // Only discard inert observations asynchronously. Staged receipts
        // can still carry path withdrawals, so drain those before returning.
        match self.retire().await? {
            Cleanup::Background => self.db.reclaim_later(self.id),
            Cleanup::Foreground => self.db.reclaim_scan(self.id).await?,
        }
        Ok(errors)
    }
}
