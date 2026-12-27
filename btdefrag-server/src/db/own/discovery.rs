//! A Scan command owns one producer. Readers page committed observations;
//! notifications carry totals, never filenames or acknowledgements.
use std::{
    fs::Metadata,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::PathBuf,
};

use anyhow::{Context, Result};
use futures::Stream;
use sqlx::QueryBuilder;
use tokio::sync::{mpsc, watch};
use walkdir::WalkDir;

use super::OwnDb;
use crate::storage::file_store::metadata_mtime_ns;

mod observation;
mod ready;
mod retries;
pub(crate) use retries::{Retry, RetryQueue};
mod recovery;
pub(crate) use observation::{Claim, Digest, Observation};
pub(crate) use ready::Receipt;
pub(crate) use recovery::PendingScan;

#[cfg(test)]
mod tests;

const PAGE: usize = 128;

#[derive(Clone)]
pub(crate) struct Discovery {
    db: OwnDb,
    id: i64,
    include_dotfiles: bool,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Totals {
    pub files: u64,
    pub bytes: u64,
}

#[derive(Default)]
struct Batch {
    files: Vec<(String, Metadata)>,
    children: Vec<String>,
    errors: Vec<String>,
}

impl OwnDb {
    /// A single cascading delete at library scale holds the SQLite writer for
    /// seconds. Release the writer after each page, even on crash recovery.
    async fn reclaim_scan(&self, id: i64) -> Result<()> {
        for table in [
            "scan_observations",
            "scan_frontier",
            "scan_exclusions",
            "scan_walk_errors",
        ] {
            let sql = format!(
                "DELETE FROM {table} WHERE rowid IN
                    (SELECT rowid FROM {table} WHERE run_id=? LIMIT 1024)"
            );
            while sqlx::query(&sql)
                .bind(id)
                .execute(&self.pool)
                .await?
                .rows_affected()
                == 1024
            {
                tokio::task::yield_now().await;
            }
        }
        sqlx::query("DELETE FROM scan_runs WHERE id=? AND retired=1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Only the catalog's single active Scan may resume a matching request.
    pub(crate) async fn discovery(
        &self,
        paths: &[String],
        include_dotfiles: bool,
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
        let mut tx = self.begin_scan_batch().await?;
        let id = sqlx::query_scalar(
            "INSERT INTO scan_runs(request) VALUES (?) ON CONFLICT(request) DO UPDATE SET request=excluded.request RETURNING id"
        ).bind(request).fetch_one(&mut *tx).await?;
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
    async fn persist(&self, batch: Batch, finished: Option<i64>) -> Result<Totals> {
        let mut tx = self.db.begin_scan_batch().await?;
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
            query.push(" ON CONFLICT(run_id,path) DO NOTHING RETURNING size");
            for size in query
                .build_query_scalar::<i64>()
                .fetch_all(&mut *tx)
                .await?
            {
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
            sqlx::query("INSERT INTO scan_walk_errors VALUES (?,?) ON CONFLICT DO NOTHING")
                .bind(self.id)
                .bind(message)
                .execute(&mut *tx)
                .await?;
        }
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

    async fn walk(&self, tx: &watch::Sender<Totals>) -> Result<()> {
        let (files, bytes): (i64, i64) = sqlx::query_as(
            "SELECT count(*), coalesce(sum(size),0) FROM scan_observations WHERE run_id=?",
        )
        .bind(self.id)
        .fetch_one(&self.db.pool)
        .await?;
        let mut totals = Totals {
            files: files as u64,
            bytes: bytes as u64,
        };
        tx.send_replace(totals);
        while let Some((dir, path, root)) = sqlx::query_as::<_,(i64,String,bool)>(
            "SELECT id,path,is_root FROM scan_frontier WHERE run_id=? AND complete=0 ORDER BY id LIMIT 1"
        ).bind(self.id).fetch_optional(&self.db.pool).await? {
            let (sender, mut batches) = mpsc::channel(2);
            let hidden = self.include_dotfiles;
            let task = tokio::task::spawn_blocking(move || Batch::enumerate(path, root, hidden, sender));
            while let Some((batch,last)) = batches.recv().await {
                let added = self.persist(batch, last.then_some(dir)).await?;
                totals.files += added.files;
                totals.bytes += added.bytes;
                tx.send_replace(totals);
            }
            task.await?;
        }
        Ok(())
    }

    async fn page(&self, cursor: i64, remaining: u64) -> Result<Vec<Observation>> {
        Ok(sqlx::query_as(
            "SELECT o.id AS cursor, o.run_id, o.path, o.size AS observed_size,
                    o.failures, o.retry_at_ms, o.terminal_error,
                    i.generation, i.device, i.inode, i.size, i.mtime_ns AS mtime,
                    i.sha256, i.pieces_root
             FROM scan_observations o JOIN scan_inputs i USING(path)
             WHERE o.run_id=? AND o.id>? ORDER BY o.id LIMIT ?",
        )
        .bind(self.id)
        .bind(cursor)
        .bind(remaining.min(PAGE as u64) as i64)
        .fetch_all(&self.db.pool)
        .await?)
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
            let mut cursor = 0;
            let mut consumed = 0;
            loop {
                let available = rx.borrow_and_update().files;
                if consumed == available {
                    if rx.changed().await.is_err() { break; }
                    continue;
                }
                // The catalog can stop polling this stream to commit a hash batch.
                // Don't park a pooled connection in a partially polled SQL future.
                let db = reader.clone();
                let rows = tokio::spawn(async move {
                    db.page(cursor, available - consumed).await
                }).await??;
                if rows.is_empty() { Err(anyhow::anyhow!("missing scan observations"))?; }
                for row in rows {
                    cursor = row.cursor;
                    consumed += 1;
                    yield (PathBuf::from(&row.claim.path), row.observed_size as u64, Some(row));
                }
            }
            task.await??;
        };
        (progress, stream)
    }

    pub(crate) async fn finish(self) -> Result<Vec<String>> {
        let errors = sqlx::query_scalar("SELECT message FROM scan_walk_errors WHERE run_id=?")
            .bind(self.id)
            .fetch_all(&self.db.pool)
            .await?;
        sqlx::query("UPDATE scan_runs SET retired=1 WHERE id=?")
            .bind(self.id)
            .execute(&self.db.pool)
            .await?;
        self.db.reclaim_scan(self.id).await?;
        Ok(errors)
    }
}
