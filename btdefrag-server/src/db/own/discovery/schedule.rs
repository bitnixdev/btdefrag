//! Alternate recent arrivals with the oldest waiting observation. Only
//! expedited jobs need persistent markers; a reopened lease ignores them.
use super::{Discovery, Observation, PAGE, Totals, ensure_lease};
use anyhow::{Context, Result, ensure};
use std::collections::VecDeque;

const RECENT: usize = 8;

pub(super) struct Jobs {
    run: Discovery,
    cursor: i64,
    watermark: Option<i64>,
    bulk: VecDeque<Observation>,
    recent: VecDeque<Observation>,
    prefer_bulk: bool,
    delivered: u64,
}

impl Jobs {
    pub(super) fn new(run: Discovery) -> Self {
        Self {
            run,
            cursor: 0,
            watermark: None,
            bulk: VecDeque::new(),
            recent: VecDeque::new(),
            prefer_bulk: false,
            delivered: 0,
        }
    }

    pub(super) async fn next(&mut self, totals: Totals) -> Result<Option<Observation>> {
        if self.delivered == totals.files {
            return Ok(None);
        }
        let latest = totals.latest.context("missing observation watermark")?;
        // Never park a pooled connection in a stream suspended by a full
        // result queue. Let each bounded SQLite operation run to completion.
        if self.recent.is_empty() && self.watermark != Some(latest) {
            if let Some(previous) = self.watermark
                && (!self.bulk.is_empty() || self.cursor < previous)
            {
                let run = self.run.clone();
                self.recent = tokio::spawn(async move { run.expedite(previous, latest).await })
                    .await??
                    .into();
            }
            self.watermark = Some(latest);
        }
        let waiting = totals.files - self.delivered - self.recent.len() as u64;
        if waiting > 0 && self.bulk.is_empty() && (self.prefer_bulk || self.recent.is_empty()) {
            let run = self.run.clone();
            let cursor = self.cursor;
            let page = tokio::spawn(async move { run.rows(cursor, latest, waiting, true).await })
                .await??;
            self.cursor = page.last().context("missing scan observations")?.cursor;
            // A refill while the recent lane drains may prefetch past
            // the previous watermark. Never expedite a buffered FIFO row.
            self.watermark = self.watermark.max(Some(self.cursor));
            self.bulk = page.into();
        }
        let row = if self.prefer_bulk && !self.bulk.is_empty() || self.recent.is_empty() {
            self.prefer_bulk = false;
            self.bulk.pop_front()
        } else {
            self.prefer_bulk = true;
            self.recent.pop_front()
        };
        self.delivered += 1;
        Ok(Some(row.context("missing scheduled observation")?))
    }
}

impl Discovery {
    async fn expedite(&self, after: i64, latest: i64) -> Result<Vec<Observation>> {
        let mut writer = self.db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        ensure_lease(&mut tx, self.id, self.lease).await?;
        let ids: Vec<i64> = sqlx::query_scalar(
            "UPDATE scan_observations SET priority_lease=? WHERE id IN
                (SELECT id FROM scan_observations WHERE run_id=? AND id>? AND id<=?
                 ORDER BY id DESC LIMIT ?) RETURNING id",
        )
        .bind(self.lease)
        .bind(self.id)
        .bind(after)
        .bind(latest)
        .bind(RECENT as i64)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        drop(writer);
        let first = *ids.iter().min().context("missing fresh observations")?;
        let mut rows = self
            .rows(first - 1, latest, ids.len() as u64, false)
            .await?;
        ensure!(rows.len() == ids.len(), "incomplete priority page");
        rows.reverse();
        Ok(rows)
    }

    pub(super) async fn page(&self, cursor: i64, remaining: u64) -> Result<Vec<Observation>> {
        self.rows(cursor, i64::MAX, remaining, false).await
    }

    async fn rows(
        &self,
        cursor: i64,
        latest: i64,
        remaining: u64,
        fifo: bool,
    ) -> Result<Vec<Observation>> {
        Ok(sqlx::query_as(
            "SELECT ? AS lease,o.priority_lease,o.id AS cursor, o.run_id, o.path, o.size AS observed_size,
                    o.failures, o.retry_at_ms, o.terminal_error,
                    i.generation, i.device, i.inode, i.size, i.mtime_ns AS mtime,
                    i.sha256, i.pieces_root,
                    CASE WHEN ? AND o.failures=0 AND o.terminal_error IS NULL AND o.retry_at_ms IS NULL
                         THEN (SELECT file_id FROM file_locations WHERE path=i.path) END AS known_id
             FROM scan_observations o JOIN scan_inputs i USING(path)
             WHERE o.run_id=? AND o.id>? AND o.id<=? AND (NOT ? OR o.priority_lease IS NOT ?) ORDER BY o.id LIMIT ?",
        )
        .bind(self.lease).bind(self.fast).bind(self.id)
        .bind(cursor).bind(latest).bind(fifo).bind(self.lease)
        .bind(remaining.min(PAGE as u64) as i64)
        .fetch_all(&self.db.pool)
        .await?)
    }
}
