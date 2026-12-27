//! The single active scan dispatcher owns retry claims. Store UTC deadlines
//! for restart; while running use monotonic time so clock changes don't move them.
use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, ensure};
use tokio::time::Instant;

use super::{Discovery, Observation};

const BACKOFF_MS: [i64; 3] = [250, 1_000, 4_000];

pub(crate) struct Attempt {
    id: i64,
    failures: u32,
}

pub(crate) enum Retry {
    Dispatch(Attempt),
    Waiting,
    Exhausted(String),
}

pub(crate) struct RetryQueue {
    run: Discovery,
    origin: (Instant, i64),
    through: Option<i64>,
    next: Option<i64>,
}

impl RetryQueue {
    pub(crate) fn new(run: Discovery) -> Self {
        Self {
            run,
            origin: (Instant::now(), chrono::Utc::now().timestamp_millis()),
            through: None,
            next: None,
        }
    }

    fn now_ms(&self) -> i64 {
        self.origin.1 + self.origin.0.elapsed().as_millis() as i64
    }

    fn wake_at(&mut self, deadline: i64) {
        self.next = Some(self.next.map_or(deadline, |old| old.min(deadline)));
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.next.map(|ms| {
            // A wall-clock rollback across restart cannot postpone old jobs forever.
            let max = BACKOFF_MS[BACKOFF_MS.len() - 1];
            let due = if ms > self.now_ms() + max {
                self.origin.1 + max
            } else {
                ms
            };
            self.origin.0 + Duration::from_millis(due.saturating_sub(self.origin.1).max(0) as u64)
        })
    }

    /// Do not claim a persisted retry until the ordinary keyset walk has
    /// passed its row. Otherwise it could also be dispatched as fresh input.
    pub(crate) fn observe(&mut self, row: &Observation) -> Retry {
        if row.priority_lease != Some(self.run.lease) {
            self.through = Some(self.through.map_or(row.cursor, |id| id.max(row.cursor)));
        }
        if let Some(err) = &row.terminal_error {
            Retry::Exhausted(err.clone())
        } else if let Some(at) = row.retry_at_ms {
            self.wake_at(at);
            Retry::Waiting
        } else {
            Retry::Dispatch(Attempt {
                id: row.cursor,
                failures: row.failures,
            })
        }
    }

    /// Return true only after the new deadline is committed. A crash after
    /// claiming a retry keeps its failure count and makes it runnable on boot.
    pub(crate) async fn failed(&mut self, attempt: Attempt, error: &anyhow::Error) -> Result<bool> {
        let next = BACKOFF_MS
            .get(attempt.failures as usize)
            .map(|delay| self.now_ms() + delay);
        let terminal = next
            .is_none()
            .then(|| format!("{error:#} (retry limit reached)"));
        let turn = self.run.db.scan_writes.lock().await;
        let changed = sqlx::query(
            "UPDATE scan_observations SET failures=failures+1, retry_at_ms=?, terminal_error=?
             WHERE run_id=? AND id=? AND failures=? AND retry_at_ms IS NULL AND terminal_error IS NULL
             AND EXISTS (SELECT 1 FROM scan_runs WHERE id=scan_observations.run_id AND lease=? AND retired=0)"
        ).bind(next).bind(terminal).bind(self.run.id).bind(attempt.id).bind(attempt.failures).bind(self.run.lease)
            .execute(&self.run.db.pool).await?;
        drop(turn);
        ensure!(
            changed.rows_affected() == 1,
            "scan attempt is no longer current"
        );
        if let Some(deadline) = next {
            self.wake_at(deadline);
        }
        Ok(next.is_some())
    }

    /// Called only after the timer fires and a worker slot is free. Read at
    /// most two index entries: one to dispatch and one to arm the next wakeup.
    pub(crate) async fn claim_due(&mut self) -> Result<(PathBuf, u64, Option<Observation>)> {
        ensure!(
            self.deadline().is_some_and(|at| at <= Instant::now()),
            "scan retry not due"
        );
        let mut writer = self.run.db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        super::ensure_lease(&mut tx, self.run.id, self.run.lease).await?;
        let dates = sqlx::query_as::<_, (i64, i64)>(
            "SELECT id,retry_at_ms FROM scan_observations
             WHERE run_id=? AND retry_at_ms IS NOT NULL AND (id<=? OR priority_lease=?)
             ORDER BY retry_at_ms, id LIMIT 2",
        )
        .bind(self.run.id)
        .bind(self.through)
        .bind(self.run.lease)
        .fetch_all(&mut *tx)
        .await?;
        let &(id, deadline) = dates.first().context("missing pending scan retry")?;
        ensure!(Some(deadline) == self.next, "scan retry deadline changed");
        sqlx::query("UPDATE scan_observations SET retry_at_ms=NULL WHERE id=?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        drop(writer);
        self.next = dates.get(1).map(|(_, deadline)| *deadline);
        // Reload generation and staged evidence instead of keeping a file or
        // a stale snapshot alive across the backoff.
        let row = self
            .run
            .page(id - 1, 1)
            .await?
            .pop()
            .context("missing retry observation")?;
        ensure!(row.cursor == id, "scan retry observation changed");
        Ok((
            PathBuf::from(&row.claim.path),
            row.observed_size as u64,
            Some(row),
        ))
    }
}
