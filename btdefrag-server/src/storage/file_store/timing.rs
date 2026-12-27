//! Per-page measurements. Receipt timestamps survive a backlog without an
//! in-memory entry per file. All local intervals use a monotonic clock.
use crate::db::own::ScanWriter;
use anyhow::Result;
use sqlx::{Sqlite, Transaction};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub(crate) struct RegistrationSample {
    pub stage: &'static str,
    pub rows: usize,
    pub oldest: Option<Duration>,
    pub admission: Duration,
    pub pool: Duration,
    pub begin: Duration,
    pub writer: Duration,
    pub commit: Duration,
}

impl RegistrationSample {
    pub(super) fn log(self) {
        log::debug!(
            "ingest stage={} rows={} oldest_us={:?} admission_us={} pool_us={} begin_us={} writer_us={} commit_us={}",
            self.stage,
            self.rows,
            self.oldest.map(|d| d.as_micros()),
            self.admission.as_micros(),
            self.pool.as_micros(),
            self.begin.as_micros(),
            self.writer.as_micros(),
            self.commit.as_micros()
        );
    }
}

pub(super) struct Page {
    stage: &'static str,
    rows: usize,
    oldest: Option<Duration>,
}

impl Page {
    pub(super) fn new(stage: &'static str, rows: usize, oldest_us: Option<i64>) -> Self {
        // A clock correction must not wrap into a multi-year delay.
        let oldest = oldest_us.and_then(|then| {
            chrono::Utc::now()
                .timestamp_micros()
                .checked_sub(then)?
                .try_into()
                .ok()
                .map(Duration::from_micros)
        });
        Self {
            stage,
            rows,
            oldest,
        }
    }

    pub(super) async fn begin<'a>(
        self,
        conn: &'a mut ScanWriter<'_>,
    ) -> Result<(Transaction<'a, Sqlite>, Write)> {
        let (admission, pool) = (conn.admission, conn.pool);
        let connected = Instant::now();
        let tx = conn.begin().await?;
        let acquired = Instant::now();
        Ok((
            tx,
            Write {
                page: self,
                admission,
                pool,
                begin: acquired - connected,
                acquired,
            },
        ))
    }
}

pub(super) struct Write {
    page: Page,
    admission: Duration,
    pool: Duration,
    begin: Duration,
    acquired: Instant,
}

impl Write {
    pub(super) async fn commit(self, tx: Transaction<'_, Sqlite>) -> Result<RegistrationSample> {
        let committing = Instant::now();
        tx.commit().await?;
        let done = Instant::now();
        Ok(RegistrationSample {
            stage: self.page.stage,
            rows: self.page.rows,
            oldest: self.page.oldest,
            admission: self.admission,
            pool: self.pool,
            begin: self.begin,
            writer: done - self.acquired,
            commit: done - committing,
        })
    }
}
