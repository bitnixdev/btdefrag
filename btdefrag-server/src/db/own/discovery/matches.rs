//! Transactional handoff from registration to opportunistic early matching.
//! The final full pass remains responsible for partial and shared-edge matches.
use super::{Claim, Discovery, ensure_lease};
use anyhow::Result;
use sqlx::{QueryBuilder, SqliteConnection};

// Speculative work must not turn a single early publication into an
// unbounded whole-library verification. The final pass has no such cutoff.
pub(crate) const EARLY_BYTES: i64 = 64 * 1024 * 1024;

impl Claim {
    pub(crate) async fn enqueue_matches(
        tx: &mut SqliteConnection,
        files: &[(Self, String, i64, i64)],
    ) -> Result<bool> {
        if files.is_empty() {
            return Ok(false);
        }
        let mut q =
            QueryBuilder::new("WITH batch(run_id,path,generation,canonical,file_id,size) AS (");
        q.push_values(files, |mut row, (claim, path, id, size)| {
            row.push_bind(claim.run_id)
                .push_bind(&claim.path)
                .push_bind(claim.generation)
                .push_bind(path)
                .push_bind(id)
                .push_bind(size);
        });
        let queued=q.push(
            ") INSERT OR REPLACE INTO scan_matches(run_id,path,generation,canonical,file_id,size)
            SELECT run_id,path,generation,canonical,file_id,size FROM batch b
            WHERE b.size BETWEEN 1 AND ",
        )
        .push_bind(EARLY_BYTES)
        .push(
            " AND EXISTS(SELECT 1 FROM torrent_files tf
               WHERE tf.size=b.size AND tf.is_padding=0 AND COALESCE(tf.disk_path,'')='')",
        )
        .build()
        .execute(tx)
        .await?;
        Ok(queued.rows_affected() > 0)
    }
}

pub(crate) struct MatchPage {
    run: Discovery,
    through: i64,
    pub(crate) files: Vec<(i64, String)>,
}

impl Discovery {
    // A coalesced hint for this lease only. The outbox remains authoritative.
    pub(crate) fn additions_queued(&self) {
        self.first_match.notify_one();
    }
    pub(crate) async fn first_match(&self) {
        self.first_match.notified().await;
    }

    pub(crate) async fn match_page(&self) -> Result<Option<MatchPage>> {
        let rows = sqlx::query_as::<_, (i64,i64,String,i64,bool)>(
            "SELECT q.id,q.file_id,q.canonical,q.size,
                EXISTS(SELECT 1 FROM scan_inputs i WHERE i.path=q.path AND i.generation=q.generation)
             FROM scan_matches q WHERE q.run_id=?1
               AND EXISTS(SELECT 1 FROM scan_runs WHERE id=?1 AND lease=?2 AND retired=0)
             ORDER BY q.id LIMIT 32"
        ).bind(self.id).bind(self.lease).fetch_all(&self.db.pool).await?;
        let mut budget = EARLY_BYTES;
        let mut through = None;
        let mut files = Vec::new();
        for (cursor, id, path, size, current) in rows {
            if current {
                if size > budget && !files.is_empty() {
                    break;
                }
                budget -= size;
                files.push((id, path));
            }
            through = Some(cursor);
        }
        Ok(through.map(|through| MatchPage {
            run: self.clone(),
            through,
            files,
        }))
    }
}

impl MatchPage {
    pub(crate) async fn acknowledge(self) -> Result<()> {
        let mut writer = self.run.db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        ensure_lease(&mut tx, self.run.id, self.run.lease).await?;
        sqlx::query("DELETE FROM scan_matches WHERE run_id=? AND id<=?")
            .bind(self.run.id)
            .bind(self.through)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.run
            .matched_pages
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}
