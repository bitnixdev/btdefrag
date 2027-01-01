//! Binding and final verification can straddle a restart. Never infer
//! completion from an unchanged path, an existing membership or a cache hit.
use super::{Discovery, ensure_lease};
use anyhow::{Result, ensure};
use sqlx::SqliteConnection;

pub(crate) struct Refresh {
    pub(crate) topic: [u8; 20],
    ticket: Option<(Discovery, i64)>,
}

impl Discovery {
    // Called only after ensure_binding in the same transaction.
    pub(in crate::db::own) async fn queue_refresh(
        &self,
        tx: &mut SqliteConnection,
        topic: [u8; 20],
    ) -> Result<Refresh> {
        // A required full check supersedes any optional coverage for this
        // topic. Fence a read already in flight in this same transaction.
        sqlx::query("DELETE FROM deferred_piece_checks WHERE info_hash=?")
            .bind(topic.as_slice())
            .execute(&mut *tx)
            .await?;
        let id = sqlx::query_scalar(
            "INSERT OR REPLACE INTO scan_refreshes(run_id,info_hash) VALUES(?,?) RETURNING id",
        )
        .bind(self.id)
        .bind(topic.as_slice())
        .fetch_one(tx)
        .await?;
        Ok(Refresh {
            topic,
            ticket: Some((self.clone(), id)),
        })
    }

    pub(crate) async fn refresh_page(
        &self,
        after: Option<i64>,
    ) -> Result<(Option<i64>, Vec<Refresh>)> {
        let mut conn = self.db.pool.acquire().await?;
        ensure_lease(&mut conn, self.id, self.lease).await?;
        let rows = sqlx::query_as::<_, (i64, Vec<u8>)>(
            "SELECT id,info_hash FROM scan_refreshes
             WHERE run_id=? AND id>COALESCE(?,0) ORDER BY id LIMIT 32",
        )
        .bind(self.id)
        .bind(after)
        .fetch_all(&mut *conn)
        .await?;
        let last = rows.last().map(|row| row.0);
        let mut page = Vec::with_capacity(rows.len());
        for (id, hash) in rows {
            page.push(Refresh {
                topic: hash
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid refresh topic"))?,
                ticket: Some((self.clone(), id)),
            });
        }
        Ok((last, page))
    }
}

impl Refresh {
    pub(crate) fn inline(topic: [u8; 20]) -> Self {
        Self {
            topic,
            ticket: None,
        }
    }

    /// Fallback verification still runs on the actor. Do not start the
    /// legacy reset-and-verify sequence for a displaced receipt.
    pub(crate) async fn before_fallback(&self) -> Result<()> {
        if let Some((run, _)) = &self.ticket {
            let mut conn = run.db.pool.acquire().await?;
            self.check(&mut conn).await?;
        }
        Ok(())
    }

    pub(in crate::db::own) async fn check(&self, tx: &mut SqliteConnection) -> Result<()> {
        if let Some((run, id)) = &self.ticket {
            ensure_lease(tx, run.id, run.lease).await?;
            let current: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM scan_refreshes WHERE id=? AND run_id=? AND info_hash=?)",
            )
            .bind(id)
            .bind(run.id)
            .bind(self.topic.as_slice())
            .fetch_one(tx)
            .await?;
            ensure!(current, "scan refresh superseded");
        }
        Ok(())
    }

    // A late completion can neither retire a successor's page nor consume
    // a replacement for the same topic. Topic deletion cascades the receipt.
    pub(crate) async fn acknowledge(self) -> Result<()> {
        if let Some((run, id)) = self.ticket {
            let mut writer = run.db.scan_writer().await?;
            let mut tx = writer.begin().await?;
            ensure_lease(&mut tx, run.id, run.lease).await?;
            sqlx::query("DELETE FROM scan_refreshes WHERE run_id=? AND id=?")
                .bind(run.id)
                .bind(id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        }
        Ok(())
    }
}
