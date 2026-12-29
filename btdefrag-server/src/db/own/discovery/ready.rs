use std::ops::RangeInclusive;

use anyhow::{Context, Result};
use sqlx::{QueryBuilder, SqliteConnection};

use super::{Claim, Digest, Discovery, OwnDb};
use crate::storage::file_store::Stamp;

/// A receipt records which generation was prepared, not a second copy of
/// its digest. Only commit_batch can turn that evidence into a location.
#[derive(sqlx::FromRow)]
pub(crate) struct Receipt {
    pub id: i64,
    #[sqlx(flatten)]
    pub claim: Claim,
    #[sqlx(flatten)]
    pub stamp: Stamp,
    pub observed_size: i64,
    pub canonical: String,
    pub known_id: Option<i64>,
    pub hashed: bool,
    sha256: Option<Vec<u8>>,
    pieces_root: Option<Vec<u8>>,
    current_generation: i64,
}

impl Receipt {
    /// Remove only additive receipts, inside the same writer transaction as
    /// location registration. Leave potential content changes for the live
    /// catalog. The scan_inputs digest survives until run retirement.
    pub(crate) async fn take_additions(
        tx: &mut SqliteConnection,
        page: &[Self],
    ) -> Result<Vec<i64>> {
        let first = page.first().context("empty registration page")?;
        let last = page.last().context("missing registration boundary")?;
        super::ensure_lease(tx, first.claim.run_id, first.claim.lease).await?;
        Ok(sqlx::query_scalar(
            "DELETE FROM scan_ready AS r
             WHERE r.run_id=? AND r.lease=? AND r.id BETWEEN ? AND ?
               AND NOT EXISTS (SELECT 1 FROM scan_withdrawals WHERE receipt=r.id)
               AND NOT EXISTS (SELECT 1 FROM scan_replacements WHERE receipt=r.id)
             RETURNING id",
        )
        .bind(first.claim.run_id)
        .bind(first.claim.lease)
        .bind(first.id)
        .bind(last.id)
        .fetch_all(tx)
        .await?)
    }

    /// A late filesystem change disproves prepared evidence, but does not
    /// cancel the observation. Leave an unclaimed receipt: neither consumer
    /// can see it until a new lease validates and republishes the path.
    pub(crate) async fn retry_registration(
        tx: &mut SqliteConnection,
        claim: &Claim,
        canonical: &str,
        observed: Option<Stamp>,
    ) -> Result<Vec<String>> {
        let generation: i64 = sqlx::query_scalar(
            "UPDATE scan_inputs SET generation=generation+1,sha256=NULL,pieces_root=NULL
             WHERE path=? AND generation=? RETURNING generation",
        )
        .bind(&claim.path)
        .bind(claim.generation)
        .fetch_one(&mut *tx)
        .await?;
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO scan_ready(run_id,path,generation,canonical,hashed)
             VALUES(?,?,?,?,0) RETURNING id",
        )
        .bind(claim.run_id)
        .bind(&claim.path)
        .bind(generation)
        .bind(canonical)
        .fetch_one(&mut *tx)
        .await?;
        // Only the inode actually observed at publication is evidence
        // against siblings. A missing/replaced name alone isn't.
        sqlx::query("INSERT INTO scan_withdrawals(receipt,path,device,inode) VALUES(?,?,?,?)")
            .bind(id)
            .bind(canonical)
            .bind(observed.map(|s| s.device))
            .bind(observed.map(|s| s.inode))
            .execute(&mut *tx)
            .await?;
        guarded(&mut *tx, id).await
    }

    pub(crate) async fn withdrawals(
        tx: &mut SqliteConnection,
        range: &RangeInclusive<i64>,
    ) -> Result<std::collections::HashSet<String>> {
        let changed=sqlx::query("INSERT INTO scan_withdrawals SELECT * FROM scan_replacements WHERE receipt BETWEEN ? AND ?
            ON CONFLICT(receipt,path,device,inode) DO NOTHING")
            .bind(*range.start()).bind(*range.end()).execute(&mut *tx).await?;
        if changed.rows_affected() == 0 {
            return Ok(Default::default());
        }
        Ok(sqlx::query_scalar(
            "SELECT DISTINCT path FROM scan_guard_paths WHERE receipt BETWEEN ? AND ?",
        )
        .bind(*range.start())
        .bind(*range.end())
        .fetch_all(tx)
        .await?
        .into_iter()
        .collect())
    }

    pub(crate) fn digest(&mut self) -> Result<Digest> {
        anyhow::ensure!(
            self.claim.generation == self.current_generation,
            "scan generation superseded: {}",
            self.canonical
        );
        Digest::decode(
            self.sha256.take().context("missing prepared digest")?,
            self.pieces_root.take(),
        )
    }

    pub(crate) async fn publish(
        tx: &mut SqliteConnection,
        rows: &[(&Claim, &str, Option<i64>, bool, Stamp)],
    ) -> Result<RangeInclusive<i64>> {
        // Do not let a delayed batch overwrite the new dispatcher's receipts.
        let first = rows.first().context("empty receipt batch")?.0;
        anyhow::ensure!(
            rows.iter()
                .all(|(claim, ..)| (claim.run_id, claim.lease) == (first.run_id, first.lease)),
            "mixed scan leases"
        );
        super::ensure_lease(tx, first.run_id, first.lease).await?;
        let staged = chrono::Utc::now().timestamp_micros();
        let mut query = QueryBuilder::new(
            "INSERT INTO scan_ready(run_id,lease,path,generation,canonical,known_id,hashed,staged_at_us,staged_device,staged_inode,staged_size,staged_mtime) ",
        );
        query.push_values(rows, |mut row, (claim, path, known, hashed, stamp)| {
            row.push_bind(claim.run_id)
                .push_bind(claim.lease)
                .push_bind(&claim.path)
                .push_bind(claim.generation)
                .push_bind(*path)
                .push_bind(*known)
                .push_bind(*hashed)
                .push_bind(staged)
                .push_bind(stamp.device)
                .push_bind(stamp.inode)
                .push_bind(stamp.size)
                .push_bind(stamp.mtime);
        });
        // An interrupted request may have receipts from before the restart.
        // Move validated ones to fresh ids; never drain an old receipt blindly.
        let ids: Vec<i64> = query
            .push(
                " ON CONFLICT(run_id,path) DO UPDATE SET id=excluded.id,
             lease=excluded.lease, generation=excluded.generation, canonical=excluded.canonical,
             known_id=excluded.known_id, hashed=excluded.hashed, staged_at_us=excluded.staged_at_us,
             staged_device=excluded.staged_device, staged_inode=excluded.staged_inode,
             staged_size=excluded.staged_size, staged_mtime=excluded.staged_mtime RETURNING id",
            )
            .build_query_scalar()
            .fetch_all(tx)
            .await?;
        Ok(*ids.iter().min().context("no published receipts")?
            ..=*ids.iter().max().context("no published receipts")?)
    }
}

impl OwnDb {
    /// Age of the oldest unconsumed receipt in this attempt. Old leases can
    /// still have receipts protecting live views; never count those as new work.
    pub(crate) async fn oldest_receipt_ms(&self, id: i64, lease: i64) -> Result<Option<u64>> {
        let staged = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT r.staged_at_us FROM scan_ready r
             WHERE r.run_id=?1 AND r.lease=?2 AND EXISTS(
               SELECT 1 FROM scan_runs WHERE id=?1 AND lease=?2 AND retired=0)
             ORDER BY r.id LIMIT 1",
        )
        .bind(id)
        .bind(lease)
        .fetch_optional(&self.pool)
        .await?
        .flatten();
        let now = chrono::Utc::now().timestamp_micros();
        Ok(staged
            .and_then(|us| now.checked_sub(us))
            .and_then(|d| u64::try_from(d).ok())
            .map(|us| us / 1000))
    }
}

// The original receipt can predate this lease. Only explicit global
// exclusions make a withdrawal non-replayable; a missing file, stale
// generation or topic-only detach is not permission to forget it.
impl Discovery {
    /// A rollback may leave an additive receipt as the only evidence
    /// protecting a bound hardlink. Before replacing or retiring receipts,
    /// turn mismatching stamps into durable withdrawals. Do not inspect
    /// removed roots: only surviving disk bindings are relevant here.
    pub(crate) async fn restore_withdrawals(
        &self,
        live: Option<&dyn crate::storage::file_store::ScanWithdrawals>,
    ) -> Result<()> {
        let mut after = (i64::MIN, i64::MIN);
        loop {
            let page=sqlx::query_as::<_,(i64,i64,String,i64,i64,i64,i64)>(
                "SELECT r.id,fl.id,fl.path,r.staged_device,r.staged_inode,r.staged_size,r.staged_mtime
                 FROM scan_ready r JOIN file_locations fl
                   ON fl.device=r.staged_device AND fl.inode=r.staged_inode
                 WHERE r.run_id=?1 AND (r.id,fl.id)>(?2,?3)
                   AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE receipt=r.id)
                   AND EXISTS(SELECT 1 FROM torrent_files WHERE disk_path=fl.path)
                 ORDER BY r.id,fl.id LIMIT 128"
            ).bind(self.id).bind(after.0).bind(after.1).fetch_all(&self.db.pool).await?;
            if page.is_empty() {
                return Ok(());
            }
            let mut stale = std::collections::BTreeSet::new();
            for (id, location, path, device, inode, size, mtime) in page {
                after = (id, location);
                let stamp = Stamp {
                    device,
                    inode,
                    size,
                    mtime,
                };
                if !stale.contains(&id) && !stamp.matches(&path).await {
                    stale.insert(id);
                }
            }
            if stale.is_empty() {
                continue;
            }
            let mut writer = self.db.scan_writer().await?;
            let mut tx = writer.begin().await?;
            super::ensure_lease(&mut tx, self.id, self.lease).await?;
            let inserted = sqlx::query(
                "INSERT INTO scan_withdrawals(receipt,path,device,inode)
                 SELECT id,canonical,staged_device,staged_inode FROM scan_ready
                 WHERE run_id=? AND id IN (SELECT value FROM json_each(?))
                 ON CONFLICT DO NOTHING",
            )
            .bind(self.id)
            .bind(sqlx::types::Json(&stale))
            .execute(&mut *tx)
            .await?;
            anyhow::ensure!(
                inserted.rows_affected() == stale.len() as u64,
                "receipt changed during withdrawal recovery"
            );
            let affected=sqlx::query_scalar(
                "SELECT DISTINCT path FROM scan_guard_paths WHERE receipt IN (SELECT value FROM json_each(?))"
            ).bind(sqlx::types::Json(&stale)).fetch_all(&mut *tx).await?;
            tx.commit().await?;
            drop(writer);
            if let Some(live) = live {
                live.withdraw(&affected.into_iter().collect());
            }
        }
    }

    async fn excluded_edit<'a>(
        &self,
        db: impl sqlx::sqlite::SqliteExecutor<'a>,
    ) -> Result<Option<i64>> {
        Ok(sqlx::query_scalar(
            "SELECT r.id FROM scan_ready r WHERE r.run_id=?1
             AND EXISTS(SELECT 1 FROM scan_withdrawals WHERE receipt=r.id)
             AND EXISTS(SELECT 1 FROM scan_exclusions e WHERE e.run_id=r.run_id
                AND (e.path IN (r.path,r.canonical) OR (e.subtree=1 AND
                     (instr(r.path,e.path||'/')=1 OR instr(r.canonical,e.path||'/')=1))))
             ORDER BY r.id LIMIT 1",
        )
        .bind(self.id)
        .fetch_optional(db)
        .await?)
    }

    /// Settle a single excluded receipt, never registering its removed
    /// name. Verify remaining copies before acquiring the writer.
    pub(crate) async fn settle_removed_edit(
        &self,
        live: &dyn crate::storage::file_store::ScanWithdrawals,
    ) -> Result<Option<Vec<[u8; 20]>>> {
        let Some(id) = self.excluded_edit(&self.db.pool).await? else {
            return Ok(None);
        };
        let paths = guarded(&self.db.pool, id).await?;
        live.withdraw(&paths.iter().cloned().collect());
        let proofs = self.db.verify_remaining(&paths, self.id).await?;
        let mut writer = self.db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        super::ensure_lease(&mut tx, self.id, self.lease).await?;
        anyhow::ensure!(
            self.excluded_edit(&mut *tx).await? == Some(id)
                && guarded(&mut *tx, id).await? == paths,
            "excluded edit changed during recovery"
        );
        let topics = OwnDb::invalidate_edits_in(&mut tx, &paths, &proofs).await?;
        let deleted = sqlx::query("DELETE FROM scan_ready WHERE id=? AND run_id=?")
            .bind(id)
            .bind(self.id)
            .execute(&mut *tx)
            .await?;
        anyhow::ensure!(deleted.rows_affected() == 1, "missing excluded edit");
        tx.commit().await?;
        Ok(Some(topics))
    }
}

async fn guarded<'a>(db: impl sqlx::sqlite::SqliteExecutor<'a>, id: i64) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT DISTINCT path FROM scan_guard_paths WHERE receipt=? ORDER BY path",
    )
    .bind(id)
    .fetch_all(db)
    .await?)
}

impl Discovery {
    pub(crate) async fn receipts(&self, range: RangeInclusive<i64>) -> Result<Vec<Receipt>> {
        Ok(sqlx::query_as(
            "SELECT r.id,r.run_id,r.lease,r.path,r.generation,r.canonical,r.known_id,r.hashed,r.staged_at_us,
                    i.generation AS current_generation,i.device,i.inode,i.size,i.mtime_ns AS mtime,
                    i.sha256,i.pieces_root,o.size AS observed_size
             FROM scan_ready r JOIN scan_inputs i USING(path)
             JOIN scan_observations o ON o.run_id=r.run_id AND o.path=r.path
             WHERE r.lease=? AND r.run_id=? AND r.id BETWEEN ? AND ? ORDER BY r.id LIMIT 32",
        )
        .bind(self.lease)
        .bind(self.id)
        .bind(*range.start())
        .bind(*range.end())
        .fetch_all(&self.db.pool)
        .await?)
    }
}
