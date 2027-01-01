use anyhow::{Context, Result, ensure};
use sqlx::SqliteConnection;

use super::OwnDb;
use crate::storage::file_store::Stamp;

mod reuse;

/// The filesystem stamp is checked again on dispatch, even for a completed walk.
/// A claim cannot outlive its run, nor survive a path changing back to an old stamp.
#[derive(sqlx::FromRow)]
pub(crate) struct Observation {
    pub(super) cursor: i64,
    pub(super) observed_size: i64,
    pub(super) priority_lease: Option<i64>,
    pub(super) failures: u32,
    pub(super) retry_at_ms: Option<i64>,
    pub(super) terminal_error: Option<String>,
    #[sqlx(flatten)]
    pub(super) claim: Claim,
    #[sqlx(flatten)]
    stamp: Stamp,
    sha256: Option<Vec<u8>>,
    pieces_root: Option<Vec<u8>>,
    /// A scheduling hint. Only the writer can turn it into a registration.
    #[sqlx(default)]
    known_id: Option<i64>,
    #[sqlx(skip)]
    refreshed: bool,
}

#[derive(Debug, sqlx::FromRow)]
pub(crate) struct Claim {
    pub(crate) run_id: i64,
    pub(super) lease: i64,
    pub(super) path: String,
    pub(super) generation: i64,
    #[sqlx(default)]
    pub(crate) staged_at_us: Option<i64>,
}

#[derive(Clone, Copy)]
pub(crate) struct Digest {
    pub sha: [u8; 32],
    pub root: Option<[u8; 32]>,
}

impl Observation {
    pub(crate) fn refreshed_id(&self) -> Option<i64> {
        self.known_id.filter(|_| self.refreshed)
    }

    pub(crate) async fn validate(
        self,
        db: &OwnDb,
        stamp: &Stamp,
        canonical: &str,
    ) -> Result<(Claim, Option<Digest>)> {
        let mut claim = self.claim;
        // Only an actual replacement writes. Never wait for a turn with
        // a pooled reader checked out.
        let _turn = if self.stamp != *stamp {
            Some(db.scan_writes.lock().await)
        } else {
            None
        };
        let mut conn = db.pool.acquire().await?;
        ensure!(
            claim.current(&mut conn, canonical).await?,
            "scan observation superseded or detached"
        );
        if self.stamp != *stamp {
            // A replay may see a replacement even when its parent was already
            // completely enumerated. Never carry the old digest across that edit.
            claim.generation = sqlx::query_scalar(
                "UPDATE scan_inputs SET generation=generation+1, device=?, inode=?, size=?, mtime_ns=?,
                        sha256=NULL, pieces_root=NULL WHERE path=? AND generation=? AND EXISTS (SELECT 1 FROM scan_runs WHERE id=? AND lease=? AND retired=0) RETURNING generation"
            ).bind(stamp.device).bind(stamp.inode).bind(stamp.size).bind(stamp.mtime)
             .bind(&claim.path).bind(claim.generation).bind(claim.run_id).bind(claim.lease).fetch_optional(&mut *conn).await?
             .context("scan observation changed during validation")?;
            return Ok((claim, None));
        }
        let Some(sha) = self.sha256 else {
            return Ok((claim, None));
        };
        Ok((claim, Some(Digest::decode(sha, self.pieces_root)?)))
    }
}

impl Digest {
    pub(super) fn decode(sha: Vec<u8>, pieces_root: Option<Vec<u8>>) -> Result<Self> {
        let sha = sha
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid staged SHA-256"))?;
        let root = pieces_root
            .map(|bytes| {
                bytes
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid staged Merkle root"))
            })
            .transpose()?;
        Ok(Digest { sha, root })
    }
}

impl Claim {
    // Use identical exclusion rules for lookup, staging, and publication.
    // w is a bound work item; i is the current scan_inputs row.
    const ACTIVE: &'static str = "
        i.path = w.path AND i.generation = w.generation
        AND EXISTS (SELECT 1 FROM scan_observations o JOIN scan_runs r ON r.id=o.run_id
                    WHERE o.run_id=w.run_id AND o.path=w.path AND r.retired=0 AND r.lease=w.lease)
        AND NOT EXISTS (SELECT 1 FROM scan_exclusions e WHERE e.run_id=w.run_id
                        AND e.subtree=0 AND e.path IN (w.path,w.canonical))
        AND NOT EXISTS (SELECT 1 FROM scan_exclusions e WHERE e.run_id=w.run_id
                        AND e.subtree=1 AND (e.path IN (w.path,w.canonical)
                          OR instr(w.path,e.path||'/')=1 OR instr(w.canonical,e.path||'/')=1))";

    // A replacement can validate its own path and present siblings, but
    // cannot vouch for names left behind on a previously withdrawn inode.
    async fn displaced<'a>(
        &self,
        db: impl sqlx::sqlite::SqliteExecutor<'a>,
    ) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT DISTINCT fl.path FROM scan_ready r
             JOIN scan_inputs i ON i.path=r.path
             JOIN scan_withdrawals w ON w.receipt=r.id
             JOIN file_locations fl ON fl.inode=w.inode AND fl.device=w.device
             WHERE r.run_id=? AND r.lease=? AND r.path=? AND r.generation=?
               AND (w.device<>i.device OR w.inode<>i.inode) AND fl.path<>r.canonical",
        )
        .bind(self.run_id)
        .bind(self.lease)
        .bind(&self.path)
        .bind(self.generation)
        .fetch_all(db)
        .await?)
    }

    pub(crate) async fn displaced_paths(&self, db: &OwnDb) -> Result<Vec<String>> {
        self.displaced(&db.pool).await
    }

    pub(crate) async fn consume_edit(&self, tx: &mut SqliteConnection) -> Result<Vec<String>> {
        let displaced = self.displaced(&mut *tx).await?;
        let result = sqlx::query(
            "DELETE FROM scan_ready WHERE run_id=? AND lease=? AND path=? AND generation=?",
        )
        .bind(self.run_id)
        .bind(self.lease)
        .bind(&self.path)
        .bind(self.generation)
        .execute(tx)
        .await?;
        ensure!(result.rows_affected() == 1, "missing edit receipt");
        Ok(displaced)
    }

    pub(crate) async fn current(
        &self,
        conn: &mut SqliteConnection,
        canonical: &str,
    ) -> Result<bool> {
        static CURRENT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
            format!(
                "WITH w(run_id,lease,path,generation,canonical) AS (VALUES (?,?,?,?,?))
             SELECT EXISTS (SELECT 1 FROM w CROSS JOIN scan_inputs i WHERE {})",
                Claim::ACTIVE
            )
        });
        Ok(sqlx::query_scalar(&CURRENT)
            .bind(self.run_id)
            .bind(self.lease)
            .bind(&self.path)
            .bind(self.generation)
            .bind(canonical)
            .fetch_one(conn)
            .await?)
    }

    /// Check the exact prepared claims, not whichever generation now
    /// occupies a receipt path. A missing input also rejects its row.
    pub(crate) async fn revoked(
        tx: &mut SqliteConnection,
        claims: &[(usize, &Self, &str)],
    ) -> Result<std::collections::HashSet<usize>> {
        let mut stale = std::collections::HashSet::new();
        for page in claims.chunks(32) {
            let mut query =
                sqlx::QueryBuilder::new("WITH w(slot,run_id,lease,path,generation,canonical) AS (");
            query.push_values(page, |mut row, (slot, claim, canonical)| {
                row.push_bind(*slot as i64)
                    .push_bind(claim.run_id)
                    .push_bind(claim.lease)
                    .push_bind(&claim.path)
                    .push_bind(claim.generation)
                    .push_bind(*canonical);
            });
            let rejected = query
                .push(") SELECT slot FROM w WHERE NOT EXISTS (SELECT 1 FROM scan_inputs i WHERE ")
                .push(Self::ACTIVE)
                .push(")")
                .build_query_scalar::<i64>()
                .fetch_all(&mut *tx)
                .await?;
            stale.extend(rejected.into_iter().map(|slot| slot as usize));
        }
        Ok(stale)
    }

    pub(crate) async fn stage(
        tx: &mut SqliteConnection,
        digests: &[(&Self, &str, &Digest)],
    ) -> Result<()> {
        if digests.is_empty() {
            return Ok(());
        }
        // One writer round trip per batch. The catalog will reject revoked
        // receipts individually, so a stale claim cannot roll back its peers.
        let mut query =
            sqlx::QueryBuilder::new("WITH w(run_id,lease,path,generation,canonical,sha,root) AS (");
        query.push_values(digests, |mut row, (claim, canonical, digest)| {
            row.push_bind(claim.run_id)
                .push_bind(claim.lease)
                .push_bind(&claim.path)
                .push_bind(claim.generation)
                .push_bind(*canonical)
                .push_bind(digest.sha.as_slice())
                .push_bind(digest.root.as_ref().map(|r| r.as_slice()));
        });
        query
            .push(") UPDATE scan_inputs AS i SET sha256=w.sha, pieces_root=w.root FROM w WHERE ")
            .push(Self::ACTIVE)
            .build()
            .execute(tx)
            .await?;
        Ok(())
    }
}
