use anyhow::{Context, Result, ensure};
use sqlx::SqliteConnection;

use super::OwnDb;
use crate::storage::file_store::Stamp;

/// The filesystem stamp is checked again on dispatch, even for a completed walk.
/// A claim cannot outlive its run, nor survive a path changing back to an old stamp.
#[derive(sqlx::FromRow)]
pub(crate) struct Observation {
    pub(super) cursor: i64,
    pub(super) observed_size: i64,
    #[sqlx(flatten)]
    pub(super) claim: Claim,
    #[sqlx(flatten)]
    stamp: Stamp,
    sha256: Option<Vec<u8>>,
    pieces_root: Option<Vec<u8>>,
}

#[derive(sqlx::FromRow)]
pub(crate) struct Claim {
    pub(super) run_id: i64,
    pub(super) path: String,
    pub(super) generation: i64,
}

pub(crate) struct Digest {
    pub sha: [u8; 32],
    pub root: Option<[u8; 32]>,
}

impl Observation {
    pub(crate) async fn validate(
        self,
        db: &OwnDb,
        stamp: &Stamp,
        canonical: &str,
    ) -> Result<(Claim, Option<Digest>)> {
        let mut claim = self.claim;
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
                        sha256=NULL, pieces_root=NULL WHERE path=? AND generation=? RETURNING generation"
            ).bind(stamp.device).bind(stamp.inode).bind(stamp.size).bind(stamp.mtime)
             .bind(&claim.path).bind(claim.generation).fetch_optional(&mut *conn).await?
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
    pub(crate) async fn current(
        &self,
        conn: &mut SqliteConnection,
        canonical: &str,
    ) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM scan_observations o JOIN scan_inputs i USING(path)
                JOIN scan_runs r ON r.id=o.run_id
                WHERE o.run_id=?1 AND o.path=?2 AND i.generation=?3 AND r.retired=0
                  AND NOT EXISTS (SELECT 1 FROM scan_exclusions
                                  WHERE run_id=?1 AND subtree=0 AND path IN (?2,?4))
                  AND NOT EXISTS (SELECT 1 FROM scan_exclusions
                                  WHERE run_id=?1 AND subtree=1 AND
                                  (path IN (?2,?4) OR instr(?2,path||'/')=1 OR instr(?4,path||'/')=1))
            )"
        ).bind(self.run_id).bind(&self.path).bind(self.generation).bind(canonical).fetch_one(conn).await?)
    }

    pub(crate) async fn stage(
        &self,
        tx: &mut SqliteConnection,
        canonical: &str,
        digest: &Digest,
    ) -> Result<()> {
        // A revoked result is rejected per file by commit_batch, not a reason
        // to roll back the rest of this batch.
        if self.current(tx, canonical).await? {
            sqlx::query(
                "UPDATE scan_inputs SET sha256=?, pieces_root=? WHERE path=? AND generation=?",
            )
            .bind(digest.sha.as_slice())
            .bind(digest.root.as_ref().map(|r| r.as_slice()))
            .bind(&self.path)
            .bind(self.generation)
            .execute(tx)
            .await?;
        }
        Ok(())
    }
}
