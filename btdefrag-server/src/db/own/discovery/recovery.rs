use std::os::unix::fs::MetadataExt;

use anyhow::{Context, Result, ensure};

use super::{Discovery, OwnDb};

/// Only the startup snapshot is eligible for automatic resumption. Never
/// rediscover a completed request by reading a new request with the same roots.
pub(crate) struct PendingScan {
    db: OwnDb,
    id: i64,
    lease: i64,
    paths: Vec<String>,
    include_dotfiles: bool,
}

impl OwnDb {
    pub(crate) async fn interrupted_scans(&self) -> Result<Vec<PendingScan>> {
        let rows = sqlx::query_as::<_, (i64, i64, String)>(
            "SELECT id, lease, request FROM scan_runs WHERE retired=0 ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(id, lease, request)| {
                let (paths, include_dotfiles) = serde_json::from_str(&request)
                    .with_context(|| format!("invalid stored scan request {id}"))?;
                Ok(PendingScan {
                    db: self.clone(),
                    id,
                    lease,
                    paths,
                    include_dotfiles,
                })
            })
            .collect()
    }
}

impl PendingScan {
    pub(crate) fn label(&self) -> String {
        self.paths.join(", ")
    }

    pub(crate) async fn reopen(self) -> Result<Discovery> {
        let roots = sqlx::query_as::<_, (String, Option<i64>, Option<i64>)>(
            "SELECT f.path,f.root_device,f.root_inode FROM scan_frontier f
             JOIN scan_runs r ON r.id=f.run_id
             WHERE f.run_id=? AND f.is_root=1 AND r.retired=0 ORDER BY f.path",
        )
        .bind(self.id)
        .fetch_all(&self.db.pool)
        .await?;
        ensure!(
            roots.len() == self.paths.len() && !roots.is_empty(),
            "incomplete scan root checkpoint"
        );
        for (path, device, inode) in roots {
            ensure!(self.paths.contains(&path), "scan root checkpoint mismatch");
            let meta = tokio::fs::metadata(&path)
                .await
                .with_context(|| format!("scan root offline; pending work retained: {path}"))?;
            ensure!(
                device == Some(meta.dev() as i64) && inode == Some(meta.ino() as i64),
                "cannot confirm original scan root; pending work retained, check mount before rescanning: {path}"
            );
        }
        let lease = sqlx::query_scalar(
            "UPDATE scan_runs SET lease=lease+1 WHERE id=? AND retired=0 AND lease=? RETURNING lease",
        )
        .bind(self.id).bind(self.lease)
        .fetch_optional(&self.db.pool)
        .await?
        .context("scan retired during recovery")?;
        Ok(Discovery {
            matched_pages: Default::default(),
            lease,
            db: self.db,
            id: self.id,
            include_dotfiles: self.include_dotfiles,
        })
    }
}
