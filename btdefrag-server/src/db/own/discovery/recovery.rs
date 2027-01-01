use std::os::unix::fs::MetadataExt;

use anyhow::{Context, Result, bail};
use btdefrag_web_types::{ScanRootIssue, ScanRun, ScanRunPage};

use super::{Discovery, OwnDb};

/// Only the startup snapshot is eligible for automatic resumption. Never
/// rediscover a completed request by reading a new request with the same roots.
pub struct PendingScan {
    db: OwnDb,
    id: i64,
    lease: i64,
    paths: Vec<String>,
    include_dotfiles: bool,
    retry_reads: bool,
    request_fast: bool,
}

impl OwnDb {
    pub(crate) async fn walk_error_example(&self, id: i64, lease: i64) -> Result<Option<String>> {
        Ok(sqlx::query_scalar("SELECT message FROM scan_walk_errors WHERE run_id=?1 AND EXISTS(
            SELECT 1 FROM scan_runs WHERE id=?1 AND lease=?2 AND retired=0) ORDER BY message LIMIT 1")
            .bind(id).bind(lease).fetch_optional(&self.pool).await?)
    }

    /// Bounded snapshot. Each flag is an indexed existence probe, never a
    /// scan of the observations, filesystem or full registration backlog.
    pub(crate) async fn unfinished_scans(
        &self,
        after: Option<i64>,
        active: Option<i64>,
    ) -> Result<ScanRunPage> {
        const PAGE: usize = 4;
        let rows = sqlx::query_as::<_, (i64, i64, bool, bool, String, bool, bool, bool,bool, Option<String>)>(
            "SELECT r.id,r.lease,r.paused,r.fast,r.request,
            EXISTS(SELECT 1 FROM scan_frontier WHERE run_id=r.id AND complete=0),
            EXISTS(SELECT 1 FROM scan_ready WHERE run_id=r.id),
            EXISTS(SELECT 1 FROM scan_refreshes WHERE run_id=r.id),
            EXISTS(SELECT 1 FROM scan_observations WHERE run_id=r.id AND terminal_error IS NOT NULL),
            r.recovery_issue FROM scan_runs r
            WHERE retired=0 AND id>?1 AND id IS NOT ?2 ORDER BY id LIMIT ?3",
        )
        .bind(after.unwrap_or(i64::MIN))
        .bind(active)
        .bind((PAGE + 1) as i64)
        .fetch_all(&self.pool)
        .await?;
        let more = rows.len() > PAGE;
        let mut runs = Vec::new();
        for (
            id,
            lease,
            paused,
            fast,
            request,
            discovery_pending,
            registration_pending,
            verification_pending,
            exhausted_reads,
            issue,
        ) in rows.into_iter().take(PAGE)
        {
            let (paths, include_dotfiles): (Vec<String>, bool) = serde_json::from_str(&request)?;
            let root_count = paths.len() as u64;
            let first_root = paths.into_iter().next().context("missing scan root")?;
            let recovery_issue = match issue.as_deref() {
                None => None,
                Some("unavailable") => Some(ScanRootIssue::Unavailable),
                Some("changed") => Some(ScanRootIssue::Changed),
                Some("incomplete") => Some(ScanRootIssue::Incomplete),
                Some(_) => bail!("invalid scan recovery issue"),
            };
            runs.push(ScanRun {
                id,
                lease,
                paused,
                fast,
                first_root,
                root_count,
                include_dotfiles,
                discovery_pending,
                registration_pending,
                verification_pending,
                exhausted_reads,
                recovery_issue,
            });
        }
        let next = if more {
            runs.last().map(|r| r.id)
        } else {
            None
        };
        Ok(ScanRunPage { runs, next })
    }

    pub(crate) async fn interrupted_scans(&self) -> Result<Vec<PendingScan>> {
        let rows = sqlx::query_as::<_, (i64, i64, String)>(
            "SELECT id, lease, request FROM scan_runs WHERE retired=0 AND paused=0 ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(id, lease, request)| self.pending(id, lease, &request))
            .collect()
    }

    pub(crate) async fn saved_scan(&self, id: i64, lease: i64) -> Result<Option<PendingScan>> {
        let request: Option<String> = sqlx::query_scalar(
            "SELECT request FROM scan_runs WHERE id=? AND lease=? AND retired=0",
        )
        .bind(id)
        .bind(lease)
        .fetch_optional(&self.pool)
        .await?;
        request
            .map(|request| self.pending(id, lease, &request))
            .transpose()
    }

    fn pending(&self, id: i64, lease: i64, request: &str) -> Result<PendingScan> {
        let (paths, include_dotfiles) = serde_json::from_str(request)
            .with_context(|| format!("invalid stored scan request {id}"))?;
        Ok(PendingScan {
            retry_reads: false,
            request_fast: false,
            db: self.clone(),
            id,
            lease,
            paths,
            include_dotfiles,
        })
    }
}

pub(crate) enum Resume {
    Walk(Discovery),
    Reconcile(Discovery),
}

impl PendingScan {
    pub(crate) fn request_fast(&mut self) {
        self.request_fast = true;
    }

    pub(crate) fn with_read_retry(self) -> Self {
        Self {
            retry_reads: true,
            ..self
        }
    }

    pub(crate) fn run_id(&self) -> i64 {
        self.id
    }
    pub(crate) fn label(&self) -> String {
        self.paths.join(", ")
    }

    async fn blocked(&self, issue: &str) -> Result<()> {
        // A late failed stat cannot mark a replacement lease as blocked.
        let mut writer = self.db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        sqlx::query("UPDATE scan_runs SET recovery_issue=? WHERE id=? AND lease=? AND retired=0")
            .bind(issue)
            .bind(self.id)
            .bind(self.lease)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Global exclusions are append-only until retirement. If every
    /// requested root was removed, claim only the remaining catalog work.
    /// Never stat a replacement mount or feed it to the walker. An exact
    /// location deletion covers a root only if we observed that root as a
    /// file, not a directory that happens to share the deleted name.
    pub(crate) async fn resume(self) -> Result<Resume> {
        let removed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM scan_frontier f
             WHERE f.run_id=?1 AND f.is_root=1
               AND f.root_device IS NOT NULL AND f.root_inode IS NOT NULL
               AND f.path IN (SELECT value FROM json_each(?2))
               AND EXISTS (SELECT 1 FROM scan_exclusions e WHERE e.run_id=f.run_id AND (
                 (e.subtree=1 AND (e.path=f.path OR instr(f.path,e.path||'/')=1))
                 OR (e.subtree=0 AND e.path=f.path AND EXISTS (
                    SELECT 1 FROM scan_observations o WHERE o.run_id=f.run_id
                    AND o.path=f.path AND o.device=f.root_device AND o.inode=f.root_inode))))",
        )
        .bind(self.id)
        .bind(sqlx::types::Json(&self.paths))
        .fetch_one(&self.db.pool)
        .await?;
        if removed > 0 && removed as usize == self.paths.len() {
            return Ok(Resume::Reconcile(self.claim().await?));
        }
        Ok(Resume::Walk(self.reopen().await?))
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
        if roots.is_empty() || roots.len() != self.paths.len() {
            self.blocked("incomplete").await?;
            bail!("incomplete scan root checkpoint");
        }
        for (path, device, inode) in roots {
            if !self.paths.contains(&path) || device.is_none() || inode.is_none() {
                self.blocked("incomplete").await?;
                bail!("cannot confirm original scan root; pending work retained: {path}");
            }
            let meta = match tokio::fs::metadata(&path).await {
                Ok(meta) => meta,
                Err(error) => {
                    self.blocked("unavailable").await?;
                    return Err(error).with_context(|| {
                        format!("scan root offline; pending work retained: {path}")
                    });
                }
            };
            if device != Some(meta.dev() as i64) || inode != Some(meta.ino() as i64) {
                self.blocked("changed").await?;
                bail!(
                    "cannot confirm original scan root; pending work retained, check mount before rescanning: {path}"
                );
            }
        }
        self.claim().await
    }

    async fn claim(self) -> Result<Discovery> {
        let (lease, fast) = sqlx::query_as::<_, (i64, bool)>(
            "UPDATE scan_runs SET lease=lease+1,recovery_issue=NULL,paused=0,
             retry_reads=retry_reads OR ?3,fast=fast OR ?4
             WHERE id=?1 AND retired=0 AND lease=?2 RETURNING lease,fast",
        )
        .bind(self.id)
        .bind(self.lease)
        .bind(self.retry_reads)
        .bind(self.request_fast)
        .fetch_optional(&self.db.pool)
        .await?
        .context("scan retired during recovery")?;
        Ok(Discovery {
            first_match: Default::default(),
            matched_pages: Default::default(),
            walk_step: std::sync::Mutex::new(super::DiscoveryStep::Restoring).into(),
            lease,
            fast,
            db: self.db,
            id: self.id,
            include_dotfiles: self.include_dotfiles,
        })
    }
}
