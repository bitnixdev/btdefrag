//! Batched renewal for an already registered path. A miss goes through
//! ordinary preparation, including all edit and recovery guards.
use super::{Claim, Observation, Stamp};
use crate::db::own::discovery::Discovery;
use anyhow::Result;
use std::collections::HashMap;
use std::path::Path;

impl Discovery {
    pub(crate) async fn refresh_current(&self, mut page: Vec<&mut Observation>) -> Result<()> {
        if !self.fast {
            return Ok(());
        }
        page.retain(|o| {
            o.known_id.is_some()
                && o.claim.run_id == self.id
                && o.claim.lease == self.lease
                && o.failures == 0
                && o.retry_at_ms.is_none()
                && o.terminal_error.is_none()
        });
        if page.is_empty() {
            return Ok(());
        }
        let checks = page
            .iter()
            .enumerate()
            .map(|(i, o)| (i, o.claim.path.clone(), o.stamp))
            .collect::<Vec<_>>();
        // Never substitute a symlink's target or another hardlink. The
        // normal path resolves parents when the spelling isn't canonical.
        let checks = tokio::task::spawn_blocking(move || {
            let mut parents = HashMap::new();
            checks
                .into_iter()
                .filter(|(_, name, _)| {
                    let Some(parent) = Path::new(name).parent() else {
                        return false;
                    };
                    *parents.entry(parent.to_owned()).or_insert_with(|| {
                        parent.is_absolute()
                            && parent
                                .canonicalize()
                                .is_ok_and(|p| p.as_os_str() == parent.as_os_str())
                    })
                })
                .collect::<Vec<_>>()
        })
        .await?;
        if checks.is_empty() {
            return Ok(());
        }
        // Check stamps only after acquiring the writer, as in individual
        // registration. No SQLite transaction is held during filesystem I/O.
        let mut writer = self.db.scan_writer().await?;
        let checked = tokio::task::spawn_blocking(move || {
            checks
                .into_iter()
                .filter_map(|(i, path, stamp)| {
                    let meta = std::fs::symlink_metadata(path).ok()?;
                    (meta.is_file() && Stamp::from(&meta) == stamp).then_some(i)
                })
                .collect::<Vec<_>>()
        })
        .await?;
        if checked.is_empty() {
            return Ok(());
        }
        let mut tx = writer.begin().await?;
        let mut q = sqlx::QueryBuilder::new(
            "WITH batch(run_id,lease,path,generation,file_id,device,inode,size,mtime) AS (",
        );
        q.push_values(checked, |mut row, i| {
            let obs = &page[i];
            row.push_bind(self.id)
                .push_bind(self.lease)
                .push_bind(&obs.claim.path)
                .push_bind(obs.claim.generation)
                .push_bind(obs.known_id)
                .push_bind(obs.stamp.device)
                .push_bind(obs.stamp.inode)
                .push_bind(obs.stamp.size)
                .push_bind(obs.stamp.mtime);
        });
        // Renewal never inserts a path, moves an identity or consumes a
        // receipt. Conflicting hardlinks and withdrawals require the catalog.
        let refreshed: HashMap<String,i64> = q.push(
            "), w AS (SELECT *,path AS canonical FROM batch)
             UPDATE file_locations SET verified_at=datetime('now')
             WHERE id IN (
             SELECT l.id FROM w
             JOIN scan_inputs i ON i.path=w.path
             JOIN file_locations l ON l.path=w.path AND l.file_id=w.file_id
             JOIN managed_files m ON m.id=l.file_id
             WHERE ").push(Claim::ACTIVE).push(
            " AND (i.device,i.inode,i.size,i.mtime_ns)=(w.device,w.inode,w.size,w.mtime)
              AND (l.device,l.inode,m.size,l.mtime_ns)=(w.device,w.inode,w.size,w.mtime)
              AND (m.size=0 OR m.v2_pieces_root IS NOT NULL)
              AND NOT EXISTS(SELECT 1 FROM scan_ready r WHERE r.run_id=w.run_id AND r.path=w.path)
              AND NOT EXISTS(SELECT 1 FROM scan_ready r WHERE r.canonical=w.path)
              AND NOT EXISTS(SELECT 1 FROM scan_ready r WHERE r.staged_device=w.device AND r.staged_inode=w.inode)
              AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE path=w.path)
              AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE device=w.device AND inode=w.inode)
              AND NOT EXISTS(SELECT 1 FROM file_locations a WHERE a.inode=w.inode AND a.device=w.device AND a.file_id<w.file_id)
              AND NOT EXISTS(SELECT 1 FROM file_locations a WHERE a.inode=w.inode AND a.device=w.device AND a.file_id>w.file_id)
             ) RETURNING path,file_id")
            .build_query_as::<(String,i64)>().fetch_all(&mut *tx).await?.into_iter().collect();
        drop(q);
        let accepted = page
            .iter()
            .filter_map(|o| {
                let id = o.known_id?;
                (refreshed.get(&o.claim.path) == Some(&id)).then_some((
                    &o.claim,
                    o.claim.path.as_str(),
                    id,
                    o.stamp.size,
                ))
            })
            .collect::<Vec<_>>();
        let queued = Claim::enqueue_matches(&mut tx, &accepted).await?;
        tx.commit().await?;
        drop(writer);
        if queued {
            self.additions_queued();
        }
        for obs in page {
            obs.refreshed = refreshed.get(&obs.claim.path).copied() == obs.known_id;
        }
        Ok(())
    }
}
