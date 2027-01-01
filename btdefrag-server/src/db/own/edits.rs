//! Prepare replacement evidence without holding a database connection. Recheck
//! both the membership and the verified filesystem identity at publication.
use super::{OwnDb, TorrentVersion};
use crate::storage::file_store::{FileDigest, Stamp};
use anyhow::{Context, Result};
use sqlx::{SqliteConnection, sqlite::SqliteExecutor};
use std::{collections::HashMap, os::unix::fs::MetadataExt};

/// A recorded inode warrants withdrawal but does not prove a name still
/// resolves to the same bytes. Keep these checks inside publication. Group
/// blocking dispatches, not transactions: cancellation leaves at most one
/// read-only batch running, and an error rolls back the entire edit.
pub(super) async fn linked(
    aliases: Vec<(String, i64)>,
    inode: i64,
    device: i64,
    mtime_ns: Option<i64>,
) -> Result<Vec<String>> {
    let mut pending = aliases.into_iter();
    let mut linked = Vec::new();
    while !pending.as_slice().is_empty() {
        let batch: Vec<_> = pending.by_ref().take(64).collect();
        let confirmed = tokio::task::spawn_blocking(move || {
            let mut confirmed = Vec::new();
            for (path, size) in batch {
                match std::fs::symlink_metadata(&path) {
                    Ok(m) if m.is_file() => {
                        let actual = Stamp::from(&m);
                        if actual.inode == inode
                            && actual.device == device
                            && actual.size == size
                            && mtime_ns == Some(actual.mtime)
                        {
                            confirmed.push(path);
                        }
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e).context("check edited hardlink"),
                }
            }
            Ok::<_, anyhow::Error>(confirmed)
        })
        .await??;
        linked.extend(confirmed);
    }
    Ok(linked)
}

type Candidate = (String, i64, i64, i64, Vec<u8>);

#[derive(PartialEq, Eq)]
pub(super) struct Evidence {
    stamp: Stamp,
    ctime: (i64, i64),
}

impl Evidence {
    fn read(path: &str) -> Result<Option<Self>> {
        let meta = std::fs::symlink_metadata(path)?;
        Ok(Self::regular(&meta))
    }

    pub(super) fn regular(meta: &std::fs::Metadata) -> Option<Self> {
        meta.is_file().then(|| Self {
            stamp: Stamp::from(meta),
            ctime: (meta.ctime(), meta.ctime_nsec()),
        })
    }

    pub(super) fn matches(&self, meta: &std::fs::Metadata) -> bool {
        meta.is_file()
            && Stamp::from(meta) == self.stamp
            && (meta.ctime(), meta.ctime_nsec()) == self.ctime
    }

    pub(super) fn verify(candidate: &Candidate) -> Result<Option<Self>> {
        let (path, size, inode, device, digest) = candidate;
        let Some(before) = Self::read(path)? else {
            return Ok(None);
        };
        let stamp = &before.stamp;
        if (stamp.size, stamp.inode, stamp.device) != (*size, *inode, *device) {
            return Ok(None);
        }
        let (actual, len, ino, dev, mtime) =
            FileDigest::new(std::path::Path::new(path)).sha256_checked()?;
        anyhow::ensure!(
            (len, ino, dev, mtime) == (*size, *inode, *device, stamp.mtime)
                && Self::read(path)?.as_ref() == Some(&before),
            "copy changed during verification: {path}"
        );
        Ok((actual.as_slice() == digest).then_some(before))
    }
}

async fn affected<'a>(
    db: impl SqliteExecutor<'a>,
    edited_paths: &[String],
) -> Result<Vec<(Vec<u8>, i32)>> {
    sqlx::query_as::<_, (Vec<u8>, i32)>(
        "SELECT info_hash, file_index FROM torrent_files
             WHERE disk_path IN (SELECT value FROM json_each(?1))",
    )
    .bind(sqlx::types::Json(edited_paths))
    .fetch_all(db)
    .await
    .context("find torrent entries referencing edited paths failed")
}

// Scan exclusions apply to both kinds of proof. Only a displaced or
// removed name leaves the incumbent eligible to prove its bytes again.
#[derive(Clone, Copy)]
enum Copies {
    Alternates(Option<i64>),
    Remaining(i64),
}

impl Copies {
    fn run(self) -> Option<i64> {
        match self {
            Self::Alternates(run) => run,
            Self::Remaining(run) => Some(run),
        }
    }

    fn includes_incumbent(self) -> bool {
        matches!(self, Self::Remaining(_))
    }
}

async fn candidates<'a>(
    db: impl SqliteExecutor<'a>,
    hash: &[u8],
    file_index: i32,
    edited_paths: &[String],
    copies: Copies,
) -> Result<Vec<Candidate>> {
    Ok(sqlx::query_as::<_, (String, i64, i64, i64, Vec<u8>)>(
        "SELECT fl.path, mf.size, fl.inode, fl.device, mf.content_sha256
                 FROM file_locations fl
                 JOIN managed_files mf ON mf.id = fl.file_id
                 WHERE fl.file_id = (
                     SELECT MIN(file_id) FROM torrent_memberships
                     WHERE info_hash = ?1 AND file_index = ?2 HAVING COUNT(*) = 1
                 )
                 AND mf.paused = 0
                 AND (mf.size > 0 OR fl.path = (SELECT disk_path FROM torrent_files
                       WHERE info_hash = ?1 AND file_index = ?2))
                 AND (?5 OR fl.path NOT IN (SELECT value FROM json_each(?3)))
                 AND NOT EXISTS (SELECT 1 FROM scan_exclusions e WHERE e.run_id=?4
                   AND (fl.path=e.path OR (e.subtree=1 AND instr(fl.path,e.path||'/')=1)))
                 AND NOT EXISTS (SELECT 1 FROM scan_topic_exclusions e WHERE e.run_id=?4
                   AND e.info_hash=?1 AND (fl.path=e.path OR instr(fl.path,e.path||'/')=1))
                 ORDER BY fl.verified_at DESC, fl.id ASC",
    )
    .bind(hash)
    .bind(file_index)
    .bind(sqlx::types::Json(edited_paths))
    .bind(copies.run())
    .bind(copies.includes_incumbent())
    .fetch_all(db)
    .await?)
}

pub(crate) struct VerifiedAlternates {
    verified: HashMap<Candidate, Evidence>,
    copies: Copies,
}

/// A hint is scoped to the scan which withdrew the path. A membership or
/// piece credit must be earned afresh, even after recovery of that scan.
#[derive(Default)]
pub(crate) struct PreviousPaths {
    pub(super) run: i64,
    paths: HashMap<([u8; 20], i32), String>,
}

impl PreviousPaths {
    pub(super) fn includes(
        &self,
        slot: (&[u8], i32),
        paths: &std::collections::HashSet<&str>,
    ) -> bool {
        let Ok(topic) = <[u8; 20]>::try_from(slot.0) else {
            return false;
        };
        self.paths
            .get(&(topic, slot.1))
            .is_some_and(|path| paths.contains(path.as_str()))
    }

    pub(crate) fn take(&mut self, topic: [u8; 20], file: i32) -> Option<String> {
        self.paths.remove(&(topic, file))
    }
}

impl OwnDb {
    pub(crate) async fn previous_paths(&self, run: i64) -> Result<PreviousPaths> {
        let rows = sqlx::query_as::<_, (Vec<u8>, i32, String)>(
            "SELECT p.info_hash,p.file_index,p.path FROM scan_previous_paths p
             JOIN torrent_files f USING(info_hash,file_index)
             WHERE p.run_id=? AND COALESCE(f.disk_path,'')=''",
        )
        .bind(run)
        .fetch_all(&self.pool)
        .await?;
        let mut paths = HashMap::with_capacity(rows.len());
        for (hash, index, path) in rows {
            let topic = hash
                .as_slice()
                .try_into()
                .context("invalid former binding")?;
            paths.insert((topic, index), path);
        }
        Ok(PreviousPaths { run, paths })
    }
}

impl VerifiedAlternates {
    async fn replacement(
        &self,
        tx: &mut SqliteConnection,
        hash: &[u8],
        index: i32,
        paths: &[String],
    ) -> Result<Option<String>> {
        if self.verified.is_empty() {
            return Ok(None);
        }
        for candidate in candidates(tx, hash, index, paths, self.copies).await? {
            if let Some(expected) = self.verified.get(&candidate) {
                let path = candidate.0;
                let meta = match tokio::fs::symlink_metadata(&path).await {
                    Ok(meta) => meta,
                    Err(error) if self.copies.includes_incumbent() => {
                        return Err(error).context("recheck remaining copy");
                    }
                    Err(_) => continue,
                };
                if expected.matches(&meta) {
                    return Ok(Some(path));
                }
                anyhow::ensure!(
                    !self.copies.includes_incumbent(),
                    "remaining copy changed before recovery: {path}"
                );
            }
        }
        Ok(None)
    }
}

impl OwnDb {
    /// A newly opened or refreshed seed can race the catalog's edit queue.
    /// Only materialize pending paths that occur in this specific layout.
    pub(crate) async fn pending_withdrawals(
        &self,
        layout: &super::TorrentLayout,
    ) -> Result<std::collections::HashSet<String>> {
        let any: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM scan_ready)")
            .fetch_one(&self.pool)
            .await?;
        if !any {
            return Ok(Default::default());
        }
        let paths = layout
            .files
            .iter()
            .filter_map(|f| f.disk_path.to_str())
            .collect::<Vec<_>>();
        let mut guarded: std::collections::HashSet<String> = sqlx::query_scalar(
            "SELECT value FROM json_each(?1) AS paths
             WHERE EXISTS (SELECT 1 FROM scan_withdrawals w WHERE w.path=paths.value)
                OR EXISTS (SELECT 1 FROM file_locations fl JOIN scan_withdrawals w
                    ON w.device=fl.device AND w.inode=fl.inode WHERE fl.path=paths.value)",
        )
        .bind(sqlx::types::Json(&paths))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .collect();

        // The withdrawal itself can fail to commit. Until replay takes
        // the staged receipt, check the seed's actual directory entry
        // against the prepared stamp. Unchanged additions stay live.
        let pending = sqlx::query_as::<_,(String,i64,i64,i64,i64)>(
            "SELECT p.value,r.staged_device,r.staged_inode,r.staged_size,r.staged_mtime
             FROM json_each(?1) p CROSS JOIN scan_ready r ON r.canonical=p.value
             WHERE r.staged_device IS NOT NULL AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE receipt=r.id)
             UNION
             SELECT p.value,r.staged_device,r.staged_inode,r.staged_size,r.staged_mtime
             FROM json_each(?1) p CROSS JOIN file_locations fl ON fl.path=p.value
             CROSS JOIN scan_ready r ON r.staged_device=fl.device AND r.staged_inode=fl.inode
             WHERE NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE receipt=r.id)"
        ).bind(sqlx::types::Json(&paths)).fetch_all(&self.pool).await?;
        for (path, device, inode, size, mtime) in pending {
            let stamp = Stamp {
                device,
                inode,
                size,
                mtime,
            };
            if !guarded.contains(&path) && !stamp.matches(&path).await {
                guarded.insert(path);
            }
        }
        Ok(guarded)
    }

    /// Only inspect input paths and their recorded inode siblings. The
    /// caller checks for conflicts again under the publication writer.
    pub(crate) async fn import_identities(
        &self,
        paths: &[(&str, i64, i64)],
    ) -> Result<Vec<(usize, String, i64, Vec<u8>)>> {
        let rows = sqlx::query_as::<_, (i64, String, i64, Vec<u8>)>(
            "SELECT p.key,fl.path,fl.file_id,mf.content_sha256
             FROM json_each(?1) p CROSS JOIN file_locations fl
             CROSS JOIN managed_files mf ON mf.id=fl.file_id
             WHERE fl.path=json_extract(p.value,'$[0]') OR
               (fl.inode=json_extract(p.value,'$[1]') AND fl.device=json_extract(p.value,'$[2]'))",
        )
        .bind(sqlx::types::Json(paths))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(n, path, id, digest)| Ok((usize::try_from(n)?, path, id, digest)))
            .collect()
    }

    pub(crate) async fn edit_aliases(&self, inode: i64, device: i64) -> Result<Vec<String>> {
        Self::aliases_in(&self.pool, inode, device).await
    }

    pub(crate) async fn aliases_in<'a>(
        db: impl SqliteExecutor<'a>,
        inode: i64,
        device: i64,
    ) -> Result<Vec<String>> {
        Ok(
            sqlx::query_scalar("SELECT path FROM file_locations WHERE inode=? AND device=?")
                .bind(inode)
                .bind(device)
                .fetch_all(db)
                .await?,
        )
    }

    pub(crate) async fn verify_alternates(&self, paths: &[String]) -> Result<VerifiedAlternates> {
        self.verify_copies(paths, Copies::Alternates(None)).await
    }

    pub(crate) async fn verify_scan_alternates(
        &self,
        paths: &[String],
        run: i64,
    ) -> Result<VerifiedAlternates> {
        self.verify_copies(paths, Copies::Alternates(Some(run)))
            .await
    }

    pub(crate) async fn verify_remaining(
        &self,
        paths: &[String],
        run: i64,
    ) -> Result<VerifiedAlternates> {
        self.verify_copies(paths, Copies::Remaining(run)).await
    }

    async fn verify_copies(&self, paths: &[String], copies: Copies) -> Result<VerifiedAlternates> {
        let mut proofs = VerifiedAlternates {
            copies,
            verified: HashMap::new(),
        };
        if paths.is_empty() {
            return Ok(proofs);
        }
        for (hash, index) in affected(&self.pool, paths).await? {
            let mut unreadable = None;
            for candidate in candidates(&self.pool, &hash, index, paths, copies).await? {
                if proofs.verified.contains_key(&candidate) {
                    unreadable = None;
                    break;
                }
                let (candidate, proof) = tokio::task::spawn_blocking(move || {
                    let proof = Evidence::verify(&candidate);
                    (candidate, proof)
                })
                .await?;
                match proof {
                    Ok(Some(proof)) => {
                        proofs.verified.insert(candidate, proof);
                        unreadable = None;
                        break;
                    }
                    // An ordinary edit already disproved the binding.
                    // For a displaced or removed name the copy may itself
                    // be the incumbent. Do not discard it on an I/O error.
                    Err(error) if copies.includes_incumbent() => unreadable = Some(error),
                    _ => {}
                }
            }
            if let Some(error) = unreadable {
                return Err(error).context("verify remaining copy");
            }
        }
        Ok(proofs)
    }

    pub(crate) async fn invalidate_edited_paths(
        &self,
        edited_paths: &[String],
    ) -> Result<Vec<[u8; 20]>> {
        if edited_paths.is_empty() {
            return Ok(Vec::new());
        }
        let proofs = self.verify_alternates(edited_paths).await?;
        let mut tx = self.begin_scan_batch().await?;
        let topics = Self::invalidate_edits_in(&mut tx, edited_paths, &proofs).await?;
        tx.commit().await?;
        Ok(topics)
    }

    /// A replay can verify the original content again. Such receipts must
    /// refresh their live views even though no location changed identity.
    pub(crate) async fn revalidated_topics(
        tx: &mut SqliteConnection,
        paths: &[String],
    ) -> Result<Vec<[u8; 20]>> {
        affected(tx, paths)
            .await?
            .into_iter()
            .map(|(hash, _)| {
                hash.as_slice()
                    .try_into()
                    .context("invalid revalidated torrent identity")
            })
            .collect()
    }

    pub(crate) async fn invalidate_edits_in(
        tx: &mut SqliteConnection,
        edited_paths: &[String],
        proofs: &VerifiedAlternates,
    ) -> Result<Vec<[u8; 20]>> {
        if edited_paths.is_empty() {
            return Ok(Vec::new());
        }
        let mut affected_hashes = Vec::new();
        let mut orphaned_file_ids: Vec<i64> = Vec::new();
        for (hash, file_index) in affected(&mut *tx, edited_paths).await? {
            let hash_arr: [u8; 20] = hash
                .as_slice()
                .try_into()
                .context("invalid edited torrent identity")?;
            let replacement = proofs
                .replacement(tx, &hash, file_index, edited_paths)
                .await?;
            if let Some(alt_path) = replacement {
                sqlx::query(
                    "UPDATE torrent_files SET disk_path = ?3
                     WHERE info_hash = ?1 AND file_index = ?2",
                )
                .bind(hash.as_slice())
                .bind(file_index)
                .bind(alt_path)
                .execute(&mut *tx)
                .await?;
            } else {
                if let Copies::Alternates(Some(run)) = proofs.copies {
                    sqlx::query(
                        "INSERT INTO scan_previous_paths(run_id,info_hash,file_index,path)
                         SELECT r.id,f.info_hash,f.file_index,f.disk_path
                         FROM scan_runs r JOIN torrent_files f ON f.info_hash=?2 AND f.file_index=?3
                         WHERE r.id=?1 AND r.fast=1 AND r.retired=0 AND f.size>0 AND f.disk_path<>''
                         ON CONFLICT(run_id,info_hash,file_index) DO UPDATE SET path=excluded.path",
                    )
                    .bind(run)
                    .bind(hash.as_slice())
                    .bind(file_index)
                    .execute(&mut *tx)
                    .await?;
                }
                let member_ids = sqlx::query_scalar::<_, i64>(
                    "SELECT file_id FROM torrent_memberships
                     WHERE info_hash = ?1 AND file_index = ?2",
                )
                .bind(hash.as_slice())
                .bind(file_index)
                .fetch_all(&mut *tx)
                .await?;
                orphaned_file_ids.extend(member_ids);
                sqlx::query(
                    "DELETE FROM torrent_memberships
                     WHERE info_hash = ?1 AND file_index = ?2",
                )
                .bind(hash.as_slice())
                .bind(file_index)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE torrent_files SET disk_path = ''
                     WHERE info_hash = ?1 AND file_index = ?2",
                )
                .bind(hash.as_slice())
                .bind(file_index)
                .execute(&mut *tx)
                .await?;
            }
            if !affected_hashes.contains(&hash_arr) {
                affected_hashes.push(hash_arr);
            }
        }

        for &hash_arr in &affected_hashes {
            let Some((piece_length, meta_version)) = sqlx::query_as::<_, (i64, i32)>(
                "SELECT piece_length, meta_version FROM torrents WHERE info_hash = ?1",
            )
            .bind(hash_arr.as_slice())
            .fetch_optional(&mut *tx)
            .await?
            else {
                continue;
            };
            if piece_length <= 0 {
                continue;
            }
            let layout = Self::resolved_layout(
                &mut *tx,
                &hash_arr,
                TorrentVersion::from_db_int(meta_version),
                piece_length,
            )
            .await?;
            for file in layout.files.iter() {
                if file.is_padding || file.size == 0 || !file.disk_path.as_os_str().is_empty() {
                    continue;
                }
                let first = file.offset_in_torrent / piece_length;
                let last = (file.offset_in_torrent + file.size - 1) / piece_length;
                sqlx::query(
                    "UPDATE torrent_pieces SET have = 0
                     WHERE info_hash = ?1 AND have = 1 AND piece_index BETWEEN ?2 AND ?3",
                )
                .bind(hash_arr.as_slice())
                .bind(first)
                .bind(last)
                .execute(&mut *tx)
                .await?;
            }
            let remaining_have = sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM torrent_pieces WHERE info_hash = ?1 AND have = 1",
            )
            .bind(hash_arr.as_slice())
            .fetch_one(&mut *tx)
            .await?;
            if remaining_have == 0 {
                sqlx::query(
                    "UPDATE torrents SET state = 'registered'
                     WHERE info_hash = ?1 AND state = 'seeding'",
                )
                .bind(hash_arr.as_slice())
                .execute(&mut *tx)
                .await?;
            }
        }

        orphaned_file_ids.sort_unstable();
        orphaned_file_ids.dedup();
        for old_id in orphaned_file_ids {
            // Preserve paused=1 rows across automatic orphan pruning so pause
            // persists by content until explicit `remove-file` or `unregister --id`.
            sqlx::query(
                "DELETE FROM managed_files WHERE id = ?1
                 AND paused = 0
                 AND NOT EXISTS (SELECT 1 FROM file_locations WHERE file_id = ?1)
                 AND NOT EXISTS (SELECT 1 FROM torrent_memberships WHERE file_id = ?1)",
            )
            .bind(old_id)
            .execute(&mut *tx)
            .await
            .context("prune orphaned managed_file after edited-path invalidation")?;
        }

        Ok(affected_hashes)
    }
}
