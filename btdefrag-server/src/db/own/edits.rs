//! Prepare replacement evidence without holding a database connection. Recheck
//! both the membership and the verified filesystem identity at publication.
use super::{OwnDb, TorrentVersion};
use crate::storage::file_store::{FileDigest, Stamp};
use anyhow::{Context, Result};
use sqlx::{SqliteConnection, sqlite::SqliteExecutor};
use std::{collections::HashMap, os::unix::fs::MetadataExt};

type Candidate = (String, i64, i64, i64, Vec<u8>);

#[derive(PartialEq, Eq)]
struct Evidence {
    stamp: Stamp,
    ctime: (i64, i64),
}

impl Evidence {
    fn read(path: &str) -> Option<Self> {
        let meta = std::fs::symlink_metadata(path).ok()?;
        meta.is_file().then(|| Self {
            stamp: Stamp::from(&meta),
            ctime: (meta.ctime(), meta.ctime_nsec()),
        })
    }

    fn verify(candidate: &Candidate) -> Option<Self> {
        let (path, size, inode, device, digest) = candidate;
        let before = Self::read(path)?;
        let stamp = &before.stamp;
        if (stamp.size, stamp.inode, stamp.device) != (*size, *inode, *device) {
            return None;
        }
        let (actual, len, ino, dev, mtime) = FileDigest::new(std::path::Path::new(path))
            .sha256_checked()
            .ok()?;
        (actual.as_slice() == digest
            && (len, ino, dev, mtime) == (*size, *inode, *device, stamp.mtime)
            && before == Self::read(path)?)
        .then_some(before)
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

async fn candidates<'a>(
    db: impl SqliteExecutor<'a>,
    hash: &[u8],
    file_index: i32,
    edited_paths: &[String],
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
                 AND fl.path NOT IN (SELECT value FROM json_each(?3))
                 ORDER BY fl.verified_at DESC, fl.id ASC",
    )
    .bind(hash)
    .bind(file_index)
    .bind(sqlx::types::Json(edited_paths))
    .fetch_all(db)
    .await?)
}

#[derive(Default)]
pub(crate) struct VerifiedAlternates(HashMap<Candidate, Evidence>);

impl VerifiedAlternates {
    async fn replacement(
        &self,
        tx: &mut SqliteConnection,
        hash: &[u8],
        index: i32,
        paths: &[String],
    ) -> Result<Option<String>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        for candidate in candidates(tx, hash, index, paths).await? {
            if let Some(expected) = self.0.get(&candidate) {
                let path = candidate.0;
                let Ok(meta) = tokio::fs::symlink_metadata(&path).await else {
                    continue;
                };
                if meta.is_file()
                    && Stamp::from(&meta) == expected.stamp
                    && (meta.ctime(), meta.ctime_nsec()) == expected.ctime
                {
                    return Ok(Some(path));
                }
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
        let any: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM scan_withdrawals)")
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
        Ok(sqlx::query_scalar(
            "SELECT value FROM json_each(?1) AS paths
             WHERE EXISTS (SELECT 1 FROM scan_withdrawals w WHERE w.path=paths.value)
                OR EXISTS (SELECT 1 FROM file_locations fl JOIN scan_withdrawals w
                    ON w.device=fl.device AND w.inode=fl.inode WHERE fl.path=paths.value)",
        )
        .bind(sqlx::types::Json(paths))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .collect())
    }

    /// Include siblings only for an in-place overwrite, not a path replacement.
    /// Read only the requested path identities. This is a preflight for
    /// masking live offers, not authorization: publication checks the full
    /// set of edited paths again inside the write transaction.
    pub(crate) async fn import_identities(
        &self,
        paths: &[&str],
    ) -> Result<HashMap<String, (i64, Vec<u8>)>> {
        let rows = sqlx::query_as::<_, (String, i64, Vec<u8>)>(
            "SELECT fl.path, fl.file_id, mf.content_sha256
             FROM json_each(?1) p CROSS JOIN file_locations fl ON fl.path=p.value
             CROSS JOIN managed_files mf ON mf.id=fl.file_id",
        )
        .bind(sqlx::types::Json(paths))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(path, id, digest)| (path, (id, digest)))
            .collect())
    }

    pub(crate) async fn edit_aliases(
        &self,
        path: &str,
        inode: i64,
        device: i64,
    ) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar("SELECT alias.path FROM file_locations old
            JOIN file_locations alias ON alias.file_id=old.file_id AND alias.device=old.device AND alias.inode=old.inode
            WHERE old.path=? AND old.inode=? AND old.device=?")
            .bind(path).bind(inode).bind(device).fetch_all(&self.pool).await?)
    }

    pub(crate) async fn verify_alternates(&self, paths: &[String]) -> Result<VerifiedAlternates> {
        let mut proofs = VerifiedAlternates::default();
        if paths.is_empty() {
            return Ok(proofs);
        }
        for (hash, index) in affected(&self.pool, paths).await? {
            for candidate in candidates(&self.pool, &hash, index, paths).await? {
                if proofs.0.contains_key(&candidate) {
                    break;
                }
                let (candidate, proof) = tokio::task::spawn_blocking(move || {
                    let proof = Evidence::verify(&candidate);
                    (candidate, proof)
                })
                .await?;
                if let Some(proof) = proof {
                    proofs.0.insert(candidate, proof);
                    break;
                }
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
