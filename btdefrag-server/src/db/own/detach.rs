//! A location belongs to the catalog. Resolve all torrent references in
//! one transaction before forgetting a location shared by several swarms.
use super::{OwnDb, TorrentLayout, TorrentState, TorrentVersion, edits::Evidence};
use anyhow::{Context, Result, ensure};
use sqlx::types::Json;
use std::{collections::BTreeMap, os::unix::fs::MetadataExt};

type Topic = [u8; 20];

/// A registration belongs to the exact file that was indexed. Do not
/// substitute an unrelated file or a symlink left at the old path.
pub(super) struct RegisteredFile<'a> {
    pub path: &'a str,
    pub size: i64,
    pub inode: i64,
    pub device: i64,
}

impl RegisteredFile<'_> {
    // A same-size overwrite keeps the inode. Verify content once when
    // selecting an alternate, before allowing peers to use the new path.
    pub(super) async fn matches(&self, expected: &[u8]) -> Result<bool> {
        if !self.present().await {
            return Ok(false);
        }
        let path = std::path::PathBuf::from(self.path);
        Ok(tokio::task::spawn_blocking(move || {
            crate::storage::file_store::FileDigest::new(&path).sha256()
        })
        .await?
        .is_ok_and(|digest| digest.as_slice() == expected))
    }

    pub async fn present(&self) -> bool {
        tokio::fs::symlink_metadata(self.path)
            .await
            .is_ok_and(|stat| {
                stat.is_file()
                    && stat.len() == self.size as u64
                    && stat.ino() == self.inode as u64
                    && stat.dev() == self.device as u64
            })
    }
}

#[derive(Default)]
pub(crate) struct Detached<T> {
    pub(crate) torrents: BTreeMap<Topic, T>,
    pub(crate) unassigned: u32,
}

impl Detached<u32> {
    fn record(&mut self, raw: Vec<u8>, lost: bool) -> Result<()> {
        let hash = raw
            .try_into()
            .map_err(|_| anyhow::anyhow!("stored torrent identity has wrong length"))?;
        *self.torrents.entry(hash).or_default() += u32::from(lost);
        Ok(())
    }
}

struct Copies {
    file_id: i64,
    removed: Vec<String>,
}

impl Copies {
    async fn replacement(
        &self,
        db: &mut sqlx::SqliteConnection,
        hash: &[u8],
        index: i32,
        paths: &[String],
    ) -> Result<Option<String>> {
        // A rescan can assign the removed path to new content. Only an
        // unambiguous membership identifies what this torrent verified.
        let candidates = sqlx::query_as::<_, (String, i64, i64, i64, Vec<u8>)>(
            "SELECT fl.path,mf.size,fl.inode,fl.device,mf.content_sha256 FROM file_locations fl
             JOIN managed_files mf ON mf.id=fl.file_id
             WHERE fl.file_id=(SELECT MIN(file_id) FROM torrent_memberships
                      WHERE info_hash=?1 AND file_index=?2 HAVING COUNT(*)=1)
             AND mf.paused=0 AND mf.size>0
             AND NOT EXISTS (SELECT 1 FROM json_each(?3) p
                  WHERE fl.path=p.value OR instr(fl.path,p.value || '/')=1)
             ORDER BY fl.verified_at DESC, fl.id ASC",
        )
        .bind(hash)
        .bind(index)
        .bind(Json(paths))
        .fetch_all(db)
        .await?;
        for (path, size, inode, device, digest) in candidates {
            let location = RegisteredFile {
                path: &path,
                size,
                inode,
                device,
            };
            if location.matches(&digest).await? {
                return Ok(Some(path));
            }
        }
        Ok(None)
    }

    async fn forget(&self, db: &mut sqlx::SqliteConnection) -> Result<()> {
        sqlx::query(
            "DELETE FROM file_locations WHERE file_id=?1
             AND path IN (SELECT value FROM json_each(?2))",
        )
        .bind(self.file_id)
        .bind(Json(&self.removed))
        .execute(&mut *db)
        .await?;
        sqlx::query(
            "DELETE FROM managed_files WHERE id=?1
             AND NOT EXISTS (SELECT 1 FROM file_locations WHERE file_id=?1)",
        )
        .bind(self.file_id)
        .execute(db)
        .await?;
        Ok(())
    }

    async fn detach(
        &self,
        db: &mut sqlx::SqliteConnection,
        scope: Option<&Topic>,
        paths: &[String],
        change: &mut Detached<u32>,
    ) -> Result<()> {
        // Split the direct path and fallback membership lookups so both
        // use their indexes when detaching a directory of many files.
        let references = sqlx::query_as::<_, (Vec<u8>, i32)>(
            "SELECT info_hash,file_index FROM torrent_files
             WHERE disk_path IN (SELECT value FROM json_each(?1))
             UNION
             SELECT tm.info_hash,tm.file_index FROM torrent_memberships tm
             JOIN torrent_files tf USING(info_hash,file_index)
             WHERE tm.file_id=?2 AND tf.size>0 AND COALESCE(tf.disk_path,'')=''",
        )
        .bind(Json(&self.removed))
        .bind(self.file_id)
        .fetch_all(&mut *db)
        .await?;
        let (affected, other): (Vec<_>, Vec<_>) = references
            .into_iter()
            .partition(|(hash, _)| scope.is_none_or(|h| h.as_slice() == hash));
        if affected.is_empty() {
            if scope.is_some() {
                return Ok(());
            }
            change.unassigned += u32::try_from(self.removed.len())?;
        } else {
            let keep_paused_membership = if scope.is_none() {
                sqlx::query_scalar::<_, i64>(
                    "SELECT 1 FROM managed_files mf
                     WHERE mf.id = ?1 AND mf.paused != 0 AND mf.size > 0
                       AND EXISTS (
                           SELECT 1 FROM file_locations fl
                           WHERE fl.file_id = mf.id
                             AND NOT EXISTS (
                                 SELECT 1 FROM json_each(?2) p
                                 WHERE fl.path = p.value OR instr(fl.path, p.value || '/') = 1
                             )
                       )",
                )
                .bind(self.file_id)
                .bind(Json(paths))
                .fetch_optional(&mut *db)
                .await?
                .is_some()
            } else {
                false
            };
            for (hash, index) in affected {
                let next = self.replacement(db, &hash, index, paths).await?;
                sqlx::query(
                    "UPDATE torrent_files SET disk_path=?3
                     WHERE info_hash=?1 AND file_index=?2",
                )
                .bind(&hash)
                .bind(index)
                .bind(next.as_deref().unwrap_or_default())
                .execute(&mut *db)
                .await?;
                if next.is_none() && !keep_paused_membership {
                    sqlx::query(
                        "DELETE FROM torrent_memberships
                         WHERE info_hash=?1 AND file_index=?2",
                    )
                    .bind(&hash)
                    .bind(index)
                    .execute(&mut *db)
                    .await?;
                }
                change.record(hash, next.is_none() && !keep_paused_membership)?;
            }
        }
        if other.is_empty() {
            self.forget(db).await?;
        }
        Ok(())
    }
}

/// Target for atomic file unregistration inside a single transaction.
pub(crate) enum UnregisterTarget<'a> {
    Id(i64),
    ExactPath(&'a str),
}

/// Read-only verification plan produced before acquiring a SQLite write lock
/// to resume a paused managed file.
pub(crate) struct ResumePlan {
    file_id: i64,
    requested: (i64, String),
    verified_id: i64,
    membership_ids: Vec<i64>,
    pub(crate) verified_path: String,
    evidence: Evidence,
    pub(crate) torrents: BTreeMap<Topic, Vec<i32>>,
}

// Paused data slots have blank disk paths even after a detach. Compare
// membership row identities as well as topic/slot assignments so a
// removed and recreated binding cannot inherit an earlier proof.
async fn resume_memberships<'a>(
    db: impl sqlx::sqlite::SqliteExecutor<'a>,
    file_id: i64,
) -> Result<(Vec<i64>, BTreeMap<Topic, Vec<i32>>)> {
    let rows = sqlx::query_as::<_, (i64, Vec<u8>, i32)>(
        "SELECT tm.id,tm.info_hash,tm.file_index FROM torrent_memberships tm
         JOIN torrent_files tf USING(info_hash,file_index)
         WHERE tm.file_id=? AND tf.size>0 ORDER BY tm.id",
    )
    .bind(file_id)
    .fetch_all(db)
    .await?;
    let mut ids = Vec::with_capacity(rows.len());
    let mut topics = BTreeMap::<Topic, Vec<i32>>::new();
    for (id, hash, index) in rows {
        let topic = hash
            .try_into()
            .map_err(|_| anyhow::anyhow!("stored torrent identity has wrong length"))?;
        ids.push(id);
        topics.entry(topic).or_default().push(index);
    }
    Ok((ids, topics))
}

/// Capture before piece verification. A missing or unreadable sibling
/// may leave a hole without preventing unrelated pieces from verifying.
pub(crate) struct ResumeNeighbor {
    path: std::path::PathBuf,
    pieces: std::ops::RangeInclusive<i32>,
    before: std::io::Result<Option<Evidence>>,
}

impl ResumePlan {
    pub(crate) async fn neighbors(
        &self,
        layout: &TorrentLayout,
        piece_length: i64,
        scope: Option<&[i32]>,
    ) -> Result<Vec<ResumeNeighbor>> {
        ensure!(piece_length > 0, "invalid resume piece length");
        let mut neighbors = Vec::new();
        for file in layout.files.iter() {
            if file.is_padding
                || file.size == 0
                || file.disk_path.as_os_str().is_empty()
                || file.disk_path == std::path::Path::new(&self.verified_path)
            {
                continue;
            }
            let first = i32::try_from(file.offset_in_torrent / piece_length)?;
            let end = file
                .offset_in_torrent
                .checked_add(file.size)
                .context("resume extent overflow")?;
            let last = i32::try_from((end - 1) / piece_length)?;
            // Scoped resume builds an ordered set of piece indices.
            if let Some(scope) = scope {
                let start = scope.partition_point(|&piece| piece < first);
                if scope.get(start).is_none_or(|&piece| piece > last) {
                    continue;
                }
            }
            let before = tokio::fs::symlink_metadata(&file.disk_path)
                .await
                .map(|meta| Evidence::regular(&meta));
            neighbors.push(ResumeNeighbor {
                path: file.disk_path.clone(),
                pieces: first..=last,
                before,
            });
        }
        Ok(neighbors)
    }
}

/// Pre-verified piece availability update for one torrent during `resume_file`.
pub(crate) struct ResumeTorrentUpdate {
    pub(crate) info_hash: Topic,
    pub(crate) snapshot_paths: Vec<(i32, String)>,
    pub(crate) neighbors: Vec<ResumeNeighbor>,
    /// Piece indices checked during this resume (`None` for full-torrent BEP 30 Merkle).
    pub(crate) scoped_pieces: Option<Vec<i32>>,
    pub(crate) verified_pieces: Vec<i32>,
    pub(crate) merkle_leaves: Option<Vec<[u8; 20]>>,
}

impl OwnDb {
    #[cfg(test)]
    pub(crate) async fn abort_piece_invalidation(&self) -> Result<()> {
        sqlx::query(
            "CREATE TRIGGER abort_piece_update BEFORE UPDATE OF have ON torrent_pieces
            WHEN OLD.have=1 AND NEW.have=0 BEGIN SELECT RAISE(ABORT, 'test invalidation'); END",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    #[cfg(test)]
    pub(super) async fn detach_locations(
        &self,
        scope: Option<&Topic>,
        paths: &[String],
    ) -> Result<Detached<u32>> {
        self.detach_and_prepare(scope, paths, |lost, _, _, _| Ok(lost))
            .await
    }

    /// Build every replacement from the same transaction as path removal.
    /// Publish only after commit. A failed projection leaves all views intact.
    pub(crate) async fn detach_and_prepare<T>(
        &self,
        scope: Option<&Topic>,
        paths: &[String],
        prepare: impl FnMut(u32, TorrentLayout, Vec<i32>, TorrentState) -> Result<T>,
    ) -> Result<Detached<T>> {
        ensure!(
            !paths.is_empty() && paths.iter().all(|p| !p.is_empty()),
            "detach requires a nonempty path"
        );
        let mut writer = self.scan_writer().await?;
        let mut tx = writer.begin().await?;
        if let Some(topic) = scope {
            // A shared location may survive this detach. Exclude its subtree
            // from this topic only, for every outstanding scan (including
            // interrupted runs). Failure to detach rolls back the fence too.
            sqlx::query(
                "INSERT INTO scan_topic_exclusions(run_id,info_hash,path)
                 SELECT r.id,?1,p.value FROM scan_runs r CROSS JOIN json_each(?2) p
                 WHERE r.retired=0 ON CONFLICT DO NOTHING",
            )
            .bind(topic.as_slice())
            .bind(Json(paths))
            .execute(&mut *tx)
            .await?;
        } else {
            // Also fence pending paths not yet registered or even enumerated.
            sqlx::query(
                "INSERT INTO scan_exclusions(run_id,path,subtree)
                    SELECT r.id, p.value, 1 FROM scan_runs r CROSS JOIN json_each(?) p
                    WHERE r.retired=0 ON CONFLICT DO NOTHING",
            )
            .bind(Json(paths))
            .execute(&mut *tx)
            .await?;
        }
        let matching = sqlx::query_as::<_, (i64, String)>(
            "SELECT fl.file_id,fl.path FROM file_locations fl WHERE EXISTS (
                  SELECT 1 FROM json_each(?1) p
                  WHERE fl.path=p.value OR instr(fl.path,p.value || '/')=1
             )",
        )
        .bind(Json(paths))
        .fetch_all(&mut *tx)
        .await?;
        ensure!(
            scope.is_none() || !matching.is_empty(),
            "no managed files found matching the given paths"
        );
        let mut copies: BTreeMap<i64, Vec<String>> = BTreeMap::new();
        for (file_id, path) in matching {
            copies.entry(file_id).or_default().push(path);
        }
        let mut change = Detached::default();
        for (file_id, removed) in copies {
            Copies { file_id, removed }
                .detach(&mut tx, scope, paths, &mut change)
                .await?;
        }
        ensure!(
            scope.is_none() || !change.torrents.is_empty(),
            "no matching locations used by this torrent"
        );
        let torrents =
            Self::invalidate_and_prepare_torrents(&mut tx, change.torrents, prepare).await?;
        tx.commit().await.context("detach file locations")?;
        Ok(Detached {
            torrents,
            unassigned: change.unassigned,
        })
    }

    async fn invalidate_and_prepare_torrents<T>(
        tx: &mut sqlx::SqliteConnection,
        affected: BTreeMap<Topic, u32>,
        mut prepare: impl FnMut(u32, TorrentLayout, Vec<i32>, TorrentState) -> Result<T>,
    ) -> Result<BTreeMap<Topic, T>> {
        let mut torrents = BTreeMap::new();
        for (hash, lost) in affected {
            let (length, version, mut state) = sqlx::query_as::<_, (i64, i32, TorrentState)>(
                "SELECT piece_length,meta_version,state FROM torrents WHERE info_hash=?1",
            )
            .bind(hash.as_slice())
            .fetch_one(&mut *tx)
            .await?;
            ensure!(length > 0, "invalid piece length");
            let layout = Self::resolved_layout(
                &mut *tx,
                &hash,
                TorrentVersion::from_db_int(version),
                length,
            )
            .await?;
            // A file's lost pieces are contiguous, even for large files. Two
            // bounds avoid building a SQL parameter for every missing piece.
            for file in layout.files.iter() {
                if file.is_padding || file.size == 0 {
                    continue;
                }
                if !file.disk_path.as_os_str().is_empty()
                    && tokio::fs::symlink_metadata(&file.disk_path)
                        .await
                        .is_ok_and(|s| s.is_file())
                {
                    continue;
                }
                let first = file.offset_in_torrent / length;
                let last = (file.offset_in_torrent + file.size - 1) / length;
                sqlx::query("UPDATE torrent_pieces SET have=0 WHERE info_hash=?1 AND have=1 AND piece_index BETWEEN ?2 AND ?3")
                    .bind(hash.as_slice()).bind(first).bind(last).execute(&mut *tx).await?;
            }
            let indices = sqlx::query_scalar::<_, i32>(
                "SELECT piece_index FROM torrent_pieces WHERE info_hash=?1 AND have=1 ORDER BY piece_index",
            )
            .bind(hash.as_slice())
            .fetch_all(&mut *tx)
            .await?;
            if indices.is_empty() && state != TorrentState::Stopped {
                sqlx::query(
                    "UPDATE torrents SET state='registered'
                     WHERE info_hash=?1 AND state != 'stopped'",
                )
                .bind(hash.as_slice())
                .execute(&mut *tx)
                .await?;
                state = TorrentState::Registered;
            }
            torrents.insert(hash, prepare(lost, layout, indices, state)?);
        }
        Ok(torrents)
    }

    /// Pause sharing for the managed file at `disk_path` (content-level across
    /// all of its locations) without deleting `file_locations` or
    /// `torrent_memberships`. Clears data paths, invalidates affected pieces,
    /// and builds replacement views inside one transaction. Empty entries
    /// carry only a name. Keep it through pause and resume, since the empty
    /// digest cannot identify which location belongs to which entry.
    pub(crate) async fn pause_file_and_prepare<T>(
        &self,
        disk_path: &str,
        prepare: impl FnMut(u32, TorrentLayout, Vec<i32>, TorrentState) -> Result<T>,
    ) -> Result<Detached<T>> {
        ensure!(!disk_path.is_empty(), "pause requires a nonempty path");
        let mut writer = self.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let file_id =
            sqlx::query_scalar::<_, i64>("SELECT file_id FROM file_locations WHERE path = ?1")
                .bind(disk_path)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| anyhow::anyhow!("no managed file found at path: {disk_path}"))?;

        sqlx::query("UPDATE managed_files SET paused = 1 WHERE id = ?1")
            .bind(file_id)
            .execute(&mut *tx)
            .await?;

        let references = sqlx::query_as::<_, (Vec<u8>, i32)>(
            "SELECT tm.info_hash, tm.file_index FROM torrent_memberships tm
             JOIN torrent_files tf USING(info_hash,file_index)
             WHERE tm.file_id = ?1 AND tf.size > 0
             UNION
             SELECT info_hash, file_index FROM torrent_files
             WHERE size > 0 AND disk_path IN (SELECT path FROM file_locations WHERE file_id = ?1)",
        )
        .bind(file_id)
        .fetch_all(&mut *tx)
        .await?;

        let mut change = Detached::default();
        for (hash, index) in references {
            // Ensure UNION-only torrent_files references have a membership row
            // (only when the slot has no membership yet) so resume_file restores
            // the exact same set without creating duplicate memberships.
            sqlx::query(
                "INSERT INTO torrent_memberships (file_id, info_hash, file_index, path_in_torrent)
                 SELECT ?1, info_hash, file_index, path FROM torrent_files
                 WHERE info_hash = ?2 AND file_index = ?3
                   AND NOT EXISTS (
                       SELECT 1 FROM torrent_memberships
                       WHERE info_hash = ?2 AND file_index = ?3
                   )
                 ON CONFLICT (file_id, info_hash, file_index) DO NOTHING",
            )
            .bind(file_id)
            .bind(&hash)
            .bind(index)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE torrent_files SET disk_path = ''
                 WHERE info_hash = ?1 AND file_index = ?2",
            )
            .bind(&hash)
            .bind(index)
            .execute(&mut *tx)
            .await?;
            change.record(hash, true)?;
        }

        let torrents =
            Self::invalidate_and_prepare_torrents(&mut tx, change.torrents, prepare).await?;
        tx.commit().await.context("pause managed file")?;
        Ok(Detached {
            torrents,
            unassigned: 0,
        })
    }

    /// Read-only preparation for resuming a paused managed file: locates the
    /// file and hashes candidate locations on disk WITHOUT holding a SQLite
    /// write lock, returning the verified location and affected memberships.
    pub(crate) async fn plan_resume_file(&self, disk_path: &str) -> Result<ResumePlan> {
        ensure!(!disk_path.is_empty(), "resume requires a nonempty path");
        let (requested_id, file_id, size, digest) = sqlx::query_as::<_, (i64, i64, i64, Vec<u8>)>(
            "SELECT fl.id,mf.id, mf.size, mf.content_sha256
             FROM file_locations fl
             JOIN managed_files mf ON mf.id = fl.file_id
             WHERE fl.path = ?1",
        )
        .bind(disk_path)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no managed file found at path: {disk_path}"))?;

        let candidates = sqlx::query_as::<_, (i64, String, i64, i64)>(
            "SELECT id,path, inode, device FROM file_locations
             WHERE file_id = ?1 AND (?3 > 0 OR path = ?2)
             ORDER BY CASE WHEN path = ?2 THEN 0 ELSE 1 END, verified_at DESC, id ASC",
        )
        .bind(file_id)
        .bind(disk_path)
        .bind(size)
        .fetch_all(&self.pool)
        .await?;

        let mut verified = None;
        for (location_id, path, inode, device) in candidates {
            // Keep the stamp from the digest read, not a later stat
            // that could already describe a same-size overwrite.
            let candidate = (path, size, inode, device, digest.clone());
            let (path, proof) = tokio::task::spawn_blocking(move || {
                let proof = Evidence::verify(&candidate);
                (candidate.0, proof)
            })
            .await?;
            match proof {
                Ok(Some(evidence)) => {
                    verified = Some((location_id, path, evidence));
                    break;
                }
                Ok(None) => continue,
                Err(error) => log::debug!("resume copy unavailable at {path}: {error:#}"),
            }
        }
        let (verified_id, verified_path, evidence) = verified.ok_or_else(|| {
            crate::swarm::catalog::CatalogError::conflict(format!(
                "managed file at {disk_path} is missing or modified on disk; rescan before resuming"
            ))
        })?;

        let (membership_ids, torrents) = resume_memberships(&self.pool, file_id).await?;
        Ok(ResumePlan {
            file_id,
            requested: (requested_id, disk_path.to_owned()),
            verified_id,
            verified_path,
            evidence,
            membership_ids,
            torrents,
        })
    }

    /// Atomically commit a planned resume inside one `BEGIN IMMEDIATE`
    /// transaction: re-checks the verified location's stat metadata, verifies
    /// that no concurrent download changed sibling `torrent_files.disk_path`
    /// bindings since planning, clears `managed_files.paused`, restores
    /// `torrent_files.disk_path`, merges scoped (or full Merkle) piece credit,
    /// downgrades 0-piece non-stopped torrents to `registered`, and prepares
    /// replacement views from the complete post-update bitfield before commit.
    pub(crate) async fn commit_resume_file<T>(
        &self,
        plan: &ResumePlan,
        updates: &[ResumeTorrentUpdate],
        mut prepare: impl FnMut(TorrentLayout, Vec<i32>, TorrentState) -> Result<T>,
    ) -> Result<BTreeMap<Topic, T>> {
        let mut writer = self.scan_writer().await?;
        let mut tx = writer.begin().await?;
        // A location can be untracked without changing the disk at all.
        // Check both the user's selection and the copy we intend to bind.
        let current = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM file_locations WHERE file_id=?1 AND id=?2 AND path=?3)
             AND EXISTS(SELECT 1 FROM file_locations WHERE file_id=?1 AND id=?4 AND path=?5)",
        )
        .bind(plan.file_id)
        .bind(plan.requested.0)
        .bind(&plan.requested.1)
        .bind(plan.verified_id)
        .bind(&plan.verified_path)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(current, "file location changed during resume; retry");
        let (ids, topics) = resume_memberships(&mut *tx, plan.file_id).await?;
        ensure!(
            ids == plan.membership_ids && topics == plan.torrents,
            "file memberships changed during resume; retry"
        );
        let meta = tokio::fs::symlink_metadata(&plan.verified_path)
            .await
            .with_context(|| {
                format!(
                    "managed file at {} changed on disk during resume; retry",
                    plan.verified_path
                )
            })?;
        ensure!(
            plan.evidence.matches(&meta),
            "managed file at {} changed on disk during resume; retry",
            plan.verified_path
        );

        // Guard against concurrent downloads publishing a sibling file between
        // planning and commit so we never overwrite newly credited pieces.
        for update in updates {
            let current_paths = sqlx::query_as::<_, (i32, String)>(
                "SELECT file_index, COALESCE(disk_path, '') FROM torrent_files
                 WHERE info_hash = ?1 ORDER BY file_index",
            )
            .bind(update.info_hash.as_slice())
            .fetch_all(&mut *tx)
            .await?;
            ensure!(
                current_paths == update.snapshot_paths,
                "concurrent torrent layout change during resume; retry"
            );
            if !update.neighbors.is_empty() {
                let credited = update
                    .verified_pieces
                    .iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>();
                for neighbor in &update.neighbors {
                    if credited.range(neighbor.pieces.clone()).next().is_none() {
                        continue;
                    }
                    let path = &neighbor.path;
                    let before = neighbor.before.as_ref().map_err(|error| {
                        anyhow::anyhow!("check resume neighbor {}: {error}", path.display())
                    })?;
                    let meta = tokio::fs::symlink_metadata(path)
                        .await
                        .with_context(|| format!("recheck resume neighbor {}", path.display()))?;
                    ensure!(
                        before.as_ref().is_some_and(|stamp| stamp.matches(&meta)),
                        "neighbor {} changed during resume; retry",
                        path.display()
                    );
                }
            }
        }

        sqlx::query("UPDATE managed_files SET paused = 0 WHERE id = ?1")
            .bind(plan.file_id)
            .execute(&mut *tx)
            .await?;

        for (hash, file_indices) in &plan.torrents {
            for &index in file_indices {
                sqlx::query(
                    "UPDATE torrent_files SET disk_path = ?3
                     WHERE info_hash = ?1 AND file_index = ?2 AND COALESCE(disk_path, '') = ''",
                )
                .bind(hash.as_slice())
                .bind(index)
                .bind(&plan.verified_path)
                .execute(&mut *tx)
                .await?;
            }
        }

        let mut prepared = BTreeMap::new();
        for update in updates {
            let hash = &update.info_hash;
            if let Some(ref leaves) = update.merkle_leaves {
                sqlx::query("DELETE FROM torrent_pieces WHERE info_hash = ?1")
                    .bind(hash.as_slice())
                    .execute(&mut *tx)
                    .await?;
                Self::insert_piece_batches(&mut tx, hash, leaves).await?;
                sqlx::query("DELETE FROM torrent_merkle_proofs WHERE info_hash = ?1")
                    .bind(hash.as_slice())
                    .execute(&mut *tx)
                    .await?;
            }
            if let Some(ref scope) = update.scoped_pieces {
                if !scope.is_empty() {
                    sqlx::query(
                        "UPDATE torrent_pieces SET have = 0
                         WHERE info_hash = ?1 AND have = 1
                           AND piece_index IN (SELECT value FROM json_each(?2))",
                    )
                    .bind(hash.as_slice())
                    .bind(Json(scope))
                    .execute(&mut *tx)
                    .await?;
                }
            } else {
                sqlx::query("UPDATE torrent_pieces SET have = 0 WHERE info_hash = ?1 AND have = 1")
                    .bind(hash.as_slice())
                    .execute(&mut *tx)
                    .await?;
            }
            for &piece_idx in &update.verified_pieces {
                sqlx::query(
                    "UPDATE torrent_pieces SET have = 1
                     WHERE info_hash = ?1 AND piece_index = ?2",
                )
                .bind(hash.as_slice())
                .bind(piece_idx)
                .execute(&mut *tx)
                .await?;
            }

            let (length, version, mut state) = sqlx::query_as::<_, (i64, i32, TorrentState)>(
                "SELECT piece_length, meta_version, state FROM torrents WHERE info_hash = ?1",
            )
            .bind(hash.as_slice())
            .fetch_one(&mut *tx)
            .await?;
            ensure!(length > 0, "invalid piece length");
            let indices = sqlx::query_scalar::<_, i32>(
                "SELECT piece_index FROM torrent_pieces
                 WHERE info_hash = ?1 AND have = 1 ORDER BY piece_index",
            )
            .bind(hash.as_slice())
            .fetch_all(&mut *tx)
            .await?;
            if indices.is_empty() && state != TorrentState::Stopped {
                sqlx::query(
                    "UPDATE torrents SET state = 'registered'
                     WHERE info_hash = ?1 AND state != 'stopped'",
                )
                .bind(hash.as_slice())
                .execute(&mut *tx)
                .await?;
                state = TorrentState::Registered;
            }
            let layout =
                Self::resolved_layout(&mut tx, hash, TorrentVersion::from_db_int(version), length)
                    .await?;
            prepared.insert(*hash, prepare(layout, indices, state)?);
        }

        tx.commit().await.context("commit resume managed file")?;
        Ok(prepared)
    }

    /// Atomically unregister a managed file by ID or exact path in one
    /// transaction, building replacement `SeedView` projections before commit.
    /// Returns `(existed, Detached<T>)`.
    pub(crate) async fn unregister_and_prepare<T>(
        &self,
        target: UnregisterTarget<'_>,
        prepare: impl FnMut(u32, TorrentLayout, Vec<i32>, TorrentState) -> Result<T>,
    ) -> Result<(bool, Detached<T>)> {
        let waiting = std::time::Instant::now();
        let mut writer = self.scan_writer().await?;
        let mut tx = writer.begin().await?;
        log::debug!("unregister acquire_us={}", waiting.elapsed().as_micros());
        let matching: Vec<(i64, String)> = match target {
            UnregisterTarget::Id(file_id) => {
                let rows = sqlx::query_as::<_, (i64, String)>(
                    "SELECT file_id, path FROM file_locations WHERE file_id = ?1",
                )
                .bind(file_id)
                .fetch_all(&mut *tx)
                .await?;
                if rows.is_empty() {
                    let deleted = sqlx::query("DELETE FROM managed_files WHERE id = ?1")
                        .bind(file_id)
                        .execute(&mut *tx)
                        .await?;
                    tx.commit().await.context("delete orphaned managed_file")?;
                    return Ok((
                        deleted.rows_affected() > 0,
                        Detached {
                            torrents: BTreeMap::new(),
                            unassigned: 0,
                        },
                    ));
                }
                rows
            }
            UnregisterTarget::ExactPath(path) => {
                if path.is_empty() {
                    return Ok((
                        false,
                        Detached {
                            torrents: BTreeMap::new(),
                            unassigned: 0,
                        },
                    ));
                }
                let rows = sqlx::query_as::<_, (i64, String)>(
                    "SELECT file_id, path FROM file_locations WHERE path = ?1",
                )
                .bind(path)
                .fetch_all(&mut *tx)
                .await?;
                if rows.is_empty() {
                    return Ok((
                        false,
                        Detached {
                            torrents: BTreeMap::new(),
                            unassigned: 0,
                        },
                    ));
                }
                rows
            }
        };

        let removed_paths: Vec<String> = matching.iter().map(|(_, p)| p.clone()).collect();
        let mut copies: BTreeMap<i64, Vec<String>> = BTreeMap::new();
        for (file_id, path) in matching {
            copies.entry(file_id).or_default().push(path);
        }
        let mut change = Detached::default();
        for (file_id, removed) in copies {
            Copies { file_id, removed }
                .detach(&mut tx, None, &removed_paths, &mut change)
                .await?;
        }

        let torrents =
            Self::invalidate_and_prepare_torrents(&mut tx, change.torrents, prepare).await?;
        tx.commit().await.context("unregister file locations")?;
        Ok((
            true,
            Detached {
                torrents,
                unassigned: change.unassigned,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn path_selection_is_literal_and_a_failed_batch_changes_nothing() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let literal = "/library/movie_100%";
        let paths = [
            format!("{literal}/a"),
            format!("{literal}/b"),
            "/library/movie-100x/c".to_owned(),
        ];
        for (i, path) in paths.iter().enumerate() {
            let id = db.upsert_managed_file(&[i as u8; 32], 1024).await?;
            db.upsert_file_location(id, path, 100 + i as i64, 1).await?;
        }
        assert!(db.detach_locations(None, &[String::new()]).await.is_err());
        sqlx::query("CREATE TRIGGER fail_second BEFORE DELETE ON file_locations WHEN OLD.inode=101 BEGIN SELECT RAISE(ABORT,'busy file'); END")
            .execute(&db.pool).await?;
        assert!(db.detach_locations(None, &[literal.into()]).await.is_err());
        assert_eq!(db.list_managed_files().await?.len(), 3);
        sqlx::query("DROP TRIGGER fail_second")
            .execute(&db.pool)
            .await?;
        let batch = db.detach_locations(None, &[literal.into()]).await?;
        assert_eq!(batch.unassigned, 2);
        assert_eq!(
            db.find_file_paths_matching(&paths).await?,
            [paths[2].clone()]
        );
        Ok(())
    }
}
