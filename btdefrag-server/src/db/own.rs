use anyhow::{Context, Result};
use sqlx::postgres::PgPool;

/// btdefrag's own PostgreSQL database for tracking managed files,
/// locations, and torrent memberships.
#[derive(Clone)]
pub struct OwnDb {
    pool: PgPool,
}

#[derive(Debug, Clone)]
pub struct ManagedFile {
    pub id: i64,
    pub content_sha256: Vec<u8>,
    pub size: i64,
}

#[derive(Debug, Clone)]
pub struct FileLocation {
    pub id: i64,
    pub file_id: i64,
    pub path: String,
    pub inode: i64,
    pub device: i64,
}

/// A group of file locations sharing the same content but with different inodes
/// on the same device — candidates for hardlink deduplication.
#[derive(Debug)]
pub struct DedupGroup {
    pub file: ManagedFile,
    pub locations: Vec<FileLocation>,
}

impl OwnDb {
    /// Connect to the database and run migrations.
    pub async fn connect(db_url: &str) -> Result<Self> {
        let pool = PgPool::connect(db_url)
            .await
            .context("failed to connect to btdefrag database")?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("failed to run database migrations")?;

        Ok(Self { pool })
    }

    /// Check database connectivity.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .context("database ping failed")?;
        Ok(())
    }

    /// Insert or update a managed file by SHA-256, returning its id.
    pub async fn upsert_managed_file(&self, sha256: &[u8], size: i64) -> Result<i64> {
        let row = sqlx::query_scalar::<_, i64>(
            "INSERT INTO managed_files (content_sha256, size)
             VALUES ($1, $2)
             ON CONFLICT (content_sha256) DO UPDATE SET size = EXCLUDED.size
             RETURNING id",
        )
        .bind(sha256)
        .bind(size)
        .fetch_one(&self.pool)
        .await
        .context("upsert_managed_file failed")?;

        Ok(row)
    }

    /// Insert or update a file location, refreshing verified_at on conflict.
    pub async fn upsert_file_location(
        &self,
        file_id: i64,
        path: &str,
        inode: i64,
        device: i64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO file_locations (file_id, path, inode, device)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (path) DO UPDATE SET
                file_id = EXCLUDED.file_id,
                inode = EXCLUDED.inode,
                device = EXCLUDED.device,
                verified_at = now()",
        )
        .bind(file_id)
        .bind(path)
        .bind(inode)
        .bind(device)
        .execute(&self.pool)
        .await
        .context("upsert_file_location failed")?;

        Ok(())
    }

    /// Find a managed file by its SHA-256 hash.
    pub async fn find_by_sha256(&self, sha256: &[u8]) -> Result<Option<ManagedFile>> {
        let row = sqlx::query_as::<_, (i64, Vec<u8>, i64)>(
            "SELECT id, content_sha256, size FROM managed_files WHERE content_sha256 = $1",
        )
        .bind(sha256)
        .fetch_optional(&self.pool)
        .await
        .context("find_by_sha256 failed")?;

        Ok(row.map(|(id, content_sha256, size)| ManagedFile {
            id,
            content_sha256,
            size,
        }))
    }

    /// Find a file location by inode and device.
    pub async fn find_location_by_inode(
        &self,
        inode: i64,
        device: i64,
    ) -> Result<Option<FileLocation>> {
        let row = sqlx::query_as::<_, (i64, i64, String, i64, i64)>(
            "SELECT id, file_id, path, inode, device
             FROM file_locations WHERE inode = $1 AND device = $2
             LIMIT 1",
        )
        .bind(inode)
        .bind(device)
        .fetch_optional(&self.pool)
        .await
        .context("find_location_by_inode failed")?;

        Ok(row.map(|(id, file_id, path, inode, device)| FileLocation {
            id,
            file_id,
            path,
            inode,
            device,
        }))
    }

    /// Find files with 2+ locations on the same device but different inodes — dedup candidates.
    pub async fn find_hardlink_candidates(&self) -> Result<Vec<DedupGroup>> {
        // First find file_ids that have locations with different inodes on the same device.
        let candidate_ids = sqlx::query_as::<_, (i64,)>(
            "SELECT DISTINCT l1.file_id
             FROM file_locations l1
             JOIN file_locations l2 ON l1.file_id = l2.file_id
                AND l1.device = l2.device
                AND l1.inode != l2.inode",
        )
        .fetch_all(&self.pool)
        .await
        .context("find_hardlink_candidates query failed")?;

        let mut groups = Vec::new();
        for (file_id,) in candidate_ids {
            let file_row = sqlx::query_as::<_, (i64, Vec<u8>, i64)>(
                "SELECT id, content_sha256, size FROM managed_files WHERE id = $1",
            )
            .bind(file_id)
            .fetch_optional(&self.pool)
            .await
            .context("fetch managed_file failed")?;

            let Some((id, content_sha256, size)) = file_row else {
                continue;
            };

            let locations = sqlx::query_as::<_, (i64, i64, String, i64, i64)>(
                "SELECT id, file_id, path, inode, device
                 FROM file_locations WHERE file_id = $1
                 ORDER BY verified_at ASC",
            )
            .bind(file_id)
            .fetch_all(&self.pool)
            .await
            .context("fetch file_locations failed")?;

            let locations: Vec<FileLocation> = locations
                .into_iter()
                .map(|(id, file_id, path, inode, device)| FileLocation {
                    id,
                    file_id,
                    path,
                    inode,
                    device,
                })
                .collect();

            groups.push(DedupGroup {
                file: ManagedFile {
                    id,
                    content_sha256,
                    size,
                },
                locations,
            });
        }

        Ok(groups)
    }

    /// List all managed files with their locations.
    pub async fn list_managed_files(&self) -> Result<Vec<(ManagedFile, Vec<FileLocation>)>> {
        let files = sqlx::query_as::<_, (i64, Vec<u8>, i64)>(
            "SELECT id, content_sha256, size FROM managed_files ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await
        .context("list_managed_files failed")?;

        let mut results = Vec::new();
        for (id, content_sha256, size) in files {
            let locations = sqlx::query_as::<_, (i64, i64, String, i64, i64)>(
                "SELECT id, file_id, path, inode, device
                 FROM file_locations WHERE file_id = $1
                 ORDER BY path",
            )
            .bind(id)
            .fetch_all(&self.pool)
            .await
            .context("list file_locations failed")?;

            let locs: Vec<FileLocation> = locations
                .into_iter()
                .map(|(loc_id, file_id, path, inode, device)| FileLocation {
                    id: loc_id,
                    file_id,
                    path,
                    inode,
                    device,
                })
                .collect();

            results.push((
                ManagedFile {
                    id,
                    content_sha256,
                    size,
                },
                locs,
            ));
        }
        Ok(results)
    }

    /// Unregister a file by path: remove the location, and if no locations remain,
    /// remove the managed_file and memberships too. Returns true if something was removed.
    pub async fn unregister_file_by_path(&self, path: &str) -> Result<bool> {
        let loc = sqlx::query_as::<_, (i64, i64)>(
            "SELECT id, file_id FROM file_locations WHERE path = $1",
        )
        .bind(path)
        .fetch_optional(&self.pool)
        .await
        .context("find location by path failed")?;

        let Some((loc_id, file_id)) = loc else {
            return Ok(false);
        };

        sqlx::query("DELETE FROM file_locations WHERE id = $1")
            .bind(loc_id)
            .execute(&self.pool)
            .await
            .context("delete file_location failed")?;

        let remaining = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM file_locations WHERE file_id = $1",
        )
        .bind(file_id)
        .fetch_one(&self.pool)
        .await
        .context("count remaining locations failed")?;

        if remaining == 0 {
            sqlx::query("DELETE FROM torrent_memberships WHERE file_id = $1")
                .bind(file_id)
                .execute(&self.pool)
                .await
                .context("delete memberships failed")?;

            sqlx::query("DELETE FROM managed_files WHERE id = $1")
                .bind(file_id)
                .execute(&self.pool)
                .await
                .context("delete managed_file failed")?;
        }

        Ok(true)
    }

    /// Unregister a managed file by id: remove all locations, memberships, and the file itself.
    /// Returns true if the file existed.
    pub async fn unregister_file_by_id(&self, file_id: i64) -> Result<bool> {
        let exists = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM managed_files WHERE id = $1",
        )
        .bind(file_id)
        .fetch_one(&self.pool)
        .await
        .context("check file exists failed")?;

        if exists == 0 {
            return Ok(false);
        }

        sqlx::query("DELETE FROM file_locations WHERE file_id = $1")
            .bind(file_id)
            .execute(&self.pool)
            .await
            .context("delete file_locations failed")?;

        sqlx::query("DELETE FROM torrent_memberships WHERE file_id = $1")
            .bind(file_id)
            .execute(&self.pool)
            .await
            .context("delete memberships failed")?;

        sqlx::query("DELETE FROM managed_files WHERE id = $1")
            .bind(file_id)
            .execute(&self.pool)
            .await
            .context("delete managed_file failed")?;

        Ok(true)
    }

    /// Create memberships for torrent_files that have a disk_path matching a file_location.
    pub async fn reconcile_memberships_by_disk_path(&self) -> Result<u64> {
        let result = sqlx::query(
            "INSERT INTO torrent_memberships (file_id, info_hash, file_index, path_in_torrent)
             SELECT DISTINCT fl.file_id, tf.info_hash, tf.file_index, tf.path
             FROM torrent_files tf
             JOIN file_locations fl ON fl.path = tf.disk_path
             WHERE tf.disk_path != ''
             ON CONFLICT (file_id, info_hash, file_index) DO NOTHING",
        )
        .execute(&self.pool)
        .await
        .context("reconcile_memberships_by_disk_path failed")?;

        let created = result.rows_affected();
        if created > 0 {
            log::info!("reconciled {created} membership(s) via disk_path");
        }
        Ok(created)
    }

    /// Find torrent_files that have no membership record yet, along with
    /// candidate managed_files matched by size.
    /// Returns (info_hash, file_index, path_in_torrent, piece_length, file_offset,
    ///          file_id, file_location_path).
    pub async fn find_unresolved_torrent_files(
        &self,
    ) -> Result<Vec<UnresolvedTorrentFile>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, i32, String, i64, i64, i64, String)>(
            "SELECT tf.info_hash, tf.file_index, tf.path AS path_in_torrent, t.piece_length,
                    COALESCE((SELECT SUM(tf2.size) FROM torrent_files tf2
                              WHERE tf2.info_hash = tf.info_hash AND tf2.file_index < tf.file_index), 0)::bigint AS file_offset,
                    mf.id AS file_id, fl.path AS disk_path
             FROM torrent_files tf
             JOIN torrents t ON t.info_hash = tf.info_hash
             JOIN managed_files mf ON mf.size = tf.size
             JOIN file_locations fl ON fl.file_id = mf.id
             LEFT JOIN torrent_memberships tm
                 ON tm.info_hash = tf.info_hash AND tm.file_index = tf.file_index AND tm.file_id = mf.id
             WHERE tm.id IS NULL
             ORDER BY tf.info_hash, tf.file_index",
        )
        .fetch_all(&self.pool)
        .await
        .context("find_unresolved_torrent_files failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(info_hash, file_index, path_in_torrent, piece_length, file_offset, file_id, disk_path)| {
                    UnresolvedTorrentFile {
                        info_hash,
                        file_index,
                        path_in_torrent,
                        piece_length,
                        file_offset,
                        file_id,
                        disk_path,
                    }
                },
            )
            .collect())
    }

    /// Reset torrents stuck in 'verifying' (from interrupted runs) back to 'registered'.
    pub async fn reset_verifying_torrents(&self) -> Result<u64> {
        let result = sqlx::query(
            "UPDATE torrents SET state = 'registered' WHERE state = 'verifying'",
        )
        .execute(&self.pool)
        .await
        .context("reset_verifying_torrents failed")?;
        let count = result.rows_affected();
        if count > 0 {
            log::info!("reset {} torrent(s) from 'verifying' to 'registered'", count);
        }
        Ok(count)
    }

    /// Get torrent memberships with torrent state for a managed file.
    pub async fn get_file_torrent_info(&self, file_id: i64) -> Result<Vec<FileTorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, i32, String, String, String)>(
            "SELECT tm.info_hash, tm.file_index, tm.path_in_torrent, t.name, t.state
             FROM torrent_memberships tm
             JOIN torrents t ON t.info_hash = tm.info_hash
             WHERE tm.file_id = $1
             ORDER BY t.name",
        )
        .bind(file_id)
        .fetch_all(&self.pool)
        .await
        .context("get_file_torrent_info failed")?;

        Ok(rows
            .into_iter()
            .map(|(info_hash, file_index, path_in_torrent, torrent_name, state)| FileTorrentRow {
                info_hash,
                file_index,
                path_in_torrent,
                torrent_name,
                state,
            })
            .collect())
    }

    /// Count total managed files.
    pub async fn count_managed_files(&self) -> Result<u64> {
        let count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM managed_files")
                .fetch_one(&self.pool)
                .await
                .context("count_managed_files failed")?;
        Ok(count as u64)
    }

    /// Count tracked torrents.
    pub async fn count_tracked_torrents(&self) -> Result<u64> {
        let count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM torrents")
                .fetch_one(&self.pool)
                .await
                .context("count_tracked_torrents failed")?;
        Ok(count as u64)
    }

    /// Remove a file location by id.
    pub async fn remove_location(&self, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM file_locations WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .context("remove_location failed")?;
        Ok(())
    }

    /// Find managed files by size, returning (file_id, disk_path) pairs.
    /// Used for content-based file resolution when adding torrents.
    pub async fn find_managed_files_by_size(&self, size: i64) -> Result<Vec<(i64, String)>> {
        let rows = sqlx::query_as::<_, (i64, String)>(
            "SELECT mf.id, fl.path
             FROM managed_files mf
             JOIN file_locations fl ON fl.file_id = mf.id
             WHERE mf.size = $1
             ORDER BY fl.verified_at DESC",
        )
        .bind(size)
        .fetch_all(&self.pool)
        .await
        .context("find_managed_files_by_size failed")?;

        Ok(rows)
    }

    // ---- Torrent seeding methods ----

    /// Insert or update a torrent record.
    pub async fn upsert_torrent(
        &self,
        info_hash: &[u8],
        name: &str,
        piece_length: i64,
        total_size: i64,
        tracker_urls: &[String],
        our_peer_id: &[u8],
        listen_port: i32,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, piece_length, total_size, tracker_urls, our_peer_id, listen_port)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (info_hash) DO UPDATE SET
                name = EXCLUDED.name,
                tracker_urls = EXCLUDED.tracker_urls,
                our_peer_id = EXCLUDED.our_peer_id,
                listen_port = EXCLUDED.listen_port",
        )
        .bind(info_hash)
        .bind(name)
        .bind(piece_length)
        .bind(total_size)
        .bind(tracker_urls)
        .bind(our_peer_id)
        .bind(listen_port)
        .execute(&self.pool)
        .await
        .context("upsert_torrent failed")?;
        Ok(())
    }

    /// Delete a torrent and all associated data (files, pieces via CASCADE).
    pub async fn delete_torrent(&self, info_hash: &[u8]) -> Result<()> {
        sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
            .bind(info_hash)
            .execute(&self.pool)
            .await
            .context("delete_torrent failed")?;
        Ok(())
    }

    /// Update torrent state.
    pub async fn update_torrent_state(&self, info_hash: &[u8], state: &str) -> Result<()> {
        sqlx::query("UPDATE torrents SET state = $2 WHERE info_hash = $1")
            .bind(info_hash)
            .bind(state)
            .execute(&self.pool)
            .await
            .context("update_torrent_state failed")?;
        Ok(())
    }

    /// Update torrent uploaded bytes.
    pub async fn update_torrent_uploaded(&self, info_hash: &[u8], uploaded: u64) -> Result<()> {
        sqlx::query("UPDATE torrents SET uploaded = $2 WHERE info_hash = $1")
            .bind(info_hash)
            .bind(uploaded as i64)
            .execute(&self.pool)
            .await
            .context("update_torrent_uploaded failed")?;
        Ok(())
    }

    /// Update peer count for a torrent.
    pub async fn update_peer_count(&self, info_hash: &[u8], peer_count: i32) -> Result<()> {
        sqlx::query("UPDATE torrents SET peer_count = $2 WHERE info_hash = $1")
            .bind(info_hash)
            .bind(peer_count)
            .execute(&self.pool)
            .await
            .context("update_peer_count failed")?;
        Ok(())
    }

    /// Update announce timing.
    pub async fn update_torrent_announce(
        &self,
        info_hash: &[u8],
        interval: i32,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE torrents SET
                last_announce_at = now(),
                next_announce_at = now() + ($2 || ' seconds')::interval,
                tracker_interval = $2
             WHERE info_hash = $1",
        )
        .bind(info_hash)
        .bind(interval)
        .execute(&self.pool)
        .await
        .context("update_torrent_announce failed")?;
        Ok(())
    }

    /// Insert torrent files with their resolved disk paths.
    pub async fn insert_torrent_files(
        &self,
        info_hash: &[u8],
        files: &[TorrentFileInsert],
    ) -> Result<()> {
        for f in files {
            sqlx::query(
                "INSERT INTO torrent_files (info_hash, file_index, path, size, disk_path)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (info_hash, file_index) DO UPDATE SET
                    path = EXCLUDED.path,
                    size = EXCLUDED.size,
                    disk_path = EXCLUDED.disk_path",
            )
            .bind(info_hash)
            .bind(f.file_index)
            .bind(&f.path)
            .bind(f.size)
            .bind(&f.disk_path)
            .execute(&self.pool)
            .await
            .context("insert_torrent_files failed")?;
        }
        Ok(())
    }

    /// Update the cached disk_path for a torrent file.
    pub async fn update_torrent_file_disk_path(
        &self,
        info_hash: &[u8],
        file_index: i32,
        disk_path: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE torrent_files SET disk_path = $3
             WHERE info_hash = $1 AND file_index = $2",
        )
        .bind(info_hash)
        .bind(file_index)
        .bind(disk_path)
        .execute(&self.pool)
        .await
        .context("update_torrent_file_disk_path failed")?;
        Ok(())
    }

    /// Remove torrent memberships for files at the given disk paths, but only if
    /// the file has no other locations outside the detached paths.
    /// Returns the number of memberships removed.
    pub async fn remove_memberships_by_paths(
        &self,
        info_hash: &[u8],
        disk_paths: &[String],
    ) -> Result<u64> {
        if disk_paths.is_empty() {
            return Ok(0);
        }
        // Only remove memberships for files whose ALL locations are in the detached set
        let result = sqlx::query(
            "DELETE FROM torrent_memberships
             WHERE info_hash = $1
               AND file_id IN (
                   SELECT DISTINCT fl.file_id
                   FROM file_locations fl
                   WHERE fl.path = ANY($2)
                     AND NOT EXISTS (
                         SELECT 1 FROM file_locations fl2
                         WHERE fl2.file_id = fl.file_id
                           AND fl2.path != ALL($2)
                     )
               )",
        )
        .bind(info_hash)
        .bind(disk_paths)
        .execute(&self.pool)
        .await
        .context("remove_memberships_by_paths failed")?;
        Ok(result.rows_affected())
    }

    /// Switch torrent_files.disk_path to an alternative file_location if the current
    /// disk_path is being detached but the file has other locations.
    pub async fn reroute_torrent_file_paths(
        &self,
        info_hash: &[u8],
        detached_paths: &[String],
    ) -> Result<u64> {
        if detached_paths.is_empty() {
            return Ok(0);
        }
        // Find alternative file locations by matching content_sha256:
        // torrent_files → torrent_memberships → managed_files (content_sha256)
        //   → managed_files (same sha256) → file_locations (any path not being detached)
        // This finds ANY file_location with the same content, not just ones
        // that already have torrent_memberships.
        let result = sqlx::query(
            "UPDATE torrent_files tf SET disk_path = alt.path
             FROM (
                 SELECT DISTINCT ON (tf2.file_index) tf2.file_index, fl2.path
                 FROM torrent_files tf2
                 JOIN torrent_memberships tm ON tm.info_hash = tf2.info_hash
                     AND tm.file_index = tf2.file_index
                 JOIN managed_files mf ON mf.id = tm.file_id
                 JOIN managed_files mf2 ON mf2.content_sha256 = mf.content_sha256
                 JOIN file_locations fl2 ON fl2.file_id = mf2.id
                 WHERE tf2.info_hash = $1
                   AND fl2.path != ALL($2)
                 ORDER BY tf2.file_index, fl2.verified_at DESC
             ) alt
             WHERE tf.info_hash = $1
               AND tf.file_index = alt.file_index
               AND tf.disk_path = ANY($2)",
        )
        .bind(info_hash)
        .bind(detached_paths)
        .execute(&self.pool)
        .await
        .context("reroute_torrent_file_paths failed")?;
        Ok(result.rows_affected())
    }

    /// Clear disk_path for torrent files whose current disk_path is in the given list.
    pub async fn clear_torrent_file_disk_paths(
        &self,
        info_hash: &[u8],
        disk_paths: &[String],
    ) -> Result<()> {
        if disk_paths.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE torrent_files SET disk_path = ''
             WHERE info_hash = $1 AND disk_path = ANY($2)",
        )
        .bind(info_hash)
        .bind(disk_paths)
        .execute(&self.pool)
        .await
        .context("clear_torrent_file_disk_paths failed")?;
        Ok(())
    }

    /// Mark specific pieces as not-have.
    pub async fn mark_pieces_not_have(&self, info_hash: &[u8], piece_indices: &[i32]) -> Result<()> {
        if piece_indices.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE torrent_pieces SET have = false
             WHERE info_hash = $1 AND piece_index = ANY($2)",
        )
        .bind(info_hash)
        .bind(piece_indices)
        .execute(&self.pool)
        .await
        .context("mark_pieces_not_have failed")?;
        Ok(())
    }

    /// Reset all pieces to have=false for a torrent.
    pub async fn reset_pieces_have(&self, info_hash: &[u8]) -> Result<()> {
        sqlx::query(
            "UPDATE torrent_pieces SET have = false WHERE info_hash = $1",
        )
        .bind(info_hash)
        .execute(&self.pool)
        .await
        .context("reset_pieces_have failed")?;
        Ok(())
    }

    /// Find all disk paths from file_locations that are under any of the given directory prefixes
    /// or exactly match the given file paths.
    pub async fn find_file_paths_matching(&self, paths: &[String]) -> Result<Vec<String>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        // Build a query that matches exact paths OR paths starting with "dir/"
        // For each input path, it could be a file (exact match) or directory (prefix match)
        let rows = sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT fl.path FROM file_locations fl
             WHERE fl.path = ANY($1)
                OR EXISTS (
                    SELECT 1 FROM unnest($1::text[]) AS p
                    WHERE fl.path LIKE p || '/%'
                )",
        )
        .bind(paths)
        .fetch_all(&self.pool)
        .await
        .context("find_file_paths_matching failed")?;
        Ok(rows)
    }

    /// Get the relative path of a torrent file within the torrent.
    pub async fn get_torrent_file_path(
        &self,
        info_hash: &[u8],
        file_index: i32,
    ) -> Result<String> {
        let path = sqlx::query_scalar::<_, String>(
            "SELECT path FROM torrent_files WHERE info_hash = $1 AND file_index = $2",
        )
        .bind(info_hash)
        .bind(file_index)
        .fetch_one(&self.pool)
        .await
        .context("get_torrent_file_path failed")?;
        Ok(path)
    }

    /// Find all torrents that contain a file at the given absolute disk path.
    pub async fn find_torrents_by_disk_path(&self, disk_path: &str) -> Result<Vec<Vec<u8>>> {
        let rows = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT DISTINCT info_hash FROM torrent_files WHERE disk_path = $1",
        )
        .bind(disk_path)
        .fetch_all(&self.pool)
        .await
        .context("find_torrents_by_disk_path failed")?;

        Ok(rows)
    }

    /// Find all torrents linked to files at the given file_locations paths (via memberships).
    pub async fn find_torrents_by_file_paths(&self, paths: &[String]) -> Result<Vec<Vec<u8>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT DISTINCT tm.info_hash
             FROM torrent_memberships tm
             JOIN file_locations fl ON fl.file_id = tm.file_id
             WHERE fl.path = ANY($1)",
        )
        .bind(paths)
        .fetch_all(&self.pool)
        .await
        .context("find_torrents_by_file_paths failed")?;

        Ok(rows)
    }

    /// Insert torrent pieces (SHA-1 hashes) in bulk using UNNEST.
    pub async fn insert_torrent_pieces(
        &self,
        info_hash: &[u8],
        pieces: &[[u8; 20]],
    ) -> Result<()> {
        // Process in chunks to avoid oversized queries
        for chunk_start in (0..pieces.len()).step_by(5000) {
            let chunk_end = (chunk_start + 5000).min(pieces.len());
            let chunk = &pieces[chunk_start..chunk_end];

            let indices: Vec<i32> = (chunk_start..chunk_end).map(|i| i as i32).collect();
            let hashes: Vec<Vec<u8>> = chunk.iter().map(|h| h.to_vec()).collect();
            let info_hashes: Vec<Vec<u8>> = vec![info_hash.to_vec(); chunk.len()];

            sqlx::query(
                "INSERT INTO torrent_pieces (info_hash, piece_index, sha1_hash)
                 SELECT * FROM UNNEST($1::bytea[], $2::int[], $3::bytea[])
                 ON CONFLICT (info_hash, piece_index) DO NOTHING",
            )
            .bind(&info_hashes)
            .bind(&indices)
            .bind(&hashes)
            .execute(&self.pool)
            .await
            .context("insert_torrent_pieces failed")?;
        }
        Ok(())
    }

    /// Mark multiple pieces as verified (have = true) in a single query.
    pub async fn mark_pieces_have(&self, info_hash: &[u8], piece_indices: &[i32]) -> Result<()> {
        if piece_indices.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE torrent_pieces SET have = true
             WHERE info_hash = $1 AND piece_index = ANY($2)",
        )
        .bind(info_hash)
        .bind(piece_indices)
        .execute(&self.pool)
        .await
        .context("mark_pieces_have failed")?;
        Ok(())
    }

    /// Get piece indices that we have for a torrent (for building bitfield).
    pub async fn get_have_piece_indices(&self, info_hash: &[u8]) -> Result<Vec<i32>> {
        let rows = sqlx::query_scalar::<_, i32>(
            "SELECT piece_index FROM torrent_pieces WHERE info_hash = $1 AND have = true ORDER BY piece_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_have_piece_indices failed")?;

        Ok(rows)
    }

    /// Count verified pieces for a torrent.
    pub async fn count_have_pieces(&self, info_hash: &[u8]) -> Result<(u32, u32)> {
        let row = sqlx::query_as::<_, (i64, i64)>(
            "SELECT
                COUNT(*) FILTER (WHERE have = true),
                COUNT(*)
             FROM torrent_pieces WHERE info_hash = $1",
        )
        .bind(info_hash)
        .fetch_one(&self.pool)
        .await
        .context("count_have_pieces failed")?;

        Ok((row.0 as u32, row.1 as u32))
    }

    /// Get torrents in 'seeding' state for resumption on startup.
    pub async fn get_seeding_torrents(&self) -> Result<Vec<TorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, Vec<String>, String, i64, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count
             FROM torrents WHERE state = 'seeding'
             ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_seeding_torrents failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count)| {
                    TorrentRow {
                        info_hash,
                        name,
                        piece_length,
                        total_size,
                        tracker_urls,
                        state,
                        uploaded,
                        peer_count,
                    }
                },
            )
            .collect())
    }

    /// Get torrents not currently seeding (registered, stopped, etc.) — candidates for resolution.
    pub async fn get_inactive_torrents(&self) -> Result<Vec<TorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, Vec<String>, String, i64, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count
             FROM torrents WHERE state NOT IN ('seeding', 'verifying')
             ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_registered_torrents failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count)| {
                    TorrentRow {
                        info_hash,
                        name,
                        piece_length,
                        total_size,
                        tracker_urls,
                        state,
                        uploaded,
                        peer_count,
                    }
                },
            )
            .collect())
    }

    /// Get all torrents.
    pub async fn get_all_torrents(&self) -> Result<Vec<TorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, Vec<String>, String, i64, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count
             FROM torrents ORDER BY added_at DESC",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_all_torrents failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count)| {
                    TorrentRow {
                        info_hash,
                        name,
                        piece_length,
                        total_size,
                        tracker_urls,
                        state,
                        uploaded,
                        peer_count,
                    }
                },
            )
            .collect())
    }

    // ---- Download tracking methods ----

    /// Create a new download record, returning its id.
    pub async fn create_download(&self, target_path: &str, target_size: i64) -> Result<i64> {
        let id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO downloads (target_path, target_size, state)
             VALUES ($1, $2, 'pending')
             RETURNING id",
        )
        .bind(target_path)
        .bind(target_size)
        .fetch_one(&self.pool)
        .await
        .context("create_download failed")?;
        Ok(id)
    }

    /// Create a download source record.
    pub async fn create_download_source(
        &self,
        download_id: i64,
        info_hash: &[u8],
        file_index: i32,
        file_offset: i64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO download_sources (download_id, info_hash, file_index, file_offset_in_torrent)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (download_id, info_hash) DO NOTHING",
        )
        .bind(download_id)
        .bind(info_hash)
        .bind(file_index)
        .bind(file_offset)
        .execute(&self.pool)
        .await
        .context("create_download_source failed")?;
        Ok(())
    }

    /// Update download progress counters.
    pub async fn update_download_progress(
        &self,
        download_id: i64,
        bytes_downloaded: i64,
        bytes_verified: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE downloads SET bytes_downloaded = $2, bytes_verified = $3 WHERE id = $1",
        )
        .bind(download_id)
        .bind(bytes_downloaded)
        .bind(bytes_verified)
        .execute(&self.pool)
        .await
        .context("update_download_progress failed")?;
        Ok(())
    }

    /// Complete a download, linking it to a managed file.
    pub async fn complete_download(&self, download_id: i64, file_id: i64) -> Result<()> {
        sqlx::query(
            "UPDATE downloads SET state = 'complete', file_id = $2, completed_at = now(),
                    bytes_verified = target_size
             WHERE id = $1",
        )
        .bind(download_id)
        .bind(file_id)
        .execute(&self.pool)
        .await
        .context("complete_download failed")?;
        Ok(())
    }

    /// Update download state.
    pub async fn update_download_state(&self, download_id: i64, state: &str) -> Result<()> {
        sqlx::query("UPDATE downloads SET state = $2 WHERE id = $1")
            .bind(download_id)
            .bind(state)
            .execute(&self.pool)
            .await
            .context("update_download_state failed")?;
        Ok(())
    }

    /// Get all non-complete downloads.
    pub async fn get_active_downloads(&self) -> Result<Vec<DownloadRow>> {
        let rows = sqlx::query_as::<_, (i64, Option<i64>, String, i64, String, i64, i64)>(
            "SELECT id, file_id, target_path, target_size, state, bytes_downloaded, bytes_verified
             FROM downloads
             ORDER BY created_at DESC",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_active_downloads failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(id, file_id, target_path, target_size, state, bytes_downloaded, bytes_verified)| {
                    DownloadRow {
                        id,
                        file_id,
                        target_path,
                        target_size,
                        state,
                        bytes_downloaded,
                        bytes_verified,
                    }
                },
            )
            .collect())
    }

    /// Get download sources for a download.
    pub async fn get_download_sources(&self, download_id: i64) -> Result<Vec<DownloadSourceRow>> {
        let rows = sqlx::query_as::<_, (i64, Vec<u8>, i32, i64, String, i64)>(
            "SELECT id, info_hash, file_index, file_offset_in_torrent, state, bytes_from_source
             FROM download_sources WHERE download_id = $1",
        )
        .bind(download_id)
        .fetch_all(&self.pool)
        .await
        .context("get_download_sources failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(id, info_hash, file_index, file_offset_in_torrent, state, bytes_from_source)| {
                    DownloadSourceRow {
                        id,
                        info_hash,
                        file_index,
                        file_offset_in_torrent,
                        state,
                        bytes_from_source,
                    }
                },
            )
            .collect())
    }

    // ---- Torrent membership methods ----

    /// Get torrent memberships for a managed file.
    pub async fn get_memberships_for_file(&self, file_id: i64) -> Result<Vec<MembershipRow>> {
        let rows = sqlx::query_as::<_, (i64, Vec<u8>, i32, String)>(
            "SELECT id, info_hash, file_index, path_in_torrent
             FROM torrent_memberships WHERE file_id = $1",
        )
        .bind(file_id)
        .fetch_all(&self.pool)
        .await
        .context("get_memberships_for_file failed")?;

        Ok(rows
            .into_iter()
            .map(|(id, info_hash, file_index, path_in_torrent)| MembershipRow {
                id,
                info_hash,
                file_index,
                path_in_torrent,
            })
            .collect())
    }

    /// Insert a torrent membership linking a managed file to a torrent.
    pub async fn insert_torrent_membership(
        &self,
        file_id: i64,
        info_hash: &[u8],
        file_index: i32,
        path_in_torrent: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO torrent_memberships (file_id, info_hash, file_index, path_in_torrent)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (file_id, info_hash, file_index) DO NOTHING",
        )
        .bind(file_id)
        .bind(info_hash)
        .bind(file_index)
        .bind(path_in_torrent)
        .execute(&self.pool)
        .await
        .context("insert_torrent_membership failed")?;
        Ok(())
    }

    // ---- Additional torrent data methods ----

    /// Get torrent info by info_hash.
    pub async fn get_torrent_info(&self, info_hash: &[u8]) -> Result<Option<TorrentRow>> {
        let row = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, Vec<String>, String, i64, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count
             FROM torrents WHERE info_hash = $1",
        )
        .bind(info_hash)
        .fetch_optional(&self.pool)
        .await
        .context("get_torrent_info failed")?;

        Ok(row.map(
            |(info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count)| {
                TorrentRow {
                    info_hash,
                    name,
                    piece_length,
                    total_size,
                    tracker_urls,
                    state,
                    uploaded,
                    peer_count,
                }
            },
        ))
    }

    /// Get file sizes for all files in a torrent.
    pub async fn get_torrent_file_sizes(&self, info_hash: &[u8]) -> Result<Vec<(i32, i64)>> {
        let rows = sqlx::query_as::<_, (i32, i64)>(
            "SELECT file_index, size FROM torrent_files WHERE info_hash = $1 ORDER BY file_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_torrent_file_sizes failed")?;
        Ok(rows)
    }

    /// Get piece hashes for a torrent.
    pub async fn get_piece_hashes(&self, info_hash: &[u8]) -> Result<Vec<(i32, [u8; 20])>> {
        let rows = sqlx::query_as::<_, (i32, Vec<u8>)>(
            "SELECT piece_index, sha1_hash FROM torrent_pieces
             WHERE info_hash = $1 ORDER BY piece_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_piece_hashes failed")?;

        Ok(rows
            .into_iter()
            .map(|(idx, hash)| {
                let mut h = [0u8; 20];
                if hash.len() >= 20 {
                    h.copy_from_slice(&hash[..20]);
                }
                (idx, h)
            })
            .collect())
    }

    /// Update left_bytes for a torrent (used for leeching announces).
    pub async fn update_torrent_left(&self, info_hash: &[u8], left: i64) -> Result<()> {
        sqlx::query("UPDATE torrents SET left_bytes = $2 WHERE info_hash = $1")
            .bind(info_hash)
            .bind(left)
            .execute(&self.pool)
            .await
            .context("update_torrent_left failed")?;
        Ok(())
    }

    /// Get the file layout for a torrent (joins torrent_files with file_locations).
    pub async fn get_torrent_layout(&self, info_hash: &[u8]) -> Result<Vec<TorrentFileLayout>> {
        // First try to resolve via torrent_memberships -> file_locations
        let rows = sqlx::query_as::<_, (i32, String, i64)>(
            "SELECT tf.file_index, tf.path, tf.size
             FROM torrent_files tf
             WHERE tf.info_hash = $1
             ORDER BY tf.file_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_torrent_layout failed")?;

        // Try to find disk paths via torrent_memberships + file_locations
        let mut layout = Vec::new();
        let mut offset = 0i64;

        for (file_index, path, size) in rows {
            // Try to get actual disk path from file_locations via torrent_memberships
            let disk_path_row = sqlx::query_scalar::<_, String>(
                "SELECT fl.path FROM torrent_memberships tm
                 JOIN file_locations fl ON fl.file_id = tm.file_id
                 WHERE tm.info_hash = $1 AND tm.file_index = $2
                 LIMIT 1",
            )
            .bind(info_hash)
            .bind(file_index)
            .fetch_optional(&self.pool)
            .await
            .context("get disk path failed")?;

            let disk_path = match disk_path_row {
                Some(p) => std::path::PathBuf::from(p),
                None => {
                    // Fallback: use torrent_files path directly
                    // This requires the data directory to be known, which we get from
                    // the torrent name + file path. For resumed torrents, we need the
                    // path stored somewhere. Use file_locations as a fallback.
                    let fallback = sqlx::query_scalar::<_, String>(
                        "SELECT fl.path FROM file_locations fl
                         WHERE fl.path LIKE '%' || $1
                         LIMIT 1",
                    )
                    .bind(&path)
                    .fetch_optional(&self.pool)
                    .await
                    .context("fallback disk path failed")?;

                    match fallback {
                        Some(p) => std::path::PathBuf::from(p),
                        None => std::path::PathBuf::from(&path),
                    }
                }
            };

            layout.push(TorrentFileLayout {
                file_index,
                disk_path,
                size,
                offset_in_torrent: offset,
            });
            offset += size;
        }

        Ok(layout)
    }
}

#[derive(Debug, Clone)]
pub struct TorrentFileLayout {
    pub file_index: i32,
    pub disk_path: std::path::PathBuf,
    pub size: i64,
    pub offset_in_torrent: i64,
}

#[derive(Debug, Clone)]
pub struct TorrentFileInsert {
    pub file_index: i32,
    pub path: String,
    pub size: i64,
    pub disk_path: String,
}

#[derive(Debug, Clone)]
pub struct TorrentRow {
    pub info_hash: Vec<u8>,
    pub name: String,
    pub piece_length: i64,
    pub total_size: i64,
    pub tracker_urls: Vec<String>,
    pub state: String,
    pub uploaded: i64,
    pub peer_count: i32,
}

#[derive(Debug, Clone)]
pub struct DownloadRow {
    pub id: i64,
    pub file_id: Option<i64>,
    pub target_path: String,
    pub target_size: i64,
    pub state: String,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
}

#[derive(Debug, Clone)]
pub struct DownloadSourceRow {
    pub id: i64,
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub file_offset_in_torrent: i64,
    pub state: String,
    pub bytes_from_source: i64,
}

#[derive(Debug, Clone)]
pub struct MembershipRow {
    pub id: i64,
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub path_in_torrent: String,
}

#[derive(Debug, Clone)]
pub struct UnresolvedTorrentFile {
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub piece_length: i64,
    pub file_offset: i64, // byte offset of this file within the torrent
    pub file_id: i64,
    pub disk_path: String,
}

#[derive(Debug, Clone)]
pub struct FileTorrentRow {
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub torrent_name: String,
    pub state: String,
}
