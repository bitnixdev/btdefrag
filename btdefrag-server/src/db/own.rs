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
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, Vec<String>, String, i64)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded
             FROM torrents WHERE state = 'seeding'",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_seeding_torrents failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(info_hash, name, piece_length, total_size, tracker_urls, state, uploaded)| {
                    TorrentRow {
                        info_hash,
                        name,
                        piece_length,
                        total_size,
                        tracker_urls,
                        state,
                        uploaded,
                    }
                },
            )
            .collect())
    }

    /// Get all torrents.
    pub async fn get_all_torrents(&self) -> Result<Vec<TorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, Vec<String>, String, i64)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded
             FROM torrents ORDER BY added_at DESC",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_all_torrents failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(info_hash, name, piece_length, total_size, tracker_urls, state, uploaded)| {
                    TorrentRow {
                        info_hash,
                        name,
                        piece_length,
                        total_size,
                        tracker_urls,
                        state,
                        uploaded,
                    }
                },
            )
            .collect())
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
}
