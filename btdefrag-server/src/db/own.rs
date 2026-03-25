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
}
