mod browse;
pub(crate) mod candidates;
mod coverage;
mod detach;
pub(crate) mod discovery;
mod edits;
pub(crate) use edits::PreviousPaths;
mod library;
pub(crate) mod matching;
pub(crate) mod memberships;
pub(crate) use detach::{ResumeTorrentUpdate, UnregisterTarget};
pub(crate) mod hints;
mod magnets;
pub use magnets::{PendingMagnetRow, PendingMagnetState};
mod state;
pub use state::{DownloadState, TorrentState};
mod merkle;
mod registration;
use anyhow::{Context, Result, bail};
use sqlx::QueryBuilder;
use sqlx::sqlite::SqlitePool;
use std::collections::HashSet;

use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::storage::layout::{TorrentFile, TorrentLayout};
use crate::torrent::{Metainfo, Verification};

mod updates;
pub(crate) use updates::Admission;
#[cfg(test)]
mod admission_faults;
mod web_seeds;

struct SlotLayout<'a> {
    info_hash: &'a [u8],
    piece_length: i64,
    meta_version: TorrentVersion,
    torrent_state: TorrentState,
}
/// Use the same keys as the fast comparison plan and borrow candidate paths.
struct FastTargets<'a> {
    sizes: HashSet<i64>,
    ids: HashSet<i64>,
    paths: HashSet<&'a str>,
    previous: &'a PreviousPaths,
}

impl FastTargets<'_> {
    fn includes(&self, slot: (&[u8], i32), size: i64, id: Option<i64>, path: Option<&str>) -> bool {
        self.sizes.contains(&size)
            || id.is_some_and(|i| self.ids.contains(&i))
            || match path {
                Some(path) => self.paths.contains(path),
                None => self.previous.includes(slot, &self.paths),
            }
    }
}

#[derive(Clone, Copy)]
enum SlotSelection<'a> {
    Snapshot(Option<&'a [i64]>),
    Fast(&'a FastTargets<'a>),
    Recheck,
}

#[derive(Debug)]
pub(crate) struct SelectionChanged(Vec<i32>);

impl SelectionChanged {
    pub(crate) fn into_indices(self) -> Vec<i32> {
        self.0
    }
}

impl std::fmt::Display for SelectionChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.len() {
            1 => f.write_str(
                "A selected file is already linked or downloading. No downloads started.",
            ),
            n => write!(
                f,
                "{n} selected files are already linked or downloading. No downloads started."
            ),
        }
    }
}

impl std::error::Error for SelectionChanged {}

/// btdefrag's own SQLite database for tracking managed files,
/// locations, and torrent memberships.
#[derive(Clone)]
pub struct OwnDb {
    pool: SqlitePool,
    publications: updates::PublicationLocks,
    scan_writes: std::sync::Arc<tokio::sync::Mutex<()>>,
}

/// Hold the FIFO turn through COMMIT. Field order returns the connection
/// before the next writer is admitted, including on cancellation.
pub(crate) struct ScanWriter<'a> {
    conn: sqlx::pool::PoolConnection<sqlx::Sqlite>,
    _turn: tokio::sync::MutexGuard<'a, ()>,
    pub admission: std::time::Duration,
    pub pool: std::time::Duration,
}

impl ScanWriter<'_> {
    pub(crate) async fn begin(&mut self) -> Result<sqlx::Transaction<'_, sqlx::Sqlite>> {
        use sqlx::Connection;
        Ok(self.conn.begin_with("BEGIN IMMEDIATE").await?)
    }

    fn report_slow_write(&self, operation: &str, execution: std::time::Duration) {
        if self.admission + self.pool + execution >= std::time::Duration::from_secs(1) {
            log::warn!(
                "slow database write operation={operation} admission_ms={} pool_ms={} execution_ms={}",
                self.admission.as_millis(),
                self.pool.as_millis(),
                execution.as_millis()
            );
        }
    }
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

/// Parse tracker URLs from JSON stored in the database.
/// Handles both the current tiered format `[["url1","url2"],["backup"]]`
/// and the legacy flat format `["url1","url2","backup"]`.
fn parse_tracker_urls(json: &str) -> Result<Vec<Vec<String>>> {
    // Try tiered format first
    if let Ok(tiers) = serde_json::from_str::<Vec<Vec<String>>>(json) {
        return Ok(tiers);
    }
    // Fall back to legacy flat format — wrap in a single tier
    if let Ok(flat) = serde_json::from_str::<Vec<String>>(json) {
        if flat.is_empty() {
            return Ok(vec![]);
        }
        return Ok(vec![flat]);
    }
    bail!("tracker URLs are not valid JSON")
}

fn torrent_row_from_db(
    row: (
        Vec<u8>,
        String,
        i64,
        i64,
        String,
        TorrentState,
        i64,
        i32,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        i32,
    ),
) -> Result<TorrentRow> {
    Ok(TorrentRow {
        info_hash: row.0,
        name: row.1,
        piece_length: row.2,
        total_size: row.3,
        tracker_url_tiers: parse_tracker_urls(&row.4)?,
        state: row.5,
        uploaded: row.6,
        peer_count: row.7,
        info_dict: row.8,
        info_hash_v2: row.9,
        meta_version: TorrentVersion::from_db_int(row.10),
    })
}

pub struct DownloadInput {
    pub info_hash: [u8; 20],
    pub file_index: i32,
    pub file_offset: i64,
    pub torrent: Option<Metainfo>,
    pub direct: Option<std::sync::Arc<crate::bep::bep_0009::PeerHints>>,
}

impl OwnDb {
    /// Connect to the database and run migrations.
    pub async fn connect(db_path: &std::path::Path) -> Result<Self> {
        let url = format!("sqlite:{}?mode=rwc", db_path.display());
        let pool = sqlx::pool::PoolOptions::<sqlx::Sqlite>::new()
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query("PRAGMA busy_timeout = 5000")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA journal_mode = WAL")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA foreign_keys = ON")
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .context("failed to connect to btdefrag database")?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("failed to run database migrations")?;

        let db = Self::new(pool);
        db.classify_empty_entries().await?;
        Ok(db)
    }

    pub(crate) fn new(pool: SqlitePool) -> Self {
        Self {
            pool,
            publications: Default::default(),
            scan_writes: Default::default(),
        }
    }

    /// Connect to an in-memory SQLite database with migrations (for testing).
    #[cfg(test)]
    pub async fn connect_in_memory() -> Result<Self> {
        let pool = sqlx::pool::PoolOptions::<sqlx::Sqlite>::new()
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query("PRAGMA foreign_keys = ON")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA busy_timeout = 5000")
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
            .connect("sqlite::memory:")
            .await
            .context("failed to connect to in-memory database")?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("failed to run database migrations")?;

        Ok(Self::new(pool))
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
        self.upsert_managed_file_with_v2_root(sha256, size, None)
            .await
    }

    /// Insert or update a managed file by SHA-256 and optional BEP 52 Merkle root.
    pub async fn upsert_managed_file_with_v2_root(
        &self,
        sha256: &[u8],
        size: i64,
        v2_pieces_root: Option<&[u8]>,
    ) -> Result<i64> {
        let mut conn = self.pool.acquire().await?;
        Self::store_digest(&mut conn, sha256, size, v2_pieces_root).await
    }

    /// SQLite busy timeouts do not order competing writers. Share the turn
    /// with file controls, reconciliation, peer counts and settings so they
    /// cannot starve behind successive scan batches.
    /// Reads and external clients remain independent.
    pub(crate) async fn scan_writer(&self) -> Result<ScanWriter<'_>> {
        let waiting = std::time::Instant::now();
        let turn = self.scan_writes.lock().await;
        let admitted = std::time::Instant::now();
        let conn = self.pool.acquire().await?;
        Ok(ScanWriter {
            conn,
            _turn: turn,
            admission: admitted - waiting,
            pool: admitted.elapsed(),
        })
    }

    pub(crate) async fn begin_scan_batch(&self) -> Result<sqlx::Transaction<'_, sqlx::Sqlite>> {
        Ok(self.pool.begin_with("BEGIN IMMEDIATE").await?)
    }

    pub(crate) async fn store_digest(
        conn: &mut sqlx::SqliteConnection,
        sha256: &[u8],
        size: i64,
        v2_pieces_root: Option<&[u8]>,
    ) -> Result<i64> {
        let row = sqlx::query_scalar::<_, i64>(
            "INSERT INTO managed_files (content_sha256, size, v2_pieces_root)
             VALUES (?1, ?2, ?3)
             ON CONFLICT (content_sha256) DO UPDATE SET
                 size = EXCLUDED.size,
                 v2_pieces_root = COALESCE(EXCLUDED.v2_pieces_root, managed_files.v2_pieces_root)
             RETURNING id",
        )
        .bind(sha256)
        .bind(size)
        .bind(v2_pieces_root)
        .fetch_one(conn)
        .await
        .context("upsert_managed_file_with_v2_root failed")?;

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
        let _ = self
            .upsert_file_location_with_mtime(file_id, path, inode, device, None)
            .await?;
        Ok(())
    }

    /// Insert or update a file location with its observed mtime in nanoseconds.
    /// If the path (or any hardlink sharing its prior inode/device) changed
    /// content identity, update hardlink aliases, prune the old managed file if
    /// orphaned, and return all edited paths so `SeedCatalog` can reroute or
    /// invalidate affected torrent bindings and live swarms.
    pub async fn upsert_file_location_with_mtime(
        &self,
        file_id: i64,
        path: &str,
        inode: i64,
        device: i64,
        mtime_ns: Option<i64>,
    ) -> Result<Vec<String>> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .context("begin upsert_file_location tx")?;
        let edited_paths =
            Self::store_location(&mut tx, file_id, path, inode, device, mtime_ns).await?;
        tx.commit().await.context("commit upsert_file_location")?;
        Ok(edited_paths)
    }

    pub(crate) async fn store_location(
        tx: &mut sqlx::SqliteConnection,
        file_id: i64,
        path: &str,
        inode: i64,
        device: i64,
        mtime_ns: Option<i64>,
    ) -> Result<Vec<String>> {
        // A path replacement and an in-place edit observed through a new
        // hardlink can happen together. Do not depend on a prior path row.
        let conflicts = sqlx::query_as::<_, (String, i64, i64)>(
            "SELECT path,file_id,(SELECT size FROM managed_files WHERE id=?4) FROM file_locations
             WHERE (path=?1 AND file_id<>?4)
                OR (inode=?2 AND device=?3 AND file_id<?4)
                OR (inode=?2 AND device=?3 AND file_id>?4)",
        )
        .bind(path)
        .bind(inode)
        .bind(device)
        .bind(file_id)
        .fetch_all(&mut *tx)
        .await
        .context("check conflicting file locations")?;

        sqlx::query(
            "INSERT INTO file_locations (file_id, path, inode, device, mtime_ns)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (path) DO UPDATE SET
                file_id = EXCLUDED.file_id,
                inode = EXCLUDED.inode,
                device = EXCLUDED.device,
                mtime_ns = EXCLUDED.mtime_ns,
                verified_at = datetime('now')",
        )
        .bind(file_id)
        .bind(path)
        .bind(inode)
        .bind(device)
        .bind(mtime_ns)
        .execute(&mut *tx)
        .await
        .context("upsert_file_location failed")?;

        let mut edited_paths = Vec::with_capacity(conflicts.len());
        let mut aliases = Vec::new();
        let mut previous = std::collections::HashSet::new();
        for (alias, old_id, size) in conflicts {
            if alias != path {
                aliases.push((alias.clone(), size));
            }
            previous.insert(old_id);
            edited_paths.push(alias);
        }
        let linked = edits::linked(aliases, inode, device, mtime_ns).await?;
        if !linked.is_empty() {
            sqlx::query(
                "UPDATE file_locations SET file_id=?1,mtime_ns=?2,verified_at=datetime('now')
                        WHERE path IN (SELECT value FROM json_each(?3))",
            )
            .bind(file_id)
            .bind(mtime_ns)
            .bind(sqlx::types::Json(linked))
            .execute(&mut *tx)
            .await?;
        }
        for old_id in previous {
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
            .context("prune orphaned managed_file failed")?;
        }
        Ok(edited_paths)
    }

    /// Find a managed file id whose stored location matches inode, device, size, and mtime,
    /// and whose BEP 52 Merkle root has been computed (for non-empty files).
    pub async fn find_verified_location_by_inode(
        &self,
        inode: i64,
        device: i64,
        size: i64,
        mtime_ns: i64,
    ) -> Result<Option<i64>> {
        let mut conn = self.pool.acquire().await?;
        Self::verified_inode(&mut conn, inode, device, size, mtime_ns).await
    }

    pub(crate) async fn verified_inode(
        conn: &mut sqlx::SqliteConnection,
        inode: i64,
        device: i64,
        size: i64,
        mtime_ns: i64,
    ) -> Result<Option<i64>> {
        sqlx::query_scalar::<_, i64>(
            "SELECT fl.file_id
             FROM file_locations fl
             JOIN managed_files mf ON mf.id = fl.file_id
             WHERE fl.inode = ?1 AND fl.device = ?2 AND mf.size = ?3 AND fl.mtime_ns = ?4
               AND (mf.size = 0 OR mf.v2_pieces_root IS NOT NULL)
             LIMIT 1",
        )
        .bind(inode)
        .bind(device)
        .bind(size)
        .bind(mtime_ns)
        .fetch_optional(conn)
        .await
        .context("find_verified_location_by_inode failed")
    }

    /// Find a managed file by its SHA-256 hash.
    pub async fn find_by_sha256(&self, sha256: &[u8]) -> Result<Option<ManagedFile>> {
        let row = sqlx::query_as::<_, (i64, Vec<u8>, i64)>(
            "SELECT id, content_sha256, size FROM managed_files WHERE content_sha256 = ?1",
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
             FROM file_locations WHERE inode = ?1 AND device = ?2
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

    /// Find non-empty files with 2+ locations on the same device but different inodes — dedup candidates.
    pub async fn find_hardlink_candidates(&self) -> Result<Vec<DedupGroup>> {
        let candidate_ids = sqlx::query_as::<_, (i64,)>(
            "SELECT DISTINCT l1.file_id
             FROM file_locations l1
             JOIN file_locations l2 ON l1.file_id = l2.file_id
                AND l1.device = l2.device
                AND l1.inode != l2.inode
             JOIN managed_files mf ON mf.id = l1.file_id
             WHERE mf.size > 0",
        )
        .fetch_all(&self.pool)
        .await
        .context("find_hardlink_candidates query failed")?;

        let mut groups = Vec::new();
        for (file_id,) in candidate_ids {
            let file_row = sqlx::query_as::<_, (i64, Vec<u8>, i64)>(
                "SELECT id, content_sha256, size FROM managed_files WHERE id = ?1",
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
                 FROM file_locations WHERE file_id = ?1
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

    /// List managed files that have at least one torrent membership, together with
    /// their paused flag and disk locations.
    pub async fn list_matched_managed_files(
        &self,
    ) -> Result<Vec<(ManagedFile, bool, Vec<FileLocation>)>> {
        let files = sqlx::query_as::<_, (i64, Vec<u8>, i64, i64)>(
            "SELECT mf.id, mf.content_sha256, mf.size, mf.paused
             FROM managed_files mf
             WHERE EXISTS (
                 SELECT 1 FROM torrent_memberships tm WHERE tm.file_id = mf.id
             )
             ORDER BY mf.id",
        )
        .fetch_all(&self.pool)
        .await
        .context("list_matched_managed_files failed")?;

        let mut results = Vec::with_capacity(files.len());
        for (id, content_sha256, size, paused) in files {
            let locations = sqlx::query_as::<_, (i64, i64, String, i64, i64)>(
                "SELECT id, file_id, path, inode, device
                 FROM file_locations WHERE file_id = ?1
                 ORDER BY path",
            )
            .bind(id)
            .fetch_all(&self.pool)
            .await
            .context("list file_locations for matched file failed")?;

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
                paused != 0,
                locs,
            ));
        }
        Ok(results)
    }

    /// Count distinct managed files currently matched to at least one torrent.
    pub async fn count_matched_managed_files(&self) -> Result<u64> {
        let count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(DISTINCT file_id) FROM torrent_memberships")
                .fetch_one(&self.pool)
                .await
                .context("count_matched_managed_files failed")?;
        Ok(count as u64)
    }

    /// Count paused managed files.
    pub async fn count_paused_managed_files(&self) -> Result<u64> {
        let count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM managed_files WHERE paused=1")
                .fetch_one(&self.pool)
                .await
                .context("count_paused_managed_files failed")?;
        Ok(count as u64)
    }

    /// Atomically bind (or upgrade an existing binding for) a torrent file entry
    /// to a managed file and disk path.
    pub async fn replace_torrent_file_binding(
        &self,
        info_hash: &[u8],
        file_index: i32,
        file_id: i64,
        disk_path: &str,
        path_in_torrent: &str,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        Self::bind_file(
            &mut tx,
            info_hash,
            file_index,
            file_id,
            disk_path,
            path_in_torrent,
        )
        .await?;
        tx.commit()
            .await
            .context("commit replace_torrent_file_binding")?;
        Ok(())
    }

    async fn bind_file(
        tx: &mut sqlx::SqliteConnection,
        info_hash: &[u8],
        file_index: i32,
        file_id: i64,
        disk_path: &str,
        path_in_torrent: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE torrent_files SET disk_path = ?3
             WHERE info_hash = ?1 AND file_index = ?2",
        )
        .bind(info_hash)
        .bind(file_index)
        .bind(disk_path)
        .execute(&mut *tx)
        .await
        .context("replace_torrent_file_binding: update disk_path failed")?;

        sqlx::query(
            "DELETE FROM torrent_memberships
             WHERE info_hash = ?1 AND file_index = ?2 AND file_id != ?3",
        )
        .bind(info_hash)
        .bind(file_index)
        .bind(file_id)
        .execute(&mut *tx)
        .await
        .context("replace_torrent_file_binding: delete prior membership failed")?;

        sqlx::query(
            "INSERT INTO torrent_memberships (file_id, info_hash, file_index, path_in_torrent)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (file_id, info_hash, file_index) DO NOTHING",
        )
        .bind(file_id)
        .bind(info_hash)
        .bind(file_index)
        .bind(path_in_torrent)
        .execute(&mut *tx)
        .await
        .context("replace_torrent_file_binding: insert membership failed")?;

        Ok(())
    }

    /// List all non-padding torrent file entries eligible for initial matching or
    /// partial-match upgrade across torrents not actively downloading.
    pub async fn list_matchable_torrent_files(&self) -> Result<Vec<MatchableTorrentFile>> {
        self.matchable_files(None).await
    }

    /// Early work is restricted to open slots of sizes registered on this
    /// page. Keep the full layout for offsets, not a truncated file list.
    pub(crate) async fn matchable_files(
        &self,
        early: Option<&[i64]>,
    ) -> Result<Vec<MatchableTorrentFile>> {
        self.select_slots(SlotSelection::Snapshot(early)).await
    }

    pub(crate) async fn fast_matchable_files(
        &self,
        candidates: &[matching::ScanCandidate],
        previous: &PreviousPaths,
    ) -> Result<Vec<MatchableTorrentFile>> {
        let targets = FastTargets {
            sizes: candidates.iter().map(|c| c.size).collect(),
            ids: candidates.iter().map(|c| c.file_id).collect(),
            paths: candidates.iter().map(|c| c.disk_path.as_str()).collect(),
            previous,
        };
        self.select_slots(SlotSelection::Fast(&targets)).await
    }

    async fn select_slots(
        &self,
        selection: SlotSelection<'_>,
    ) -> Result<Vec<MatchableTorrentFile>> {
        let (condition, limit) = match selection {
            SlotSelection::Snapshot(Some(_)) => (
                "t.info_hash IN (SELECT info_hash FROM torrent_files
              WHERE size IN (SELECT value FROM json_each(?1))
                AND is_padding=0 AND COALESCE(disk_path,'')='')
             AND t.state IN ('registered','seeding') AND t.total_size BETWEEN 1 AND ?2
             AND NOT EXISTS(SELECT 1 FROM manifest_matches m WHERE m.info_hash=t.info_hash)
             AND",
                "LIMIT 8",
            ),
            // Skip unrelated layouts before querying memberships, coverage
            // and hashes. A scanned candidate is a registered location.
            // Fetch all its aliases by ID to avoid serializing paths again.
            // Only the actual scanned paths pass the exact check below.
            SlotSelection::Fast(_) => (
                "t.info_hash IN (
                    SELECT info_hash FROM torrent_files WHERE is_padding=0 AND size>0
                        AND size IN (SELECT value FROM json_each(?1))
                    UNION ALL SELECT info_hash FROM torrent_memberships
                        WHERE file_id IN (SELECT value FROM json_each(?2))
                    UNION ALL SELECT f.info_hash FROM file_locations l
                        CROSS JOIN torrent_files f ON f.disk_path=l.path
                        WHERE l.file_id IN (SELECT value FROM json_each(?2))
                    UNION ALL SELECT info_hash FROM scan_previous_paths WHERE run_id=?3
                 ) AND",
                "",
            ),
            _ => ("", ""),
        };
        let sql = format!(
            "SELECT t.info_hash, t.piece_length, t.meta_version, t.state,t.total_size
             FROM torrents t
             WHERE {condition} t.info_hash NOT IN (
                 SELECT ds.info_hash FROM download_sources ds
                 JOIN downloads d ON d.id = ds.download_id
                 WHERE d.state IN ('pending', 'downloading')
             )
             ORDER BY t.added_at DESC {limit}"
        );
        let mut query = sqlx::query_as::<_, (Vec<u8>, i64, i32, TorrentState, i64)>(&sql);
        if let SlotSelection::Snapshot(Some(sizes)) = selection {
            query = query
                .bind(sqlx::types::Json(sizes))
                .bind(discovery::EARLY_BYTES);
        } else if let SlotSelection::Fast(targets) = selection {
            use sqlx::types::Json;
            query = query
                .bind(Json(&targets.sizes))
                .bind(Json(&targets.ids))
                .bind(targets.previous.run);
        }
        let torrents = query
            .fetch_all(&self.pool)
            .await
            .context("list_matchable_torrent_files: query torrents failed")?;

        let mut results = Vec::new();
        let mut budget = discovery::EARLY_BYTES;
        for (info_hash, piece_length, meta_version_int, torrent_state, total_size) in torrents {
            if matches!(selection, SlotSelection::Snapshot(Some(_))) {
                if total_size > budget {
                    continue;
                }
                budget -= total_size;
            }
            let layout = SlotLayout {
                info_hash: &info_hash,
                piece_length,
                meta_version: TorrentVersion::from_db_int(meta_version_int),
                torrent_state,
            };
            self.append_slots(layout, selection, &mut results).await?;
        }
        Ok(results)
    }

    /// Recheck a probed topic without another catalog-wide metadata pass.
    /// The uncorrelated EXISTS checks the expected header and current
    /// download eligibility in the same read as the file bindings.
    pub(crate) async fn matchable_topic(
        &self,
        expected: &MatchableTorrentFile,
    ) -> Result<Vec<MatchableTorrentFile>> {
        let layout = SlotLayout {
            info_hash: &expected.info_hash,
            piece_length: expected.piece_length,
            meta_version: expected.meta_version,
            torrent_state: expected.torrent_state,
        };
        let mut results = Vec::new();
        self.append_slots(layout, SlotSelection::Recheck, &mut results)
            .await?;
        Ok(results)
    }

    async fn append_slots(
        &self,
        layout: SlotLayout<'_>,
        selection: SlotSelection<'_>,
        results: &mut Vec<MatchableTorrentFile>,
    ) -> Result<()> {
        let SlotLayout {
            info_hash,
            piece_length,
            meta_version,
            torrent_state,
        } = layout;
        let early = match selection {
            SlotSelection::Snapshot(sizes) => sizes,
            SlotSelection::Recheck | SlotSelection::Fast(_) => None,
        };
        let alignment = meta_version.implicit_alignment(piece_length);
        let files = sqlx::query_as::<
                _,
                (
                    i32,
                    String,
                    i64,
                    Option<String>,
                    bool,
                    Option<Vec<u8>>,
                    Option<i64>,
                    Option<i64>,
                    i64,
                ),
            >(
                "SELECT tf.file_index, tf.path, tf.size, tf.disk_path, tf.is_padding,
                        tf.pieces_root,
                        (SELECT tm.file_id FROM torrent_memberships tm
                         WHERE tm.info_hash = tf.info_hash AND tm.file_index = tf.file_index
                         LIMIT 1) AS bound_file_id,
                        (SELECT mf.size FROM torrent_memberships tm
                         JOIN managed_files mf ON mf.id = tm.file_id
                         WHERE tm.info_hash = tf.info_hash AND tm.file_index = tf.file_index
                         LIMIT 1) AS bound_file_size,
                        COALESCE((SELECT MAX(mf.paused) FROM torrent_memberships tm
                         JOIN managed_files mf ON mf.id = tm.file_id
                         WHERE tm.info_hash = tf.info_hash AND tm.file_index = tf.file_index), 0) AS bound_paused
                 FROM torrent_files tf
                 WHERE tf.info_hash = ?1
                   AND (NOT ?2 OR EXISTS(
                     SELECT 1 FROM torrents t
                     WHERE t.info_hash=?1 AND t.piece_length=?3 AND t.meta_version=?4 AND t.state=?5
                       AND NOT EXISTS(
                         SELECT 1 FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
                         WHERE ds.info_hash=?1 AND d.state IN ('pending','downloading')
                       )
                   ))
                 ORDER BY tf.file_index",
            )
            .bind(info_hash)
            .bind(matches!(selection,SlotSelection::Recheck))
            .bind(piece_length)
            .bind(meta_version.to_db_int())
            .bind(torrent_state)
            .fetch_all(&self.pool)
            .await
            .context("list_matchable_torrent_files: query files failed")?;

        let start = results.len();
        let mut offset = 0i64;
        for (
            file_index,
            path_in_torrent,
            size,
            disk_path,
            is_padding,
            pieces_root,
            bound_file_id,
            bound_file_size,
            bound_paused,
        ) in files
        {
            if size > 0
                && let Some(align) = alignment
            {
                offset = align.aligned_end(offset);
            }
            let file_offset = offset;
            offset += size;
            if is_padding {
                continue;
            }
            let current_disk_path = disk_path.filter(|p| !p.is_empty());
            if let SlotSelection::Fast(targets) = selection
                && !targets.includes(
                    (info_hash, file_index),
                    size,
                    bound_file_id,
                    current_disk_path.as_deref(),
                )
            {
                continue;
            }
            if let Some(sizes) = early
                && (current_disk_path.is_some()
                    || bound_file_id.is_some()
                    || !sizes.contains(&size))
            {
                continue;
            }
            results.push(MatchableTorrentFile {
                info_hash: info_hash.to_vec(),
                file_index,
                path_in_torrent,
                size,
                piece_length,
                file_offset,
                meta_version,
                torrent_state,
                pieces_root,
                current_disk_path,
                bound_file_id,
                bound_file_size,
                bound_paused: bound_paused != 0,
                have_pieces: 0,
                total_pieces: 0,
                missing_interior: false,
            });
        }
        self.count_slot_pieces(info_hash, offset, &mut results[start..])
            .await
            .with_context(|| {
                format!(
                    "list_matchable_torrent_files: count pieces for {}",
                    hex::encode(info_hash)
                )
            })?;

        Ok(())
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
                 FROM file_locations WHERE file_id = ?1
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

    /// Unregister a file by path atomically using the full detach lifecycle.
    /// Returns true if a location was removed.
    pub async fn unregister_file_by_path(&self, path: &str) -> Result<bool> {
        let (existed, _) = self
            .unregister_and_prepare(
                detach::UnregisterTarget::ExactPath(path),
                |lost, _, _, _| Ok(lost),
            )
            .await?;
        Ok(existed)
    }

    /// Unregister a managed file by id atomically using the full detach lifecycle.
    /// Returns true if the file existed.
    pub async fn unregister_file_by_id(&self, file_id: i64) -> Result<bool> {
        let (existed, _) = self
            .unregister_and_prepare(detach::UnregisterTarget::Id(file_id), |lost, _, _, _| {
                Ok(lost)
            })
            .await?;
        Ok(existed)
    }

    /// Return all registered disk paths for a managed file id.
    pub(crate) async fn file_location_paths_for_id(&self, file_id: i64) -> Result<Vec<String>> {
        sqlx::query_scalar::<_, String>(
            "SELECT path FROM file_locations WHERE file_id = ?1 ORDER BY path",
        )
        .bind(file_id)
        .fetch_all(&self.pool)
        .await
        .context("list file_locations for file_id failed")
    }

    /// Compute offsets once per slot in affected torrents, before expanding
    /// candidates to their disk locations. Bound files and padding still
    /// contribute to the prefix. Only pure v2 has implicit alignment gaps.
    pub async fn find_unresolved_torrent_files(&self) -> Result<Vec<UnresolvedTorrentFile>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, i32, String, i64, i64, i64, String, i32, i64, i64)>(
            "WITH slots AS MATERIALIZED (
                 SELECT tf.info_hash, tf.file_index, tf.path, tf.size FROM torrent_files tf
                 WHERE tf.size>0 AND tf.is_padding=0 AND COALESCE(tf.disk_path,'')=''
                   AND NOT EXISTS (SELECT 1 FROM torrent_memberships tm
                                   WHERE tm.info_hash=tf.info_hash AND tm.file_index=tf.file_index)
                   AND NOT EXISTS (SELECT 1 FROM manifest_matches m
                                   WHERE m.info_hash=tf.info_hash AND m.recoverable=1)
                   AND EXISTS (SELECT 1 FROM managed_files mf WHERE mf.size=tf.size AND mf.paused=0)
                   AND tf.info_hash NOT IN (
                       SELECT ds.info_hash FROM download_sources ds
                       JOIN downloads d ON d.id=ds.download_id
                       WHERE d.state IN ('pending','downloading')
                   )
             ), layout AS (
                 SELECT f.info_hash, f.file_index, t.meta_version, t.piece_length, t.total_size,
                        COALESCE(SUM(CASE WHEN t.meta_version=2 AND t.piece_length>0 AND f.size>0
                            THEN (1+(f.size-1)/t.piece_length)*t.piece_length ELSE f.size END)
                            OVER (PARTITION BY f.info_hash ORDER BY f.file_index
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS file_offset
                 FROM torrent_files f JOIN torrents t ON t.info_hash=f.info_hash
                 WHERE f.info_hash IN (SELECT info_hash FROM slots)
             )
             SELECT s.info_hash, s.file_index, s.path, l.piece_length, l.file_offset,
                    mf.id, fl.path, l.meta_version, s.size, l.total_size
             FROM slots s JOIN layout l ON l.info_hash=s.info_hash AND l.file_index=s.file_index
             JOIN managed_files mf ON mf.size=s.size AND mf.paused=0
             JOIN file_locations fl ON fl.file_id = mf.id
             ORDER BY s.info_hash, s.file_index",
        )
        .fetch_all(&self.pool)
        .await
        .context("find_unresolved_torrent_files failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(
                    info_hash,
                    file_index,
                    path_in_torrent,
                    piece_length,
                    file_offset,
                    file_id,
                    disk_path,
                    meta_version,
                    size,
                    total_size,
                )| {
                    UnresolvedTorrentFile {
                        info_hash,
                        file_index,
                        path_in_torrent,
                        piece_length,
                        file_offset,
                        file_id,
                        disk_path,
                        meta_version: TorrentVersion::from_db_int(meta_version),
                        size,
                        total_size,
                    }
                },
            )
            .collect())
    }

    /// Reset torrents stuck in 'verifying' (from interrupted runs) back to 'registered'.
    pub async fn reset_verifying_torrents(&self) -> Result<u64> {
        let result =
            sqlx::query("UPDATE torrents SET state = 'registered' WHERE state = 'verifying'")
                .execute(&self.pool)
                .await
                .context("reset_verifying_torrents failed")?;
        let count = result.rows_affected();
        if count > 0 {
            log::info!(
                "reset {} torrent(s) from 'verifying' to 'registered'",
                count
            );
        }
        Ok(count)
    }

    /// Get torrent memberships with torrent state, version, and torrent file size for a managed file.
    pub async fn get_file_torrent_info(&self, file_id: i64) -> Result<Vec<FileTorrentRow>> {
        let rows = sqlx::query_as::<
            _,
            (
                Vec<u8>,
                i32,
                String,
                String,
                TorrentState,
                i32,
                i64,
                i64,
                i64,
                i64,
            ),
        >(
            "SELECT tm.info_hash, tm.file_index, tm.path_in_torrent, t.name, t.state,
                    t.meta_version, t.piece_length, COALESCE(tf.size, 0),t.peer_count,t.uploaded
             FROM torrent_memberships tm
             JOIN torrents t ON t.info_hash = tm.info_hash
             LEFT JOIN torrent_files tf
                 ON tf.info_hash = tm.info_hash AND tf.file_index = tm.file_index
             WHERE tm.file_id = ?1
             ORDER BY t.name, tm.file_index",
        )
        .bind(file_id)
        .fetch_all(&self.pool)
        .await
        .context("get_file_torrent_info failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(
                    info_hash,
                    file_index,
                    path_in_torrent,
                    torrent_name,
                    state,
                    meta_version,
                    piece_length,
                    torrent_file_size,
                    peer_count,
                    uploaded,
                )| FileTorrentRow {
                    peer_count,
                    uploaded,
                    info_hash,
                    file_index,
                    path_in_torrent,
                    torrent_name,
                    state,
                    meta_version: TorrentVersion::from_db_int(meta_version),
                    piece_length,
                    torrent_file_size,
                },
            )
            .collect())
    }

    /// Get contributing files for a torrent: which managed files have memberships
    /// and where they live on disk.
    pub async fn get_torrent_contributing_files(
        &self,
        info_hash: &[u8],
    ) -> Result<Vec<ContributingFile>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, i64, i64, i64, i32, String, i64, String)>(
            "SELECT mf.content_sha256,mf.id, mf.size, COALESCE(tf.size, mf.size), tm.file_index,
                    tm.path_in_torrent, mf.paused,
                    COALESCE(GROUP_CONCAT(fl.path, '\n'), '')
             FROM torrent_memberships tm
             JOIN managed_files mf ON mf.id = tm.file_id
             LEFT JOIN torrent_files tf
                 ON tf.info_hash = tm.info_hash AND tf.file_index = tm.file_index
             LEFT JOIN file_locations fl ON fl.file_id = mf.id
             WHERE tm.info_hash = ?1
             GROUP BY tm.id
             ORDER BY tm.file_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_torrent_contributing_files failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(
                    content_sha256,
                    file_id,
                    size,
                    torrent_file_size,
                    file_index,
                    path_in_torrent,
                    paused,
                    disk_paths,
                )| {
                    ContributingFile {
                        content_sha256,
                        file_id,
                        size,
                        torrent_file_size,
                        file_index,
                        path_in_torrent,
                        paused: paused != 0,
                        disk_paths: disk_paths
                            .split('\n')
                            .filter(|s| !s.is_empty())
                            .map(String::from)
                            .collect(),
                    }
                },
            )
            .collect())
    }

    /// Count have/total pieces in a given piece range for a torrent.
    pub async fn count_have_pieces_range(
        &self,
        info_hash: &[u8],
        first_piece: u32,
        last_piece: u32,
    ) -> Result<(u32, u32)> {
        let row = sqlx::query_as::<_, (i64, i64)>(
            "SELECT
                COALESCE(SUM(CASE WHEN have = 1 THEN 1 ELSE 0 END), 0),
                COUNT(*)
             FROM torrent_pieces
             WHERE info_hash = ?1 AND piece_index >= ?2 AND piece_index <= ?3",
        )
        .bind(info_hash)
        .bind(first_piece as i64)
        .bind(last_piece as i64)
        .fetch_one(&self.pool)
        .await
        .context("count_have_pieces_range failed")?;
        Ok((row.0 as u32, row.1 as u32))
    }

    /// Count distinct managed files contributing to a torrent.
    pub async fn count_torrent_contributing_files(&self, info_hash: &[u8]) -> Result<u64> {
        let count = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(DISTINCT tm.file_id)
             FROM torrent_memberships tm
             WHERE tm.info_hash = ?1",
        )
        .bind(info_hash)
        .fetch_one(&self.pool)
        .await
        .context("count_torrent_contributing_files failed")?;
        Ok(count as u64)
    }

    /// Active file count and verified/target bytes across their output versions.
    pub async fn torrent_download_progress(&self, info_hash: &[u8]) -> Result<(i64, i64, i64)> {
        // One row per (download_id, info_hash). Match list_downloads' multi-source total.
        sqlx::query_as(
            "SELECT COUNT(*), COALESCE(SUM(d.bytes_verified), 0),
                    COALESCE(SUM(d.target_size * (SELECT COUNT(*) FROM download_sources WHERE download_id = d.id)), 0)
             FROM downloads d
             JOIN download_sources ds ON ds.download_id = d.id
             WHERE ds.info_hash = ?1 AND d.state IN ('pending', 'downloading')",
        )
        .bind(info_hash)
        .fetch_one(&self.pool)
        .await
        .context("torrent_download_progress failed")
    }

    /// Count total managed files.
    pub async fn count_managed_files(&self) -> Result<u64> {
        let count = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM managed_files")
            .fetch_one(&self.pool)
            .await
            .context("count_managed_files failed")?;
        Ok(count as u64)
    }

    /// Count tracked torrents.
    pub async fn count_tracked_torrents(&self) -> Result<u64> {
        let count = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM torrents")
            .fetch_one(&self.pool)
            .await
            .context("count_tracked_torrents failed")?;
        Ok(count as u64)
    }

    /// Remove a file location by id.
    pub async fn remove_location(&self, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM file_locations WHERE id = ?1")
            .bind(id)
            .execute(&self.pool)
            .await
            .context("remove_location failed")?;
        Ok(())
    }

    /// Return whether a managed file is paused from sharing.
    pub async fn is_managed_file_paused(&self, file_id: i64) -> Result<bool> {
        let paused = sqlx::query_scalar::<_, i64>("SELECT paused FROM managed_files WHERE id = ?1")
            .bind(file_id)
            .fetch_optional(&self.pool)
            .await
            .context("is_managed_file_paused failed")?;
        Ok(paused.unwrap_or(0) != 0)
    }

    /// Return whether a torrent file slot currently holds a paused membership.
    pub async fn is_torrent_file_paused(&self, info_hash: &[u8], file_index: i32) -> Result<bool> {
        let paused = sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(MAX(mf.paused), 0)
             FROM torrent_memberships tm
             JOIN managed_files mf ON mf.id = tm.file_id
             WHERE tm.info_hash = ?1 AND tm.file_index = ?2",
        )
        .bind(info_hash)
        .bind(file_index)
        .fetch_one(&self.pool)
        .await
        .context("is_torrent_file_paused failed")?;
        Ok(paused != 0)
    }

    /// Remove a single vanished location for `file_id`, preserving all other locations.
    pub async fn delete_file_location_by_path(&self, file_id: i64, path: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM file_locations WHERE file_id = ?1 AND path = ?2")
            .bind(file_id)
            .bind(path)
            .execute(&self.pool)
            .await
            .context("delete_file_location_by_path failed")?;
        Ok(res.rows_affected() > 0)
    }

    /// Clear a provisional unverified binding (used when an unverified BEP 30
    /// Merkle explicit fallback fails full-root verification).
    pub async fn clear_provisional_torrent_file_binding(
        &self,
        info_hash: &[u8],
        file_index: i32,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "UPDATE torrent_files SET disk_path = ''
             WHERE info_hash = ?1 AND file_index = ?2",
        )
        .bind(info_hash)
        .bind(file_index)
        .execute(&mut *tx)
        .await
        .context("clear_provisional_torrent_file_binding: clear disk_path failed")?;
        sqlx::query(
            "DELETE FROM torrent_memberships
             WHERE info_hash = ?1 AND file_index = ?2
               AND file_id IN (SELECT id FROM managed_files WHERE paused = 0)",
        )
        .bind(info_hash)
        .bind(file_index)
        .execute(&mut *tx)
        .await
        .context("clear_provisional_torrent_file_binding: delete membership failed")?;
        tx.commit()
            .await
            .context("commit clear_provisional_torrent_file_binding")?;
        Ok(())
    }

    /// Intersect the partial index of paused IDs with the scan's existing
    /// map. Sending every scanned ID back through json_each dwarfs the work
    /// when only a handful of files are paused.
    pub(crate) async fn count_paused_files(
        &self,
        seen: &std::collections::BTreeMap<i64, String>,
    ) -> Result<u64> {
        use futures::TryStreamExt;
        let (Some((&first, _)), Some((&last, _))) = (seen.first_key_value(), seen.last_key_value())
        else {
            return Ok(0);
        };
        let mut paused = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM managed_files WHERE paused=1 AND id BETWEEN ? AND ?",
        )
        .bind(first)
        .bind(last)
        .fetch(&self.pool);
        let mut count = 0;
        while let Some(id) = paused
            .try_next()
            .await
            .context("count_paused_files failed")?
        {
            count += u64::from(seen.contains_key(&id));
        }
        Ok(count)
    }

    /// Cheap stat check for a registered `file_locations.path` belonging to
    /// `(info_hash, file_index)`: returns `true` only when the path is still a
    /// regular file whose `(size, inode, device, mtime_ns)` match the recorded
    /// registration AND whose `file_id` matches the unambiguous torrent membership.
    pub async fn location_stat_matches(
        &self,
        info_hash: &[u8; 20],
        file_index: i32,
        path: &str,
    ) -> Result<bool> {
        use std::os::unix::fs::MetadataExt;
        let row = sqlx::query_as::<_, (i64, i64, i64, Option<i64>)>(
            "SELECT mf.size, fl.inode, fl.device, fl.mtime_ns
             FROM file_locations fl
             JOIN managed_files mf ON mf.id = fl.file_id
             WHERE fl.path = ?1
               AND fl.file_id = (
                   SELECT MIN(file_id) FROM torrent_memberships
                   WHERE info_hash = ?2 AND file_index = ?3
                   HAVING COUNT(*) = 1
               )",
        )
        .bind(path)
        .bind(info_hash.as_slice())
        .bind(file_index)
        .fetch_optional(&self.pool)
        .await
        .context("location_stat_matches failed")?;
        let Some((size, inode, device, Some(recorded_mtime_ns))) = row else {
            return Ok(false);
        };
        let Ok(meta) = tokio::fs::symlink_metadata(path).await else {
            return Ok(false);
        };
        let current_mtime_ns = meta
            .mtime()
            .saturating_mul(1_000_000_000)
            .saturating_add(meta.mtime_nsec());
        Ok(meta.is_file()
            && meta.len() == size as u64
            && meta.ino() == inode as u64
            && meta.dev() == device as u64
            && current_mtime_ns == recorded_mtime_ns)
    }

    /// Find managed files by size, returning (file_id, disk_path) pairs.
    /// Used for content-based file resolution when adding torrents.
    pub async fn find_managed_files_by_size(&self, size: i64) -> Result<Vec<(i64, String)>> {
        self.candidates_by_size(size, candidates::Scope::Current)
            .await
    }

    pub(crate) async fn candidates_by_size(
        &self,
        size: i64,
        scope: candidates::Scope,
    ) -> Result<Vec<(i64, String)>> {
        let rows = sqlx::query_as::<_, (i64, String)>(
            "SELECT mf.id, fl.path
             FROM managed_files mf
             JOIN file_locations fl ON fl.file_id = mf.id
             WHERE mf.size = ?1
               AND mf.paused = 0
               AND (?2 OR fl.id<=?3)
             ORDER BY fl.verified_at DESC",
        )
        .bind(size)
        .bind(scope.all())
        .bind(scope.ceiling())
        .fetch_all(&self.pool)
        .await
        .context("find_managed_files_by_size failed")?;

        Ok(rows)
    }

    /// Find unpaused managed files by exact BEP 52 Merkle `pieces_root`.
    pub async fn find_managed_files_by_v2_root(
        &self,
        v2_root: &[u8],
    ) -> Result<Vec<(i64, String)>> {
        self.candidates_by_root(v2_root, candidates::Scope::Current)
            .await
    }

    pub(crate) async fn candidates_by_root(
        &self,
        v2_root: &[u8],
        scope: candidates::Scope,
    ) -> Result<Vec<(i64, String)>> {
        let rows = sqlx::query_as::<_, (i64, String)>(
            "SELECT mf.id, fl.path
             FROM managed_files mf
             JOIN file_locations fl ON fl.file_id = mf.id
             WHERE mf.v2_pieces_root = ?1
               AND mf.paused = 0
               AND (?2 OR fl.id<=?3)
             ORDER BY fl.verified_at DESC",
        )
        .bind(v2_root)
        .bind(scope.all())
        .bind(scope.ceiling())
        .fetch_all(&self.pool)
        .await
        .context("find_managed_files_by_v2_root failed")?;

        Ok(rows)
    }

    /// Find unpaused managed files whose disk size falls in `[min_size, max_size]`.
    pub async fn find_managed_files_in_size_range(
        &self,
        min_size: i64,
        max_size: i64,
    ) -> Result<Vec<ScannedManagedFile>> {
        let rows = sqlx::query_as::<_, (i64, i64, Option<Vec<u8>>, String)>(
            "SELECT mf.id, mf.size, mf.v2_pieces_root, fl.path
             FROM managed_files mf
             JOIN file_locations fl ON fl.file_id = mf.id
             WHERE mf.size >= ?1
               AND mf.size <= ?2
               AND mf.paused = 0
             ORDER BY fl.verified_at DESC",
        )
        .bind(min_size)
        .bind(max_size)
        .fetch_all(&self.pool)
        .await
        .context("find_managed_files_in_size_range failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(file_id, size, v2_pieces_root, disk_path)| ScannedManagedFile {
                    file_id,
                    size,
                    v2_pieces_root,
                    disk_path,
                },
            )
            .collect())
    }

    /// Fetch unpaused managed file metadata for a set of scanned `(file_id, disk_path)`
    /// pairs, preserving the exact freshly-scanned disk path for each file ID instead
    /// of collapsing to an arbitrary older location.
    pub async fn find_managed_files_for_scanned(
        &self,
        seen_files: &[(i64, String)],
    ) -> Result<Vec<matching::ScanCandidate>> {
        let mut result = Vec::with_capacity(seen_files.len());
        for batch in seen_files.chunks(Self::SCAN_PAGE) {
            result.extend(self.scanned_page(batch).await?);
        }
        Ok(result)
    }

    const SCAN_PAGE: usize = 4096;

    /// Intersect a large scan with the indexed sizes and existing bindings
    /// before serializing paths or probing individual locations. A moved
    /// file can match by identity alone, a partial by its bound path alone.
    /// Keep the original order and every alias for ranking and relocation.
    pub(crate) async fn scan_inputs<'a>(
        &self,
        seen: &'a [(i64, String)],
        fast_run: Option<i64>,
    ) -> Result<std::borrow::Cow<'a, [(i64, String)]>> {
        let Some(run) = fast_run.filter(|_| seen.len() > Self::SCAN_PAGE) else {
            return Ok(seen.into());
        };
        let ids = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM managed_files
             WHERE size IN (SELECT size FROM torrent_files WHERE size>0 AND is_padding=0)
             UNION ALL SELECT m.file_id FROM torrent_memberships m
                 JOIN torrent_files f USING(info_hash,file_index)
             UNION ALL SELECT l.file_id FROM torrent_files f CROSS JOIN file_locations l
                 WHERE f.disk_path IS NOT NULL AND f.disk_path<>'' AND l.path=f.disk_path
             UNION ALL SELECT l.file_id FROM scan_previous_paths p CROSS JOIN file_locations l
                 WHERE p.run_id=? AND l.path=p.path
             LIMIT ?",
        )
        .bind(run)
        .bind(seen.len() as i64)
        .fetch_all(&self.pool)
        .await?;
        // The limit may truncate the union. Fall back to the paged path.
        if ids.len() == seen.len() {
            return Ok(seen.into());
        }
        let ids: std::collections::HashSet<_> = ids.into_iter().collect();
        Ok(std::borrow::Cow::Owned(
            seen.iter()
                .filter(|(id, _)| ids.contains(id))
                .cloned()
                .collect(),
        ))
    }

    /// Revalidate the ordered input without materializing a second copy
    /// of the library. Paused or detached rows can make a page short or
    /// empty, so consume the returned prefix, not the number requested.
    pub(crate) async fn scanned_candidates_current(
        &self,
        seen: &[(i64, String)],
        mut expected: &[matching::ScanCandidate],
    ) -> Result<bool> {
        for batch in seen.chunks(Self::SCAN_PAGE) {
            let rows = self.scanned_page(batch).await?;
            let Some(rest) = expected.strip_prefix(rows.as_slice()) else {
                return Ok(false);
            };
            expected = rest;
        }
        Ok(expected.is_empty())
    }

    async fn scanned_page(&self, batch: &[(i64, String)]) -> Result<Vec<matching::ScanCandidate>> {
        // Commands can detach or replace a path between batch commit and
        // reconciliation. Only return pairs still bound to that exact file.
        sqlx::query_as::<_,matching::ScanCandidate>(
                "SELECT mf.id AS file_id, mf.size, mf.v2_pieces_root, fl.path AS disk_path,fl.id AS location,fl.inode,fl.device,fl.mtime_ns
                 FROM json_each(?1) seen
                 JOIN file_locations fl ON fl.path=json_extract(seen.value,'$[1]')
                 JOIN managed_files mf ON mf.id=fl.file_id
                 WHERE mf.paused=0 AND mf.id=json_extract(seen.value,'$[0]')",
            )
            .bind(sqlx::types::Json(batch))
            .fetch_all(&self.pool)
            .await
            .context("find_managed_files_for_scanned failed")
    }

    // ---- Torrent seeding methods ----

    /// Delete a torrent and all associated data (files, pieces via CASCADE).
    pub async fn delete_torrent(&self, info_hash: &[u8]) -> Result<()> {
        sqlx::query("DELETE FROM torrents WHERE info_hash = ?1")
            .bind(info_hash)
            .execute(&self.pool)
            .await
            .context("delete_torrent failed")?;
        Ok(())
    }

    /// Update torrent state.
    pub async fn update_torrent_state(&self, info_hash: &[u8], state: TorrentState) -> Result<()> {
        sqlx::query("UPDATE torrents SET state = ?2 WHERE info_hash = ?1")
            .bind(info_hash)
            .bind(state)
            .execute(&mut *self.scan_writer().await?.conn)
            .await
            .context("update_torrent_state failed")?;
        Ok(())
    }

    /// Concurrent seed and download sessions contribute independent deltas.
    pub async fn add_torrent_uploaded(&self, info_hash: &[u8], uploaded: u32) -> Result<()> {
        sqlx::query("UPDATE torrents SET uploaded = uploaded + ?2 WHERE info_hash = ?1")
            .bind(info_hash)
            .bind(uploaded as i64)
            .execute(&self.pool)
            .await
            .context("add_torrent_uploaded failed")?;
        Ok(())
    }

    /// Update peer count for a torrent.
    pub async fn update_peer_count(&self, info_hash: &[u8], peer_count: i32) -> Result<()> {
        let mut writer = self.scan_writer().await?;
        let start = std::time::Instant::now();
        sqlx::query(
            "UPDATE torrents SET peer_count = ?2 WHERE info_hash = ?1 AND peer_count <> ?2",
        )
        .bind(info_hash)
        .bind(peer_count)
        .execute(&mut *writer.conn)
        .await
        .context("update_peer_count failed")?;
        writer.report_slow_write("peer_count", start.elapsed());
        Ok(())
    }

    /// Update announce timing.
    pub async fn update_torrent_announce(&self, info_hash: &[u8], interval: i32) -> Result<()> {
        sqlx::query(
            "UPDATE torrents SET
                last_announce_at = datetime('now'),
                next_announce_at = datetime('now', '+' || ?2 || ' seconds'),
                tracker_interval = ?2
             WHERE info_hash = ?1",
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
        files: &[TorrentFile],
    ) -> Result<()> {
        for f in files {
            sqlx::query(
                "INSERT INTO torrent_files (info_hash, file_index, path, size, disk_path, is_padding)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT (info_hash, file_index) DO UPDATE SET
                    path = EXCLUDED.path,
                    size = EXCLUDED.size,
                    disk_path = EXCLUDED.disk_path,
                    is_padding = EXCLUDED.is_padding",
            )
            .bind(info_hash)
            .bind(f.file_index)
            .bind(&f.path)
            .bind(f.size)
            .bind(&f.disk_path)
            .bind(f.is_padding)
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
            "UPDATE torrent_files SET disk_path = ?3
             WHERE info_hash = ?1 AND file_index = ?2",
        )
        .bind(info_hash)
        .bind(file_index)
        .bind(disk_path)
        .execute(&self.pool)
        .await
        .context("update_torrent_file_disk_path failed")?;
        Ok(())
    }

    /// Reset all pieces to have=false for a torrent.
    pub async fn reset_pieces_have(&self, info_hash: &[u8]) -> Result<()> {
        sqlx::query("UPDATE torrent_pieces SET have = 0 WHERE info_hash = ?1")
            .bind(info_hash)
            .execute(&mut *self.scan_writer().await?.conn)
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
        let mut builder = QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT DISTINCT fl.path FROM file_locations fl WHERE fl.path IN (",
        );
        {
            let mut sep = builder.separated(",");
            for p in paths {
                sep.push_bind(p.as_str());
            }
        }
        builder.push(")");
        for p in paths {
            builder.push(" OR instr(fl.path, ");
            builder.push_bind(p.as_str());
            builder.push(" || '/')=1");
        }

        let rows: Vec<(String,)> = builder
            .build_query_as()
            .fetch_all(&self.pool)
            .await
            .context("find_file_paths_matching failed")?;
        Ok(rows.into_iter().map(|(p,)| p).collect())
    }

    /// Get the relative path of a torrent file within the torrent.
    pub async fn get_torrent_file_path(&self, info_hash: &[u8], file_index: i32) -> Result<String> {
        let path = sqlx::query_scalar::<_, String>(
            "SELECT path FROM torrent_files WHERE info_hash = ?1 AND file_index = ?2",
        )
        .bind(info_hash)
        .bind(file_index)
        .fetch_one(&self.pool)
        .await
        .context("get_torrent_file_path failed")?;
        Ok(path)
    }

    /// Resolve original, non-padding slots. Membership and live transfers must
    /// still be checked under the writer lock when the selection is admitted.
    pub(crate) async fn download_paths(
        &self,
        hash: &[u8; 20],
        indices: &[i32],
    ) -> Result<Vec<(i32, String)>> {
        Ok(sqlx::query_as(
            "SELECT file_index, path FROM torrent_files
             WHERE info_hash=? AND is_padding=0 AND (size>0 OR is_symlink=0)
               AND file_index IN (SELECT value FROM json_each(?))
             ORDER BY file_index",
        )
        .bind(hash.as_slice())
        .bind(sqlx::types::Json(indices))
        .fetch_all(&self.pool)
        .await?)
    }

    /// Find all torrents that contain a file at the given absolute disk path.
    pub async fn find_torrents_by_disk_path(&self, disk_path: &str) -> Result<Vec<Vec<u8>>> {
        let rows = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT DISTINCT info_hash FROM torrent_files WHERE disk_path = ?1",
        )
        .bind(disk_path)
        .fetch_all(&self.pool)
        .await
        .context("find_torrents_by_disk_path failed")?;

        Ok(rows)
    }

    /// Insert torrent pieces (SHA-1 hashes) in bulk.
    pub async fn insert_torrent_pieces(&self, info_hash: &[u8], pieces: &[[u8; 20]]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        Self::insert_piece_batches(&mut tx, info_hash, pieces).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn insert_piece_batches(
        conn: &mut sqlx::SqliteConnection,
        info_hash: &[u8],
        pieces: &[[u8; 20]],
    ) -> Result<()> {
        // Three parameters per row, within SQLite's traditional 999 bind limit.
        const ROWS: usize = 300;
        for (batch, hashes) in pieces.chunks(ROWS).enumerate() {
            let mut query = QueryBuilder::new(
                "INSERT INTO torrent_pieces (info_hash, piece_index, sha1_hash) ",
            );
            query
                .push_values(hashes.iter().enumerate(), |mut row, (i, piece)| {
                    row.push_bind(info_hash)
                        .push_bind((batch * ROWS + i) as i64)
                        .push_bind(&piece[..]);
                })
                .push(" ON CONFLICT(info_hash, piece_index) DO NOTHING");
            query.build().execute(&mut *conn).await?;
        }
        Ok(())
    }

    /// Mark multiple pieces as verified (have = true) in a single query.
    pub async fn mark_pieces_have(&self, info_hash: &[u8], piece_indices: &[i32]) -> Result<()> {
        if piece_indices.is_empty() {
            return Ok(());
        }
        let mut builder = QueryBuilder::<sqlx::Sqlite>::new(
            "UPDATE torrent_pieces SET have = 1 WHERE info_hash = ",
        );
        builder.push_bind(info_hash);
        builder.push(" AND piece_index IN (");
        {
            let mut sep = builder.separated(",");
            for idx in piece_indices {
                sep.push_bind(*idx);
            }
        }
        builder.push(")");
        builder
            .build()
            .execute(&mut *self.scan_writer().await?.conn)
            .await
            .context("mark_pieces_have failed")?;
        Ok(())
    }

    /// A concurrent publication may have changed the layout during disk I/O.
    pub(crate) async fn credit_boundaries(
        &self,
        layout: &TorrentLayout,
        row: &TorrentRow,
        verified: &[i32],
    ) -> Result<()> {
        if verified.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let current = Self::resolved_layout(
            &mut tx,
            &layout.info_hash,
            row.meta_version,
            row.piece_length,
        )
        .await?;
        for &index in verified {
            let i = index as u32;
            if layout.same_block(&current, i, 0, layout.piece_size(i)?) {
                sqlx::query("UPDATE torrent_pieces SET have=1 WHERE info_hash=? AND piece_index=?")
                    .bind(layout.info_hash.as_slice())
                    .bind(index)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Get piece indices that we have for a torrent (for building bitfield).
    pub async fn get_have_piece_indices(&self, info_hash: &[u8]) -> Result<Vec<i32>> {
        let rows = sqlx::query_scalar::<_, i32>(
            "SELECT piece_index FROM torrent_pieces WHERE info_hash = ?1 AND have = 1 ORDER BY piece_index",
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
                COALESCE(SUM(CASE WHEN have = 1 THEN 1 ELSE 0 END), 0),
                COUNT(*)
             FROM torrent_pieces WHERE info_hash = ?1",
        )
        .bind(info_hash)
        .fetch_one(&self.pool)
        .await
        .context("count_have_pieces failed")?;

        Ok((row.0 as u32, row.1 as u32))
    }

    /// Get torrents in 'seeding' state for resumption on startup.
    pub async fn get_seeding_torrents(&self) -> Result<Vec<TorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, String, TorrentState, i64, i32, Option<Vec<u8>>, Option<Vec<u8>>, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count, info_dict, info_hash_v2, meta_version
             FROM torrents WHERE state = 'seeding'
             ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_seeding_torrents failed")?;

        rows.into_iter().map(torrent_row_from_db).collect()
    }

    /// Get torrents not currently seeding (registered, stopped, etc.) — candidates for resolution.
    pub async fn get_inactive_torrents(&self) -> Result<Vec<TorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, String, TorrentState, i64, i32, Option<Vec<u8>>, Option<Vec<u8>>, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count, info_dict, info_hash_v2, meta_version
             FROM torrents WHERE state NOT IN ('seeding', 'verifying', 'stopped')
               AND NOT EXISTS(SELECT 1 FROM manifest_matches m WHERE m.info_hash=torrents.info_hash AND m.recoverable=1)
               AND info_hash NOT IN (
                   SELECT ds.info_hash FROM download_sources ds
                   JOIN downloads d ON d.id = ds.download_id
                   WHERE d.state IN ('pending', 'downloading')
               )
             ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_registered_torrents failed")?;

        rows.into_iter().map(torrent_row_from_db).collect()
    }

    /// Get all torrents.
    pub async fn get_all_torrents(&self) -> Result<Vec<TorrentRow>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, String, TorrentState, i64, i32, Option<Vec<u8>>, Option<Vec<u8>>, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count, info_dict, info_hash_v2, meta_version
             FROM torrents ORDER BY added_at DESC",
        )
        .fetch_all(&self.pool)
        .await
        .context("get_all_torrents failed")?;

        rows.into_iter().map(torrent_row_from_db).collect()
    }

    // ---- Download tracking methods ----

    pub(crate) async fn download_layout(&self, hash: &[u8]) -> Result<Vec<(i32, i64, bool)>> {
        Ok(sqlx::query_as("SELECT file_index,size,is_padding FROM torrent_files WHERE info_hash=?1 ORDER BY file_index")
             .bind(hash).fetch_all(&self.pool).await?)
    }

    /// A previous selection can have published files that this session
    /// will not open. Carry their verified payload into the first announce.
    pub(crate) async fn verified_outputs(
        &self,
        hash: &[u8; 20],
    ) -> Result<std::collections::HashMap<i64, u64>> {
        let rows=sqlx::query_as::<_,(i64,i64,String,i64,i64,Vec<u8>)>(
            "SELECT DISTINCT ds.file_offset_in_torrent,tf.size,fl.path,fl.inode,fl.device,mf.content_sha256
             FROM download_sources ds
             JOIN torrent_files tf ON tf.info_hash=ds.info_hash AND tf.file_index=ds.file_index
             JOIN file_locations fl ON fl.file_id=ds.file_id AND fl.path=ds.output_path
             JOIN managed_files mf ON mf.id=fl.file_id
             WHERE ds.info_hash=?1 AND tf.is_padding=0 AND tf.size=mf.size AND tf.size>0")
            .bind(hash.as_slice()).fetch_all(&self.pool).await?;
        let mut verified = std::collections::HashMap::new();
        for (offset, size, path, inode, device, digest) in rows {
            if verified.contains_key(&offset) {
                continue;
            }
            let file = detach::RegisteredFile {
                path: &path,
                size,
                inode,
                device,
            };
            if file.matches(&digest).await? {
                verified.insert(offset, size as u64);
            }
        }
        Ok(verified)
    }

    /// Repeated magnet links add only missing or previously cancelled files.
    pub async fn selected_files(&self, hash: &[u8; 20]) -> Result<std::collections::HashSet<i32>> {
        // History persists after unregister. Only live jobs and a registered
        // output matching its original identity and digest suppress re-adding.
        let rows = sqlx::query_as::<
            _,
            (
                i32,
                bool,
                Option<String>,
                i64,
                Option<i64>,
                Option<i64>,
                Option<Vec<u8>>,
            ),
        >(
            "SELECT DISTINCT ds.file_index, d.state='complete', fl.path, d.target_size,
                    fl.inode, fl.device, mf.content_sha256
             FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
             LEFT JOIN file_locations fl ON fl.file_id=ds.file_id AND fl.path=ds.output_path
             LEFT JOIN managed_files mf ON mf.id=fl.file_id AND mf.size=d.target_size
             WHERE ds.info_hash=?1 AND d.state IN ('pending','downloading','complete')",
        )
        .bind(hash.as_slice())
        .fetch_all(&self.pool)
        .await?;
        let mut files = std::collections::HashSet::new();
        for (index, complete, path, size, inode, device, digest) in rows {
            if !complete {
                files.insert(index);
            } else if !files.contains(&index)
                && let (Some(path), Some(inode), Some(device), Some(digest)) =
                    (path, inode, device, digest)
                && (detach::RegisteredFile {
                    path: &path,
                    size,
                    inode,
                    device,
                })
                .matches(&digest)
                .await?
            {
                files.insert(index);
            }
        }
        Ok(files)
    }

    /// Store the complete download layout without changing any local bindings or credit.
    async fn persist_layout(conn: &mut sqlx::SqliteConnection, t: &Metainfo) -> Result<()> {
        let hash = t.info_hash.as_slice();
        // Six parameters per file, under SQLite's traditional 999 bind limit.
        for batch in t.file_metas.chunks(160) {
            let mut query = QueryBuilder::new(
                "INSERT INTO torrent_files (info_hash,file_index,path,size,is_padding,is_symlink) ",
            );
            query
                .push_values(batch, |mut row, f| {
                    row.push_bind(hash)
                        .push_bind(f.file_index)
                        .push_bind(&f.path)
                        .push_bind(f.size)
                        .push_bind(f.is_padding())
                        .push_bind(f.is_symlink());
                })
                .push(" ON CONFLICT(info_hash,file_index) DO UPDATE SET is_symlink=excluded.is_symlink
                    WHERE torrent_files.is_symlink IS NULL AND torrent_files.size=0");
            query.build().execute(&mut *conn).await?;
        }
        for (index, root, layer) in t.rooted_files() {
            sqlx::query(
                "UPDATE torrent_files SET pieces_root = ? WHERE info_hash = ? AND file_index = ?",
            )
            .bind(root.as_slice())
            .bind(hash)
            .bind(index)
            .execute(&mut *conn)
            .await?;
            if let Some(layer) = layer {
                sqlx::query(
                            "INSERT INTO torrent_piece_layers(info_hash, file_index, pieces_root, layer_hashes)
                             VALUES (?,?,?,?) ON CONFLICT(info_hash, file_index) DO UPDATE SET
                             pieces_root=excluded.pieces_root, layer_hashes=excluded.layer_hashes"
                        ).bind(hash).bind(index).bind(root.as_slice()).bind(layer).execute(&mut *conn).await?;
            }
        }
        match &t.verification {
            Verification::V1(hashes) | Verification::Hybrid { hashes, .. } => {
                Self::insert_piece_batches(&mut *conn, hash, hashes).await?
            }
            Verification::V2(_) | Verification::Merkle(_) => {
                // Availability rows use the same numbering as the seed path.
                // No SHA-1 placeholder is ever used to verify a v2 file.
                Self::insert_piece_batches(
                    &mut *conn,
                    hash,
                    &vec![[0; 20]; t.piece_count() as usize],
                )
                .await?;
            }
        }
        Ok(())
    }

    pub async fn create_download(
        &self,
        target_path: &str,
        target_size: i64,
        inputs: &[DownloadInput],
    ) -> Result<i64> {
        let ids = self
            .create_downloads(&[(target_path, target_size, inputs)], Admission::Direct)
            .await?;
        Ok(ids[0])
    }

    // Source order is significant: the first source owns the primary path.
    async fn retry_candidate(
        conn: &mut sqlx::SqliteConnection,
        path: &str,
        size: i64,
        inputs: &[DownloadInput],
    ) -> Result<Option<i64>> {
        let candidates = sqlx::query_as::<_, (i64, DownloadState)>(
            "SELECT id, state FROM downloads WHERE target_path = ? AND target_size = ?
             ORDER BY state IN ('pending','downloading') DESC, id DESC",
        )
        .bind(path)
        .bind(size)
        .fetch_all(&mut *conn)
        .await?;
        for (id, state) in candidates {
            let sources = sqlx::query_as::<_, (Vec<u8>, i32, i64)>(
                "SELECT info_hash, file_index, file_offset_in_torrent FROM download_sources
                 WHERE download_id = ? ORDER BY id",
            )
            .bind(id)
            .fetch_all(&mut *conn)
            .await?;
            if sources
                .iter()
                .map(|(hash, index, offset)| (hash.as_slice(), *index, *offset))
                .eq(inputs.iter().map(|input| {
                    (
                        input.info_hash.as_slice(),
                        input.file_index,
                        input.file_offset,
                    )
                }))
            {
                // Never resurrect an older failure after a later cancellation.
                return match state {
                    DownloadState::Failed => Ok(Some(id)),
                    DownloadState::Cancelled | DownloadState::Complete => Ok(None),
                    DownloadState::Pending | DownloadState::Downloading => {
                        anyhow::bail!("download already active")
                    }
                };
            }
        }
        Ok(None)
    }

    /// Persist the entire selection before exposing any of its downloads.
    /// Existing seed paths and piece availability belong to the seeder.
    pub(crate) async fn create_downloads(
        &self,
        files: &[(&str, i64, &[DownloadInput])],
        admission: Admission<'_>,
    ) -> Result<Vec<i64>> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        if let Admission::Unbound { hash, indices } = &admission {
            // The user may have left a selection open while another client
            // linked or started a file, even at a different destination.
            let busy = sqlx::query_scalar::<_, i32>(
                "WITH picked AS (SELECT value AS file_index FROM json_each(?1))
                 SELECT file_index FROM torrent_memberships
                    WHERE info_hash=?2 AND file_index IN picked
                 UNION
                 SELECT ds.file_index FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
                    WHERE ds.info_hash=?2 AND ds.file_index IN picked
                      AND d.state IN ('pending','downloading')
                 ORDER BY 1",
            )
            .bind(sqlx::types::Json(*indices))
            .bind(hash.as_slice())
            .fetch_all(&mut *tx)
            .await?;
            if !busy.is_empty() {
                return Err(SelectionChanged(busy).into());
            }
        }
        let mut ids = Vec::with_capacity(files.len());
        for &(target_path, target_size, inputs) in files {
            anyhow::ensure!(
                !inputs.is_empty() && target_size >= 0,
                "expected sources and a nonnegative file size"
            );
            let retry = Self::retry_candidate(&mut tx, target_path, target_size, inputs).await?;
            let id = if let Some(id) = retry {
                // Counters are not proof of intact staging. Recheck before crediting bytes.
                sqlx::query("UPDATE downloads SET state='downloading', bytes_downloaded=0, bytes_verified=0 WHERE id=?")
                    .bind(id).execute(&mut *tx).await?;
                id
            } else {
                sqlx::query_scalar(
                    "INSERT INTO downloads (target_path, target_size, state)
                     VALUES (?, ?, 'downloading') RETURNING id",
                )
                .bind(target_path)
                .bind(target_size)
                .fetch_one(&mut *tx)
                .await?
            };
            for input in inputs {
                let hash = &input.info_hash[..];
                if let Some(t) = &input.torrent {
                    anyhow::ensure!(
                        input.info_hash == t.info_hash,
                        "download source does not match torrent identity"
                    );
                    registration::Registration::Download
                        .persist(&mut tx, t)
                        .await?;
                    Self::persist_layout(&mut tx, t).await?;
                }
                if retry.is_some() {
                    sqlx::query("UPDATE download_sources SET direct_peers=? WHERE download_id=? AND info_hash=? AND file_index=?")
                        .bind(serde_json::to_string(&input.direct.as_deref())?)
                        .bind(id).bind(hash).bind(input.file_index).execute(&mut *tx).await?;
                    continue;
                }
                sqlx::query(
                    "INSERT INTO download_sources
                    (download_id, info_hash, file_index, file_offset_in_torrent,direct_peers)
                 VALUES (?, ?, ?, ?,?)",
                )
                .bind(id)
                .bind(hash)
                .bind(input.file_index)
                .bind(input.file_offset)
                .bind(serde_json::to_string(&input.direct.as_deref())?)
                .execute(&mut *tx)
                .await?;
            }
            ids.push(id);
        }
        // The transaction includes every new file and the update decision.
        // A superseding revision or cursor failure rolls back the whole batch.
        admission.authorize(&mut tx).await?;
        tx.commit().await?;
        Ok(ids)
    }

    /// Periodic snapshots are replaceable. SQLite already waited for the writer;
    /// allow the next tick to catch up rather than failing the transfer.
    pub async fn update_download_progress(
        &self,
        download_id: i64,
        bytes_downloaded: i64,
        bytes_verified: i64,
    ) -> Result<()> {
        let result = sqlx::query(
            "UPDATE downloads SET bytes_downloaded = ?2, bytes_verified = ?3 WHERE id = ?1",
        )
        .bind(download_id)
        .bind(bytes_downloaded)
        .bind(bytes_verified)
        .execute(&self.pool)
        .await;
        if let Err(sqlx::Error::Database(error)) = &result
            && error
                .code()
                .and_then(|code| code.parse::<i32>().ok())
                .is_some_and(|code| code & 0xff == 5)
        // SQLITE_BUSY, including extended codes
        {
            log::warn!("download {download_id}: database busy; deferring progress snapshot");
            return Ok(());
        }
        result.context("update_download_progress failed")?;
        Ok(())
    }

    /// Record the verified output for one source, including sources sharing a file.
    pub async fn set_download_output(
        &self,
        id: i64,
        info_hash: &[u8],
        path: &str,
        file_id: i64,
    ) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let result = sqlx::query(
            "UPDATE download_sources SET output_path = ?, file_id = ?
             WHERE download_id = ? AND info_hash = ?",
        )
        .bind(path)
        .bind(file_id)
        .bind(id)
        .bind(info_hash)
        .execute(&mut *tx)
        .await
        .context("record download output")?;
        anyhow::ensure!(
            result.rows_affected() == 1,
            "missing source for download {id}"
        );

        // Preserve the verified mapping even when another output has the same size.
        sqlx::query(
            "INSERT INTO torrent_memberships (file_id, info_hash, file_index, path_in_torrent)
             SELECT ds.file_id, ds.info_hash, ds.file_index, tf.path
             FROM download_sources ds
             JOIN torrent_files tf ON tf.info_hash = ds.info_hash AND tf.file_index = ds.file_index
             WHERE ds.download_id = ? AND ds.info_hash = ?
             ON CONFLICT (file_id, info_hash, file_index) DO NOTHING",
        )
        .bind(id)
        .bind(info_hash)
        .execute(&mut *tx)
        .await?;

        let paused = sqlx::query_scalar::<_, i64>("SELECT paused FROM managed_files WHERE id = ?1")
            .bind(file_id)
            .fetch_optional(&mut *tx)
            .await?
            .unwrap_or(0)
            != 0;
        if paused {
            tx.commit().await?;
            return Ok(());
        }

        // Advertise only whole pieces backed by this file. V2 aligns every
        // file, so its last piece ends before the next file's alignment gap.
        let mapped = sqlx::query(
            "UPDATE torrent_files SET disk_path = ?3
             WHERE info_hash = ?2 AND COALESCE(disk_path, '') IN ('', ?3)
               AND file_index = (SELECT file_index FROM download_sources
                                 WHERE download_id = ?1 AND info_hash = ?2)",
        )
        .bind(id)
        .bind(info_hash)
        .bind(path)
        .execute(&mut *tx)
        .await?;
        if mapped.rows_affected() == 1 {
            sqlx::query(
                "UPDATE torrent_pieces AS p SET have = 1
                 FROM download_sources ds
                 JOIN torrents t ON t.info_hash = ds.info_hash
                 JOIN downloads d ON d.id = ds.download_id
                 LEFT JOIN torrent_files pad ON pad.info_hash=ds.info_hash AND pad.is_padding=1
                     AND pad.file_index=(SELECT MIN(f.file_index) FROM torrent_files f
                        WHERE f.info_hash=ds.info_hash AND f.file_index>ds.file_index AND f.size>0)
                 WHERE ds.download_id = ?1 AND ds.info_hash = ?2
                   AND p.piece_index * t.piece_length < ds.file_offset_in_torrent + d.target_size
                   AND p.info_hash = ds.info_hash
                   AND p.piece_index * t.piece_length >= ds.file_offset_in_torrent
                   AND (t.meta_version = 2
                     OR (t.meta_version IN (1,3,4)
                         AND MIN((p.piece_index + 1) * t.piece_length, t.total_size)
                            <= ds.file_offset_in_torrent + d.target_size + COALESCE(pad.size,0)))",
            )
            .bind(id)
            .bind(info_hash)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Commit final counters and the primary output together, even if a snapshot was skipped.
    pub async fn complete_download(
        &self,
        download_id: i64,
        file_id: i64,
        downloaded: i64,
        verified: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE downloads SET state = 'complete', file_id = ?2, completed_at = datetime('now'),
             bytes_downloaded = ?3, bytes_verified = ?4 WHERE id = ?1",
        )
        .bind(download_id)
        .bind(file_id)
        .bind(downloaded)
        .bind(verified)
        .execute(&self.pool)
        .await
        .context("complete_download failed")?;
        Ok(())
    }

    /// Cancel a resumable record without changing terminal states.
    pub async fn cancel_resumable_download(&self, id: i64) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE downloads SET state = 'cancelled'
             WHERE id = ? AND state IN ('pending', 'downloading', 'failed')",
        )
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Update download state.
    pub async fn update_download_state(
        &self,
        download_id: i64,
        state: DownloadState,
    ) -> Result<()> {
        sqlx::query("UPDATE downloads SET state = ?2 WHERE id = ?1")
            .bind(download_id)
            .bind(state)
            .execute(&self.pool)
            .await
            .context("update_download_state failed")?;
        Ok(())
    }

    /// Get downloads in every state, newest first.
    pub async fn get_active_downloads(&self) -> Result<Vec<DownloadRow>> {
        sqlx::query_as::<_, DownloadRow>(
            "SELECT d.id, d.file_id, d.target_path, d.target_size, d.state, d.bytes_downloaded, d.bytes_verified, mf.content_sha256
             FROM downloads d LEFT JOIN managed_files mf ON mf.id = d.file_id
             ORDER BY d.id DESC"
        ).fetch_all(&self.pool).await.context("get_active_downloads failed")
    }

    /// Preserve request order across restarts. The first source owns the primary path.
    pub async fn get_download_sources(&self, download_id: i64) -> Result<Vec<DownloadSourceRow>> {
        sqlx::query_as(
            "SELECT id, info_hash, file_index, file_offset_in_torrent, state, bytes_from_source, output_path,
                    (SELECT content_sha256 FROM managed_files WHERE id = download_sources.file_id) AS output_digest, file_id,direct_peers
             FROM download_sources WHERE download_id = ?1 ORDER BY id ASC",
        )
        .bind(download_id)
        .fetch_all(&self.pool)
        .await
        .context("get_download_sources failed")
    }

    // ---- Torrent membership methods ----

    /// Get torrent memberships for a managed file.
    pub async fn get_memberships_for_file(&self, file_id: i64) -> Result<Vec<MembershipRow>> {
        let rows = sqlx::query_as::<_, (i64, Vec<u8>, i32, String)>(
            "SELECT id, info_hash, file_index, path_in_torrent
             FROM torrent_memberships WHERE file_id = ?1",
        )
        .bind(file_id)
        .fetch_all(&self.pool)
        .await
        .context("get_memberships_for_file failed")?;

        Ok(rows
            .into_iter()
            .map(
                |(id, info_hash, file_index, path_in_torrent)| MembershipRow {
                    id,
                    info_hash,
                    file_index,
                    path_in_torrent,
                },
            )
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
             VALUES (?1, ?2, ?3, ?4)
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

    /// Reuse only the topic of a previous authenticated resolution. Explicit
    /// peer addresses never transfer from one magnet submission to another.
    pub(crate) async fn preferred_topic(
        &self,
        identity: crate::bep::bep_0009::MetadataIdentity,
    ) -> Result<[u8; 20]> {
        let primary = identity.wire_hash();
        let Some(secondary) = identity.alternate() else {
            return Ok(primary);
        };
        let previous: Option<String> = sqlx::query_scalar(
            "SELECT ds.direct_peers FROM download_sources ds
             WHERE ds.info_hash=?1 AND ds.direct_peers != 'null'
             ORDER BY ds.id DESC LIMIT 1",
        )
        .bind(primary.as_slice())
        .fetch_optional(&self.pool)
        .await?;
        let route = previous
            .and_then(|hints| serde_json::from_str::<crate::bep::bep_0009::PeerHints>(&hints).ok());
        Ok(
            if route.is_some_and(|hints| hints.on_secondary(secondary)) {
                secondary
            } else {
                primary
            },
        )
    }

    /// Hybrid metadata is stored under its v1 key. Check both wire identities.
    pub(crate) async fn known_swarm(
        &self,
        identity: crate::bep::bep_0009::MetadataIdentity,
    ) -> Result<Option<TorrentRow>> {
        let key: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT info_hash FROM torrents
             WHERE info_hash IN (?1,?2) OR substr(info_hash_v2,1,20) IN (?1,?2)
             LIMIT 1",
        )
        .bind(identity.wire_hash().to_vec())
        .bind(identity.alternate().map(|hash| hash.to_vec()))
        .fetch_optional(&self.pool)
        .await?;
        match key {
            None => Ok(None),
            Some(primary) => Ok(Some(
                self.get_torrent_info(&primary)
                    .await?
                    .context("stored torrent removed during resolution")?,
            )),
        }
    }

    pub async fn get_torrent_info(&self, info_hash: &[u8]) -> Result<Option<TorrentRow>> {
        let row = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, String, TorrentState, i64, i32, Option<Vec<u8>>, Option<Vec<u8>>, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count, info_dict, info_hash_v2, meta_version
             FROM torrents WHERE info_hash = ?1",
        )
        .bind(info_hash)
        .fetch_optional(&self.pool)
        .await
        .context("get_torrent_info failed")?;

        row.map(torrent_row_from_db).transpose()
    }

    /// Look up a torrent by its primary `info_hash` or by the 20-byte truncated
    /// v2 wire hash (so `btmh`-only magnets resolving to hybrid torrents remain
    /// addressable by the submitted wire hash).
    pub async fn get_torrent_info_by_wire_hash(
        &self,
        wire_hash: &[u8],
    ) -> Result<Option<TorrentRow>> {
        if let Some(row) = self.get_torrent_info(wire_hash).await? {
            return Ok(Some(row));
        }
        let row = sqlx::query_as::<_, (Vec<u8>, String, i64, i64, String, TorrentState, i64, i32, Option<Vec<u8>>, Option<Vec<u8>>, i32)>(
            "SELECT info_hash, name, piece_length, total_size, tracker_urls, state, uploaded, peer_count, info_dict, info_hash_v2, meta_version
             FROM torrents WHERE substr(info_hash_v2, 1, 20) = ?1
             LIMIT 1",
        )
        .bind(wire_hash)
        .fetch_optional(&self.pool)
        .await
        .context("get_torrent_info_by_wire_hash failed")?;

        row.map(torrent_row_from_db).transpose()
    }

    // ---- BEP 52 piece layer methods ----

    /// Insert piece layer hashes for a v2 torrent file.
    pub async fn insert_piece_layers(
        &self,
        info_hash: &[u8],
        file_index: i32,
        pieces_root: &[u8],
        layer_hashes: &[u8],
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO torrent_piece_layers (info_hash, file_index, pieces_root, layer_hashes)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (info_hash, file_index) DO UPDATE SET
                pieces_root = EXCLUDED.pieces_root,
                layer_hashes = EXCLUDED.layer_hashes",
        )
        .bind(info_hash)
        .bind(file_index)
        .bind(pieces_root)
        .bind(layer_hashes)
        .execute(&self.pool)
        .await
        .context("insert_piece_layers failed")?;
        Ok(())
    }

    /// Get piece layer hashes for a specific file in a v2 torrent.
    pub async fn get_piece_layers(
        &self,
        info_hash: &[u8],
        file_index: i32,
    ) -> Result<Option<Vec<u8>>> {
        let row = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT layer_hashes FROM torrent_piece_layers
             WHERE info_hash = ?1 AND file_index = ?2",
        )
        .bind(info_hash)
        .bind(file_index)
        .fetch_optional(&self.pool)
        .await
        .context("get_piece_layers failed")?;
        Ok(row)
    }

    /// Get all piece layers for a torrent, keyed by pieces_root.
    pub async fn get_all_piece_layers(&self, info_hash: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>(
            "SELECT DISTINCT pieces_root, layer_hashes FROM torrent_piece_layers WHERE info_hash = ?1",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_all_piece_layers failed")?;
        Ok(rows)
    }

    /// Update the pieces_root field on a torrent_files entry.
    pub async fn update_torrent_file_pieces_root(
        &self,
        info_hash: &[u8],
        file_index: i32,
        pieces_root: &[u8],
    ) -> Result<()> {
        sqlx::query(
            "UPDATE torrent_files SET pieces_root = ?3
             WHERE info_hash = ?1 AND file_index = ?2",
        )
        .bind(info_hash)
        .bind(file_index)
        .bind(pieces_root)
        .execute(&self.pool)
        .await
        .context("update_torrent_file_pieces_root failed")?;
        Ok(())
    }

    /// Get file sizes for all files in a torrent.
    pub async fn get_torrent_file_sizes(&self, info_hash: &[u8]) -> Result<Vec<(i32, i64)>> {
        let rows = sqlx::query_as::<_, (i32, i64)>(
            "SELECT file_index, size FROM torrent_files WHERE info_hash = ?1 ORDER BY file_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_torrent_file_sizes failed")?;
        Ok(rows)
    }

    /// Get file entries with pieces_root for v2 verification reconstruction.
    pub async fn get_torrent_files_with_pieces_root(
        &self,
        info_hash: &[u8],
    ) -> Result<Vec<(i32, i64, Option<Vec<u8>>)>> {
        let rows = sqlx::query_as::<_, (i32, i64, Option<Vec<u8>>)>(
            "SELECT file_index, size, pieces_root FROM torrent_files WHERE info_hash = ?1 ORDER BY file_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_torrent_files_with_pieces_root failed")?;
        Ok(rows)
    }

    /// Older hybrid registrations stored placeholder hashes. Their raw info
    /// dictionary remains authoritative for the v1 swarm.
    pub async fn wire_hashes(
        &self,
        hash: &[u8; 20],
        version: TorrentVersion,
        info: Option<&[u8]>,
    ) -> Result<crate::bep::bep_0003::metainfo::PieceHashes> {
        use crate::bep::bep_0003::metainfo::PieceHashes;
        anyhow::ensure!(
            version != TorrentVersion::Merkle,
            "BEP 30 requires authenticated proofs"
        );
        if version == TorrentVersion::Hybrid {
            return PieceHashes::from_info(
                info.context("missing hybrid info dictionary")?.to_vec(),
                hash,
            );
        }
        let hashes = self
            .get_piece_hashes(hash)
            .await?
            .into_iter()
            .enumerate()
            .map(|(i, (index, hash))| {
                anyhow::ensure!(index == i as i32, "missing piece hashes");
                Ok(hash)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(PieceHashes::new(hashes))
    }

    /// Get piece hashes for a torrent.
    pub async fn get_piece_hashes(&self, info_hash: &[u8]) -> Result<Vec<(i32, [u8; 20])>> {
        let rows = sqlx::query_as::<_, (i32, Vec<u8>)>(
            "SELECT piece_index, sha1_hash FROM torrent_pieces
             WHERE info_hash = ?1 ORDER BY piece_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_piece_hashes failed")?;

        rows.into_iter()
            .map(|(idx, hash)| {
                let h = hash
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid SHA-1 length for piece {idx}"))?;
                Ok((idx, h))
            })
            .collect()
    }

    /// Get the file layout for a torrent.
    ///
    /// Resolution order for each file's disk path:
    /// 1. `torrent_files.disk_path` (authoritative, maintained by insert/reroute/clear)
    /// 2. Membership join: `torrent_memberships` → `file_locations`
    /// 3. Empty PathBuf (file has no known disk location)
    pub async fn get_torrent_layout(
        &self,
        info_hash: &[u8; 20],
        meta_version: TorrentVersion,
        piece_length: i64,
    ) -> Result<TorrentLayout> {
        let mut conn = self.pool.acquire().await?;
        Self::resolved_layout(&mut conn, info_hash, meta_version, piece_length).await
    }

    async fn resolved_layout(
        db: &mut sqlx::SqliteConnection,
        info_hash: &[u8; 20],
        meta_version: TorrentVersion,
        piece_length: i64,
    ) -> Result<TorrentLayout> {
        // Resolve a sparse layout in one snapshot. An unbound slot used
        // to require a separate SQL request for every publication window.
        let rows = sqlx::query_as::<_, (i32, String, i64, String, bool)>(
            "SELECT tf.file_index, tf.path, tf.size,
                COALESCE(NULLIF(tf.disk_path, ''), CASE WHEN tf.size <> 0 THEN (
                    SELECT fl.path FROM torrent_memberships tm
                    JOIN managed_files mf ON mf.id = tm.file_id
                    JOIN file_locations fl ON fl.file_id = mf.id
                    WHERE tm.info_hash=tf.info_hash AND tm.file_index=tf.file_index AND mf.paused=0
                    LIMIT 1
                ) END, ''), tf.is_padding
             FROM torrent_files tf
             WHERE tf.info_hash = ?1
             ORDER BY tf.file_index",
        )
        .bind(info_hash.as_slice())
        .fetch_all(&mut *db)
        .await
        .context("get_torrent_layout failed")?;

        let mut files = Vec::with_capacity(rows.len());
        for (file_index, path, size, disk_path, is_padding) in rows {
            files.push(TorrentFile {
                file_index,
                path,
                size,
                disk_path,
                is_padding,
            });
        }
        Ok(TorrentLayout::from_resolved(
            *info_hash,
            piece_length,
            meta_version,
            files,
        ))
    }

    /// Get available files for a torrent: files described in torrent metadata that
    /// have no membership AND no non-terminal download source in progress.
    pub async fn get_torrent_inactive_files(
        &self,
        info_hash: &[u8],
    ) -> Result<Vec<InactiveTorrentFile>> {
        let rows = sqlx::query_as::<_, (i32, String, i64)>(
            "SELECT tf.file_index, tf.path, tf.size
             FROM torrent_files tf
             LEFT JOIN torrent_memberships tm
               ON tm.info_hash = tf.info_hash AND tm.file_index = tf.file_index
             WHERE tf.info_hash = ?1 AND tf.is_padding = 0
               AND tm.id IS NULL
               AND NOT EXISTS (
                 SELECT 1 FROM download_sources ds
                 JOIN downloads d ON d.id = ds.download_id
                 WHERE ds.info_hash = tf.info_hash AND ds.file_index = tf.file_index
                   AND ds.state = 'active'
                   AND d.state NOT IN ('cancelled', 'failed')
               )
             ORDER BY tf.file_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_torrent_inactive_files failed")?;

        Ok(rows
            .into_iter()
            .map(|(file_index, path_in_torrent, size)| InactiveTorrentFile {
                file_index,
                path_in_torrent,
                size,
            })
            .collect())
    }

    /// Get files currently being downloaded for a torrent.
    pub async fn get_torrent_downloading_files(
        &self,
        info_hash: &[u8],
    ) -> Result<Vec<DownloadingTorrentFile>> {
        sqlx::query_as(
            "SELECT tf.file_index, tf.path AS path_in_torrent, tf.size,
                    d.id AS download_id, d.state, d.bytes_downloaded, d.bytes_verified,
                    d.target_size * (SELECT COUNT(*) FROM download_sources WHERE download_id = d.id) AS total_size
             FROM torrent_files tf
             JOIN download_sources ds
               ON ds.info_hash = tf.info_hash AND ds.file_index = tf.file_index
             JOIN downloads d ON d.id = ds.download_id
             WHERE tf.info_hash = ?1 AND tf.is_padding = 0
               AND d.state IN ('pending', 'downloading')
             ORDER BY tf.file_index",
        )
        .bind(info_hash)
        .fetch_all(&self.pool)
        .await
        .context("get_torrent_downloading_files failed")
    }

    /// Get a setting value by key.
    pub async fn get_setting(&self, key: &str) -> Result<Option<String>> {
        let row = sqlx::query_scalar::<_, String>("SELECT value FROM settings WHERE key = ?1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .context("get_setting failed")?;
        Ok(row)
    }

    /// Set a setting value (upsert).
    pub async fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        self.set_settings_atomic(&[(key, value)]).await
    }

    /// Atomically upsert multiple settings in a single SQLite transaction.
    pub async fn set_settings_atomic(&self, entries: &[(&str, &str)]) -> Result<()> {
        // An UPSERT acquires SQLite's write lock even when its predicate is
        // false. Let periodic checkpoints of unchanged state stay read-only.
        if entries.is_empty() {
            return Ok(());
        }
        if let &[(key, value)] = entries
            && self.get_setting(key).await?.as_deref() == Some(value)
        {
            return Ok(());
        }
        let mut writer = self.scan_writer().await?;
        let start = std::time::Instant::now();
        if let &[(key, value)] = entries {
            Self::write_setting(&mut writer.conn, key, value).await?;
        } else {
            let mut tx = writer.begin().await.context("begin settings tx")?;
            for &(key, value) in entries {
                Self::write_setting(&mut tx, key, value).await?;
            }
            tx.commit().await.context("commit settings tx")?;
        }
        writer.report_slow_write("settings", start.elapsed());
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn execute_raw(&self, sql: &str) -> Result<()> {
        sqlx::query(sql).execute(&self.pool).await?;
        Ok(())
    }

    async fn write_setting(
        connection: &mut sqlx::SqliteConnection,
        key: &str,
        value: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO settings (key, value, updated_at)
             VALUES (?1, ?2, datetime('now'))
             ON CONFLICT (key) DO UPDATE SET
                value = EXCLUDED.value,
                updated_at = datetime('now')
             WHERE settings.value IS NOT EXCLUDED.value",
        )
        .bind(key)
        .bind(value)
        .execute(connection)
        .await
        .context("set_setting failed")?;
        Ok(())
    }

    /// Get torrent-specific download directory.
    pub async fn get_torrent_download_dir(&self, info_hash: &[u8]) -> Result<Option<String>> {
        let row = sqlx::query_scalar::<_, Option<String>>(
            "SELECT download_dir FROM torrents WHERE info_hash = ?1",
        )
        .bind(info_hash)
        .fetch_optional(&self.pool)
        .await
        .context("get_torrent_download_dir failed")?;
        Ok(row.flatten())
    }
}

#[derive(Debug, Clone)]
pub struct InactiveTorrentFile {
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DownloadingTorrentFile {
    pub total_size: i64,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
    pub download_id: i64,
    pub state: DownloadState,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
}

#[derive(Debug, Clone)]
pub struct TorrentRow {
    pub info_hash: Vec<u8>,
    pub name: String,
    pub piece_length: i64,
    pub total_size: i64,
    /// Tracker URLs stored as tiers (BEP 12). Each inner Vec is a tier.
    pub tracker_url_tiers: Vec<Vec<String>>,
    pub state: TorrentState,
    pub uploaded: i64,
    pub peer_count: i32,
    /// BEP 9: raw bencoded info dictionary for serving metadata to peers.
    pub info_dict: Option<Vec<u8>>,
    /// BEP 52: v2 info hash (SHA-256, 32 bytes). None for v1-only torrents.
    pub info_hash_v2: Option<Vec<u8>>,
    /// BEP 52: meta version.
    pub meta_version: TorrentVersion,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DownloadRow {
    pub content_sha256: Option<Vec<u8>>,
    pub id: i64,
    pub file_id: Option<i64>,
    pub target_path: String,
    pub target_size: i64,
    pub state: DownloadState,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DownloadSourceRow {
    pub direct_peers: String,
    pub id: i64,
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub file_offset_in_torrent: i64,
    pub state: String,
    pub bytes_from_source: i64,
    pub output_path: Option<String>,
    pub output_digest: Option<Vec<u8>>,
    pub file_id: Option<i64>,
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
    pub meta_version: TorrentVersion,
    pub size: i64,
    pub total_size: i64,
}

#[derive(Debug, Clone)]
pub struct ScannedManagedFile {
    pub file_id: i64,
    pub size: i64,
    pub v2_pieces_root: Option<Vec<u8>>,
    pub disk_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchableTorrentFile {
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub size: i64,
    pub piece_length: i64,
    pub file_offset: i64,
    pub meta_version: TorrentVersion,
    pub torrent_state: TorrentState,
    pub pieces_root: Option<Vec<u8>>,
    pub current_disk_path: Option<String>,
    pub bound_file_id: Option<i64>,
    pub bound_file_size: Option<i64>,
    pub bound_paused: bool,
    pub have_pieces: u32,
    pub total_pieces: u32,
    pub(crate) missing_interior: bool,
}

#[derive(Debug, Clone)]
pub struct ContributingFile {
    pub content_sha256: Vec<u8>,
    pub file_id: i64,
    pub size: i64,
    pub torrent_file_size: i64,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub paused: bool,
    pub disk_paths: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct FileTorrentRow {
    pub peer_count: i64,
    pub uploaded: i64,
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub path_in_torrent: String,
    pub torrent_name: String,
    pub state: TorrentState,
    pub meta_version: TorrentVersion,
    pub piece_length: i64,
    pub torrent_file_size: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unchanged_checkpoints_stay_read_only_and_batches_roll_back() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("catalog.db")).await?;
        db.set_setting("contacts", "initial").await?;
        {
            let _turn = db.scan_writes.lock().await;
            let held = db.begin_scan_batch().await?;
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                db.set_setting("contacts", "initial"),
            )
            .await??;
            held.rollback().await?;
        }
        db.execute_raw(
            "CREATE TRIGGER reject_noop BEFORE UPDATE ON settings WHEN OLD.value=NEW.value
                        BEGIN SELECT RAISE(ABORT,'unchanged'); END",
        )
        .await?;
        db.set_settings_atomic(&[("contacts", "initial"), ("enabled", "yes")])
            .await?;
        db.execute_raw(
            "CREATE TRIGGER reject_last BEFORE UPDATE ON settings WHEN NEW.key='enabled'
                        BEGIN SELECT RAISE(ABORT,'last'); END",
        )
        .await?;
        assert!(
            db.set_settings_atomic(&[("contacts", "changed"), ("enabled", "no")])
                .await
                .is_err()
        );
        assert_eq!(
            db.get_setting("contacts").await?.as_deref(),
            Some("initial")
        );
        db.set_setting("contacts", "changed").await?;
        assert_eq!(
            db.get_setting("contacts").await?.as_deref(),
            Some("changed")
        );
        Ok(())
    }

    #[tokio::test]
    async fn paused_scan_count_is_the_intersection_even_for_sparse_scans() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        for id in 1..=6 {
            db.upsert_managed_file(&[id; 32], 1).await?;
        }
        sqlx::query("UPDATE managed_files SET paused=1 WHERE id IN (1,3,6)")
            .execute(&db.pool)
            .await?;
        assert_eq!(db.count_paused_managed_files().await?, 3);
        for mask in 0u32..64 {
            let seen = (1..=6)
                .filter(|id| mask & (1 << (id - 1)) != 0)
                .map(|id| (id, format!("/seen/{id}")))
                .collect();
            let expected = (mask & 0b100101_u32).count_ones();
            assert_eq!(db.count_paused_files(&seen).await?, u64::from(expected));
        }
        Ok(())
    }

    #[tokio::test]
    async fn unresolved_offsets_follow_the_full_layout_before_expanding_aliases() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let id = db.upsert_managed_file(&[9; 32], 5).await?;
        for i in 0..3 {
            db.upsert_file_location(id, &format!("/copy{i}"), i, 1)
                .await?;
        }
        let versions = [
            TorrentVersion::V1Only,
            TorrentVersion::V2Only,
            TorrentVersion::Hybrid,
        ];
        for version in versions {
            let hash = [version.to_db_int() as u8; 20];
            sqlx::query("INSERT INTO torrents(info_hash,name,piece_length,total_size,meta_version) VALUES(?,'sample',16,25,?)")
                .bind(hash.as_slice())
                .bind(version.to_db_int())
                .execute(&db.pool).await?;
            let files = [5, 3, 0, 5, 2, 5, 5]
                .into_iter()
                .enumerate()
                .map(|(i, size)| TorrentFile {
                    file_index: i as i32,
                    path: format!("file{i}"),
                    size,
                    is_padding: i == 4 && version != TorrentVersion::V2Only,
                    disk_path: if i == 0 {
                        "/copy0".into()
                    } else {
                        String::new()
                    },
                })
                .collect::<Vec<_>>();
            db.insert_torrent_files(&hash, &files).await?;
            db.insert_torrent_membership(id, &hash, 5, "file5").await?;
        }
        let candidates = db.find_unresolved_torrent_files().await?;
        assert_eq!(candidates.len(), versions.len() * 2 * 3);
        for version in versions {
            let hash = [version.to_db_int() as u8; 20];
            let layout = db.get_torrent_layout(&hash, version, 16).await?;
            for slot in [3, 6] {
                let rows = candidates
                    .iter()
                    .filter(|c| c.info_hash == hash && c.file_index == slot);
                let mut paths = Vec::new();
                for row in rows {
                    assert_eq!((row.size, row.total_size), (5, 25));
                    assert_eq!(
                        row.file_offset,
                        layout.files[slot as usize].offset_in_torrent
                    );
                    paths.push(row.disk_path.as_str());
                }
                paths.sort_unstable();
                assert_eq!(paths, ["/copy0", "/copy1", "/copy2"]);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn fast_inputs_preserve_partial_bindings_aliases_and_scanned_order() -> Result<()> {
        use std::borrow::Cow;
        let db = OwnDb::connect_in_memory().await?;
        let topic = [42; 20];
        db.upsert_torrent(
            &topic,
            "inputs",
            4,
            36,
            &[],
            &[1; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        let files: Vec<_> = (0..3)
            .map(|i| TorrentFile {
                file_index: i,
                path: format!("entry{i}"),
                size: 12,
                disk_path: if i == 2 {
                    "/partial".into()
                } else {
                    String::new()
                },
                is_padding: false,
            })
            .collect();
        db.insert_torrent_files(&topic, &files).await?;
        let exact = db.upsert_managed_file(&[1; 32], 12).await?;
        let moved = db.upsert_managed_file(&[2; 32], 7).await?;
        let bound = db.upsert_managed_file(&[3; 32], 3).await?;
        let unrelated = db.upsert_managed_file(&[4; 32], 99).await?;
        db.insert_torrent_membership(moved, &topic, 1, "entry1")
            .await?;
        let keep = vec![
            (exact, "/b".to_owned()),
            (moved, "/renamed".to_owned()),
            (bound, "/partial".to_owned()),
            (exact, "/a".to_owned()),
        ];
        for (id, path) in &keep {
            db.upsert_file_location(*id, path, *id, 2).await?;
        }
        let mut seen = vec![(unrelated, "/other".to_owned()); OwnDb::SCAN_PAGE + 10];
        for (i, row) in keep.iter().enumerate() {
            seen[i * 1366] = row.clone();
        }
        assert!(matches!(
            db.scan_inputs(&seen, None).await?,
            Cow::Borrowed(_)
        ));
        assert!(matches!(
            db.scan_inputs(&seen[..12], Some(0)).await?,
            Cow::Borrowed(_)
        ));
        let selected = db.scan_inputs(&seen, Some(0)).await?;
        assert_eq!(&*selected, keep);
        let previous = db.find_managed_files_for_scanned(&selected).await?;
        // Compare the prefiltered slots against the full layout for every
        // subset of the two aliases, the moved file and the bound path.
        // File offsets and piece coverage must include skipped neighbors.
        let all = db.list_matchable_torrent_files().await?;
        assert_eq!(all.len(), 3);
        for mask in 0..(1 << previous.len()) {
            let candidates = previous
                .iter()
                .enumerate()
                .filter(|(i, _)| mask & (1 << i) != 0)
                .map(|(_, row)| row.clone())
                .collect::<Vec<_>>();
            let expected = all
                .iter()
                .filter(|slot| {
                    candidates.iter().any(|c| {
                        c.size == slot.size
                            || Some(c.file_id) == slot.bound_file_id
                            || slot.current_disk_path.as_deref() == Some(c.disk_path.as_str())
                    })
                })
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(
                db.fast_matchable_files(&candidates, &PreviousPaths::default())
                    .await?,
                expected,
                "mask={mask}"
            );
        }

        // The header query accepts aliases. A different path to the
        // same bytes does not itself qualify for a path-only binding.
        db.upsert_file_location(bound, "/alias", 42, 2).await?;
        let alias = db
            .find_managed_files_for_scanned(&[(bound, "/alias".to_string())])
            .await?;
        assert_eq!(alias.len(), 1);
        assert!(
            db.fast_matchable_files(&alias, &PreviousPaths::default())
                .await?
                .is_empty()
        );
        db.delete_torrent(&topic).await?;
        let next = db.scan_inputs(&seen, Some(0)).await?;
        assert!(next.is_empty());
        assert!(!db.scanned_candidates_current(&next, &previous).await?);
        Ok(())
    }

    #[tokio::test]
    async fn scan_recheck_compares_filtered_pages_including_aliases_and_tail() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let id = db.upsert_managed_file(&[1; 32], 15).await?;
        let paused = db.upsert_managed_file(&[2; 32], 16).await?;
        for path in ["/a", "/b", "/tail"] {
            db.upsert_file_location(id, path, 1, 2).await?;
        }
        db.upsert_file_location(paused, "/paused", 2, 2).await?;
        sqlx::query("UPDATE managed_files SET paused=1 WHERE id=?")
            .bind(paused)
            .execute(&db.pool)
            .await?;
        let p = OwnDb::SCAN_PAGE;
        // A short first page, then an entirely filtered page, then
        // another alias of the same file at the start of the third.
        let mut seen = vec![(id, "/missing".to_owned()); 2 * p + 3];
        seen[0] = (id, "/a".into());
        seen[p - 1] = (id, "/b".into());
        seen[p] = (paused, "/paused".into());
        seen[p + 1] = (paused, "/a".into());
        seen[2 * p] = (id, "/a".into());
        seen[2 * p + 2] = (id, "/tail".into());
        let expected = db.find_managed_files_for_scanned(&seen).await?;
        assert_eq!(
            expected
                .iter()
                .map(|c| c.disk_path.as_str())
                .collect::<Vec<_>>(),
            ["/a", "/b", "/a", "/tail"]
        );
        assert!(db.scanned_candidates_current(&seen, &expected).await?);
        assert!(db.scanned_candidates_current(&seen[p..2 * p], &[]).await?);
        assert!(!db.scanned_candidates_current(&seen, &expected[..3]).await?);
        assert!(
            !db.scanned_candidates_current(&seen[..2 * p + 2], &expected)
                .await?
        );
        seen.swap(p - 1, 2 * p);
        assert!(!db.scanned_candidates_current(&seen, &expected).await?);
        seen.swap(p - 1, 2 * p);
        sqlx::query("UPDATE managed_files SET paused=0 WHERE id=?")
            .bind(paused)
            .execute(&db.pool)
            .await?;
        assert!(!db.scanned_candidates_current(&seen, &expected).await?);
        let resumed = db.find_managed_files_for_scanned(&seen).await?;
        db.upsert_file_location_with_mtime(id, "/tail", 1, 2, Some(5))
            .await?;
        assert!(!db.scanned_candidates_current(&seen, &resumed).await?);
        Ok(())
    }

    // Run in separate processes under /usr/bin/time -l. A repeated path
    // isolates retained row copies from SQLite page cache growth. Not a
    // measurement of unique-path lookups or real storage throughput.
    async fn recheck_memory(paged: bool) -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let id = db
            .upsert_managed_file_with_v2_root(&[1; 32], 1024, Some(&[2; 32]))
            .await?;
        let path = format!("/files/{}", "a".repeat(121));
        db.upsert_file_location(id, &path, 1, 2).await?;
        let seen = vec![(id, path); 567347];
        let snapshot = db.find_managed_files_for_scanned(&seen).await?;
        assert_eq!(snapshot.len(), seen.len());
        let start = std::time::Instant::now();
        let current = if paged {
            db.scanned_candidates_current(&seen, &snapshot).await?
        } else {
            db.find_managed_files_for_scanned(&seen).await? == snapshot
        };
        assert!(current);
        eprintln!("recheck paged={paged} elapsed={:?}", start.elapsed());
        Ok(())
    }
    #[tokio::test]
    #[ignore = "manual candidate revalidation peak RSS baseline"]
    async fn candidate_recheck_full_copy() -> Result<()> {
        recheck_memory(false).await
    }
    #[tokio::test]
    #[ignore = "manual candidate revalidation peak RSS"]
    async fn candidate_recheck_pages() -> Result<()> {
        recheck_memory(true).await
    }

    #[tokio::test]
    async fn states_round_trip_and_unknown_text_fails() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let hash = [9u8; 20];
        db.upsert_torrent(
            &hash,
            "n",
            16,
            16,
            &[],
            &[1; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        for state in [
            TorrentState::Discovered,
            TorrentState::Registered,
            TorrentState::Verifying,
            TorrentState::Seeding,
            TorrentState::Stopped,
        ] {
            db.update_torrent_state(&hash, state).await?;
            assert_eq!(db.get_torrent_info(&hash).await?.unwrap().state, state);
        }
        sqlx::query("UPDATE torrents SET state = 'nope' WHERE info_hash = ?1")
            .bind(hash.as_slice())
            .execute(&db.pool)
            .await?;
        assert!(db.get_torrent_info(&hash).await.is_err());

        sqlx::query("INSERT INTO downloads (target_path, target_size) VALUES ('/tmp/x', 1)")
            .execute(&db.pool)
            .await?;
        let id = 1;
        for state in [
            DownloadState::Pending,
            DownloadState::Downloading,
            DownloadState::Complete,
            DownloadState::Failed,
            DownloadState::Cancelled,
        ] {
            db.update_download_state(id, state).await?;
            assert_eq!(db.get_active_downloads().await?[0].state, state);
        }
        sqlx::query("UPDATE downloads SET state = 'nope' WHERE id = ?1")
            .bind(id)
            .execute(&db.pool)
            .await?;
        assert!(db.get_active_downloads().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn piece_batches_preserve_indices_and_existing_availability() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let hash = [42; 20];
        db.upsert_torrent(
            &hash,
            "archive.iso",
            16384,
            601 * 16384,
            &[],
            &[1; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        let pieces: Vec<_> = (0..601u32)
            .map(|i| {
                let mut value = [0; 20];
                value[..4].copy_from_slice(&i.to_be_bytes());
                value
            })
            .collect();
        db.insert_torrent_pieces(&hash, &pieces).await?;
        db.mark_pieces_have(&hash, &[299, 300, 600]).await?;
        db.insert_torrent_pieces(&hash, &pieces).await?;
        assert_eq!(db.get_have_piece_indices(&hash).await?, vec![299, 300, 600]);
        assert_eq!(
            db.get_piece_hashes(&hash).await?,
            (0..).zip(pieces).collect::<Vec<_>>()
        );
        Ok(())
    }

    /// Helper: set up a single-file torrent scenario with one managed file,
    /// one file_location, one torrent (seeding), one torrent_file, pieces (all have),
    /// and one torrent_membership.
    struct TestFixture {
        db: OwnDb,
        info_hash: [u8; 20],
        file_id: i64,
        disk_path: String,
        piece_length: i64,
        file_size: i64,
        num_pieces: usize,
    }

    impl TestFixture {
        async fn single_file_torrent(disk_path: &str) -> Self {
            let db = OwnDb::connect_in_memory().await.unwrap();

            let info_hash: [u8; 20] = [0xAA; 20];
            let sha256: [u8; 32] = [0xBB; 32];
            let piece_length: i64 = 262144; // 256 KB
            let file_size: i64 = 1_048_576; // 1 MB → 4 pieces
            let num_pieces = ((file_size + piece_length - 1) / piece_length) as usize;

            // managed file + location
            let file_id = db.upsert_managed_file(&sha256, file_size).await.unwrap();
            db.upsert_file_location(file_id, disk_path, 12345, 1)
                .await
                .unwrap();

            // torrent
            db.upsert_torrent(
                &info_hash,
                "test.iso",
                piece_length,
                file_size,
                &[],
                &[0u8; 20],
                6881,
                None,
                None,
                TorrentVersion::V1Only,
            )
            .await
            .unwrap();
            db.update_torrent_state(&info_hash, TorrentState::Seeding)
                .await
                .unwrap();

            // torrent file
            db.insert_torrent_files(
                &info_hash,
                &[TorrentFile {
                    file_index: 0,
                    path: "test.iso".to_string(),
                    size: file_size,
                    disk_path: disk_path.to_string(),
                    is_padding: false,
                }],
            )
            .await
            .unwrap();

            // pieces — all verified
            let piece_hashes: Vec<[u8; 20]> = (0..num_pieces)
                .map(|i| {
                    let mut h = [0u8; 20];
                    h[0] = i as u8;
                    h
                })
                .collect();
            db.insert_torrent_pieces(&info_hash, &piece_hashes)
                .await
                .unwrap();
            let all_indices: Vec<i32> = (0..num_pieces as i32).collect();
            db.mark_pieces_have(&info_hash, &all_indices).await.unwrap();

            // membership
            db.insert_torrent_membership(file_id, &info_hash, 0, "test.iso")
                .await
                .unwrap();

            Self {
                db,
                info_hash,
                file_id,
                disk_path: disk_path.to_string(),
                piece_length,
                file_size,
                num_pieces,
            }
        }
    }

    #[tokio::test]
    async fn download_retry_reclaims_only_the_same_failed_selection() -> Result<()> {
        let fixture = TestFixture::single_file_torrent("/data/base.iso").await;
        let db = fixture.db;
        let inputs = [DownloadInput {
            info_hash: fixture.info_hash,
            file_index: 0,
            file_offset: 0,
            direct: None,
            torrent: None,
        }];
        let start = |path: &'static str| db.create_download(path, fixture.file_size, &inputs);
        let id = start("/downloads/base.iso").await?;
        db.update_download_progress(id, 8192, 4096).await?;
        db.update_download_state(id, DownloadState::Failed).await?;
        assert!(
            db.get_torrent_downloading_files(&fixture.info_hash)
                .await?
                .is_empty()
        );
        let other = start("/alternate/base.iso").await?;
        assert_ne!(other, id);
        assert!(db.cancel_resumable_download(other).await?);
        assert_eq!(start("/downloads/base.iso").await?, id);
        assert!(start("/downloads/base.iso").await.is_err());
        let rows = db.get_torrent_downloading_files(&fixture.info_hash).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].download_id, id);
        assert_eq!(rows[0].bytes_verified, 0);
        assert_eq!(db.get_download_sources(id).await?.len(), 1);
        db.update_download_state(id, DownloadState::Failed).await?;
        assert!(db.cancel_resumable_download(id).await?);
        assert_ne!(start("/downloads/base.iso").await?, id);
        Ok(())
    }

    #[tokio::test]
    async fn download_progress_survives_writer_contention() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("busy.db")).await?;
        db.execute_raw(
            "INSERT INTO downloads(target_path,target_size) VALUES ('/downloads/base.iso', 65536)",
        )
        .await?;
        let writer = db.pool.begin_with("BEGIN IMMEDIATE").await?;
        let snapshot = OwnDb::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(
                    sqlx::sqlite::SqliteConnectOptions::new()
                        .filename(dir.path().join("busy.db"))
                        .busy_timeout(std::time::Duration::ZERO),
                )
                .await?,
        );
        snapshot.update_download_progress(1, 32768, 16384).await?;
        assert_eq!(snapshot.get_active_downloads().await?[0].bytes_verified, 0);
        writer.rollback().await?;
        snapshot.update_download_progress(1, 49152, 32768).await?;
        assert_eq!(db.get_active_downloads().await?[0].bytes_verified, 32768);
        db.execute_raw("DROP TABLE downloads").await?;
        assert!(
            snapshot
                .update_download_progress(1, 65536, 65536)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn download_outputs_preserve_primary_and_aggregate_progress() -> Result<()> {
        let fixture = TestFixture::single_file_torrent("/data/base.iso").await;
        let db = fixture.db;
        let size = fixture.file_size;
        let hashes = [fixture.info_hash, [1; 20], [2; 20]];
        for hash in &hashes[1..] {
            db.upsert_torrent(
                hash,
                "release.iso",
                fixture.piece_length,
                size,
                &[],
                &[0; 20],
                6881,
                None,
                None,
                TorrentVersion::V1Only,
            )
            .await?;
        }
        let inputs = hashes.map(|info_hash| DownloadInput {
            info_hash,
            file_index: 0,
            file_offset: 0,
            direct: None,
            torrent: None,
        });
        let id = db
            .create_download(&fixture.disk_path, size, &inputs)
            .await?;
        let sources = db.get_download_sources(id).await?;
        assert!(sources.iter().all(|s| s.output_path.is_none()));

        let variant = db.upsert_managed_file(&[3; 32], size).await?;
        let other_path = "/data/variant.iso";
        db.set_download_output(id, &hashes[1], other_path, variant)
            .await?;
        for hash in [hashes[0], hashes[2]] {
            db.set_download_output(id, &hash, &fixture.disk_path, fixture.file_id)
                .await?;
        }
        assert!(
            db.set_download_output(id, &[4; 20], other_path, variant)
                .await
                .is_err()
        );
        let sources = db.get_download_sources(id).await?;
        assert_eq!(
            sources
                .iter()
                .map(|s| (&s.info_hash[..], s.output_path.as_deref()))
                .collect::<Vec<_>>(),
            vec![
                (&hashes[0][..], Some(fixture.disk_path.as_str())),
                (&hashes[1][..], Some(other_path)),
                (&hashes[2][..], Some(fixture.disk_path.as_str()))
            ]
        );

        db.update_download_progress(id, size + 16384, size * 3)
            .await?;
        let pending = db.get_torrent_downloading_files(&fixture.info_hash).await?;
        assert_eq!((pending[0].size, pending[0].total_size), (size, size * 3));
        db.complete_download(id, fixture.file_id, size + 16384, size * 3)
            .await?;
        let rows = db.get_active_downloads().await?;
        assert_eq!(rows[0].file_id, Some(fixture.file_id));
        assert_eq!(rows[0].bytes_downloaded, size + 16384);
        assert_eq!(rows[0].bytes_verified, size * 3);
        Ok(())
    }

    /// Run the same transaction as a live detach without publishing a view.
    async fn simulate_detach(db: &OwnDb, info_hash: &[u8; 20], paths: &[String]) -> (u64, u64) {
        let matching_paths = db.find_file_paths_matching(paths).await.unwrap();
        assert!(!matching_paths.is_empty(), "should find matching paths");

        let result = db
            .detach_locations(Some(info_hash), &matching_paths)
            .await
            .unwrap();
        let files_detached = u64::from(result.torrents[info_hash]);
        let (pieces_have, _) = db.count_have_pieces(info_hash).await.unwrap();
        (files_detached, pieces_have as u64)
    }

    /// After detaching the only file path from a torrent, the file_location should
    /// be removed and the torrent should have no resolvable disk paths.
    #[tokio::test]
    async fn detach_single_path_removes_file_location() {
        let t = TestFixture::single_file_torrent("/data/test-file.iso").await;

        // Sanity: file has one location and one torrent membership
        let files = t.db.list_managed_files().await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].1.len(), 1);
        let memberships = t.db.get_file_torrent_info(t.file_id).await.unwrap();
        assert_eq!(memberships.len(), 1);

        // Detach
        let paths = vec![t.disk_path.clone()];
        let matching = t.db.find_file_paths_matching(&paths).await.unwrap();
        assert_eq!(matching, vec![t.disk_path.clone()]);

        let detached =
            t.db.detach_locations(Some(&t.info_hash), &matching)
                .await
                .unwrap();
        assert_eq!(
            detached.torrents[&t.info_hash], 1,
            "membership should be removed"
        );
        let files_after = t.db.list_managed_files().await.unwrap();
        let all_paths: Vec<&str> = files_after
            .iter()
            .flat_map(|(_, locs)| locs.iter().map(|l| l.path.as_str()))
            .collect();
        assert!(
            all_paths.is_empty(),
            "detach should remove the file_location, but paths still present: {:?}",
            all_paths
        );
    }

    /// After detaching the only file, get_torrent_layout should NOT resolve a disk
    /// path via the LIKE fallback in file_locations.
    #[tokio::test]
    async fn detach_clears_torrent_layout_disk_path() {
        let t = TestFixture::single_file_torrent("/data/test-file.iso").await;

        // Detach
        let paths = vec![t.disk_path.clone()];
        let matching = t.db.find_file_paths_matching(&paths).await.unwrap();
        t.db.detach_locations(Some(&t.info_hash), &matching)
            .await
            .unwrap();
        let layout =
            t.db.get_torrent_layout(&t.info_hash, TorrentVersion::V1Only, t.piece_length)
                .await
                .unwrap();
        assert_eq!(layout.files.len(), 1);
        assert!(
            layout.files[0].disk_path.as_os_str().is_empty(),
            "disk_path should be empty after detach, but got: {:?}",
            layout.files[0].disk_path
        );
    }

    /// Full detach simulation: after detaching the only path, pieces should be
    /// invalidated and the torrent should have 0 pieces_have.
    #[tokio::test]
    async fn detach_invalidates_pieces_when_no_disk_path() {
        let t = TestFixture::single_file_torrent("/data/test-file.iso").await;

        // Verify all pieces are have before detach
        let (have_before, total) = t.db.count_have_pieces(&t.info_hash).await.unwrap();
        assert_eq!(have_before, t.num_pieces as u32);
        assert_eq!(total, t.num_pieces as u32);

        // Simulate full detach including piece invalidation
        let (files_detached, pieces_have) =
            simulate_detach(&t.db, &t.info_hash, &[t.disk_path.clone()]).await;

        assert_eq!(files_detached, 1);
        // BUG: because get_torrent_layout resolves a disk_path via fallback,
        // the piece invalidation loop skips the file → pieces remain "have".
        assert_eq!(
            pieces_have, 0,
            "all pieces should be invalidated after detaching the only file, but {} remain",
            pieces_have
        );
    }

    async fn detach_all(db: &OwnDb, paths: &[String]) -> (u32, usize) {
        let detached = db.detach_locations(None, paths).await.unwrap();
        let remaining = db.find_file_paths_matching(paths).await.unwrap();
        (detached.torrents.values().sum(), remaining.len())
    }

    /// Detaching a file that has no torrent memberships (e.g. a .torrent file tracked
    /// only as a managed file) should still remove its file_location and managed_file.
    #[tokio::test]
    async fn detach_file_with_no_torrent_memberships() {
        let db = OwnDb::connect_in_memory().await.unwrap();

        // Register a file with a location but NO torrent memberships
        let sha256: [u8; 32] = [0xCC; 32];
        let file_id = db.upsert_managed_file(&sha256, 200_000).await.unwrap();
        let disk_path = "/data/some-file.torrent";
        db.upsert_file_location(file_id, disk_path, 99999, 1)
            .await
            .unwrap();

        // Sanity: file exists with one location
        let files = db.list_managed_files().await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].1.len(), 1);

        // Simulate detach_from_all_torrents
        let (total_detached, remaining_paths) = detach_all(&db, &[disk_path.to_string()]).await;

        assert_eq!(total_detached, 0, "no torrents to detach from");
        assert_eq!(
            remaining_paths, 0,
            "file_location should be removed even with no torrent memberships, \
             but {} path(s) remain",
            remaining_paths
        );

        // managed_file should also be cleaned up
        let files_after = db.list_managed_files().await.unwrap();
        assert!(
            files_after.is_empty(),
            "orphaned managed_file should be removed, but {} remain",
            files_after.len()
        );
    }

    /// A file with two locations is in a torrent. Detaching one path should remove
    /// that path's file_location, reroute the torrent to the other path, and keep seeding.
    #[tokio::test]
    async fn detach_one_of_two_paths_removes_detached_location() {
        let db = OwnDb::connect_in_memory().await.unwrap();

        let info_hash: [u8; 20] = [0xAA; 20];
        let piece_length: i64 = 262144;
        let file_size: i64 = 1_048_576;
        use sha2::Digest;
        let sha256: [u8; 32] = sha2::Sha256::digest(vec![0; file_size as usize]).into();
        let num_pieces = ((file_size + piece_length - 1) / piece_length) as usize;

        // One managed file with TWO locations
        let file_id = db.upsert_managed_file(&sha256, file_size).await.unwrap();
        db.upsert_file_location(file_id, "/data/copy-a/test.iso", 1000, 1)
            .await
            .unwrap();
        use std::os::unix::fs::MetadataExt;
        let copy = tempfile::NamedTempFile::new().unwrap();
        copy.as_file().set_len(file_size as u64).unwrap();
        let stat = copy.as_file().metadata().unwrap();
        let second = copy.path().to_str().unwrap();
        db.upsert_file_location(file_id, second, stat.ino() as i64, stat.dev() as i64)
            .await
            .unwrap();

        // Torrent setup
        db.upsert_torrent(
            &info_hash,
            "test.iso",
            piece_length,
            file_size,
            &[],
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();
        db.update_torrent_state(&info_hash, TorrentState::Seeding)
            .await
            .unwrap();
        db.insert_torrent_files(
            &info_hash,
            &[TorrentFile {
                file_index: 0,
                path: "test.iso".to_string(),
                size: file_size,
                disk_path: "/data/copy-a/test.iso".to_string(),
                is_padding: false,
            }],
        )
        .await
        .unwrap();
        let piece_hashes: Vec<[u8; 20]> = (0..num_pieces)
            .map(|i| {
                let mut h = [0u8; 20];
                h[0] = i as u8;
                h
            })
            .collect();
        db.insert_torrent_pieces(&info_hash, &piece_hashes)
            .await
            .unwrap();
        let all_indices: Vec<i32> = (0..num_pieces as i32).collect();
        db.mark_pieces_have(&info_hash, &all_indices).await.unwrap();
        db.insert_torrent_membership(file_id, &info_hash, 0, "test.iso")
            .await
            .unwrap();

        // Sanity: two locations, one membership
        let files = db.list_managed_files().await.unwrap();
        assert_eq!(files[0].1.len(), 2);

        // Detach only copy-a (simulate detach_from_all_torrents flow)
        let detach_path = "/data/copy-a/test.iso".to_string();
        let (_, _remaining_locations) = detach_all(&db, &[detach_path.clone()]).await;

        // The detached path should be gone from file_locations
        let files_after = db.list_managed_files().await.unwrap();
        let all_paths: Vec<&str> = files_after
            .iter()
            .flat_map(|(_, locs)| locs.iter().map(|l| l.path.as_str()))
            .collect();
        assert!(
            !all_paths.contains(&"/data/copy-a/test.iso"),
            "detached path should be removed from file_locations, but still present: {:?}",
            all_paths
        );

        // The other path should remain
        assert!(
            all_paths.contains(&second),
            "non-detached path should remain, but paths are: {:?}",
            all_paths
        );

        // Torrent should have rerouted to copy-b and still be seeding
        let layout = db
            .get_torrent_layout(&info_hash, TorrentVersion::V1Only, piece_length)
            .await
            .unwrap();
        assert_eq!(layout.files.len(), 1);
        assert_eq!(
            layout.files[0].disk_path,
            std::path::PathBuf::from(second),
            "torrent should reroute to remaining path"
        );

        let (pieces_have, _) = db.count_have_pieces(&info_hash).await.unwrap();
        assert_eq!(
            pieces_have, num_pieces as u32,
            "pieces should still be valid"
        );

        // Torrent state should remain "seeding" — no reason to stop
        let info = db.get_torrent_info(&info_hash).await.unwrap().unwrap();
        assert_eq!(
            info.state,
            TorrentState::Seeding,
            "torrent should remain seeding after reroute"
        );
    }

    /// Detaching one of two paths should NOT invalidate any pieces when the torrent
    /// successfully reroutes to the alternative location. This is the DB-level proof
    /// that the coordinator should skip stopping the swarm.
    #[tokio::test]
    async fn detach_rerouted_path_does_not_invalidate_pieces() {
        let db = OwnDb::connect_in_memory().await.unwrap();

        let info_hash: [u8; 20] = [0xAA; 20];
        let piece_length: i64 = 262144;
        let file_size: i64 = 1_048_576;
        use sha2::Digest;
        let sha256: [u8; 32] = sha2::Sha256::digest(vec![0; file_size as usize]).into();
        let num_pieces = ((file_size + piece_length - 1) / piece_length) as usize;

        // One managed file with TWO locations
        let file_id = db.upsert_managed_file(&sha256, file_size).await.unwrap();
        db.upsert_file_location(file_id, "/data/copy-a/test.iso", 1000, 1)
            .await
            .unwrap();
        use std::os::unix::fs::MetadataExt;
        let copy = tempfile::NamedTempFile::new().unwrap();
        copy.as_file().set_len(file_size as u64).unwrap();
        let stat = copy.as_file().metadata().unwrap();
        let second = copy.path().to_str().unwrap();
        db.upsert_file_location(file_id, second, stat.ino() as i64, stat.dev() as i64)
            .await
            .unwrap();

        // Torrent setup: disk_path points to copy-a
        db.upsert_torrent(
            &info_hash,
            "test.iso",
            piece_length,
            file_size,
            &[],
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();
        db.update_torrent_state(&info_hash, TorrentState::Seeding)
            .await
            .unwrap();
        db.insert_torrent_files(
            &info_hash,
            &[TorrentFile {
                file_index: 0,
                path: "test.iso".to_string(),
                size: file_size,
                disk_path: "/data/copy-a/test.iso".to_string(),
                is_padding: false,
            }],
        )
        .await
        .unwrap();
        let piece_hashes: Vec<[u8; 20]> = (0..num_pieces)
            .map(|i| {
                let mut h = [0u8; 20];
                h[0] = i as u8;
                h
            })
            .collect();
        db.insert_torrent_pieces(&info_hash, &piece_hashes)
            .await
            .unwrap();
        let all_indices: Vec<i32> = (0..num_pieces as i32).collect();
        db.mark_pieces_have(&info_hash, &all_indices).await.unwrap();
        db.insert_torrent_membership(file_id, &info_hash, 0, "test.iso")
            .await
            .unwrap();

        // Detach copy-a — simulate the coordinator flow step-by-step
        let detach_paths = vec!["/data/copy-a/test.iso".to_string()];
        let matching_paths = db.find_file_paths_matching(&detach_paths).await.unwrap();

        let change = db
            .detach_locations(Some(&info_hash), &matching_paths)
            .await
            .unwrap();
        assert_eq!(
            change.torrents[&info_hash], 0,
            "membership should survive via copy-b"
        );

        // After detach: layout should resolve to copy-b with a non-empty disk_path
        let layout = db
            .get_torrent_layout(&info_hash, TorrentVersion::V1Only, piece_length)
            .await
            .unwrap();
        assert_eq!(layout.files.len(), 1);
        assert!(
            layout.files[0].disk_path == std::path::Path::new(second),
            "rerouted torrent file should have a disk_path, got empty"
        );

        // No pieces should have been invalidated — the coordinator should NOT stop the swarm
        let (pieces_have, pieces_total) = db.count_have_pieces(&info_hash).await.unwrap();
        assert_eq!(
            pieces_have, num_pieces as u32,
            "all pieces should remain valid after reroute"
        );
        assert_eq!(pieces_total, num_pieces as u32);

        // State should still be seeding
        let info = db.get_torrent_info(&info_hash).await.unwrap().unwrap();
        assert_eq!(info.state, TorrentState::Seeding);
    }

    // -----------------------------------------------------------------------
    // BEP 12: tracker URL tier storage and backward compatibility
    // -----------------------------------------------------------------------

    #[test]
    fn parse_tracker_urls_tiered_format() {
        let json =
            r#"[["http://t1.example.com","http://t2.example.com"],["http://backup.example.com"]]"#;
        let tiers = parse_tracker_urls(json).unwrap();
        assert_eq!(tiers.len(), 2);
        assert_eq!(
            tiers[0],
            vec!["http://t1.example.com", "http://t2.example.com"]
        );
        assert_eq!(tiers[1], vec!["http://backup.example.com"]);
    }

    #[test]
    fn parse_tracker_urls_legacy_flat_format() {
        // Legacy format: flat array wraps into a single tier
        let json = r#"["http://t1.example.com","http://t2.example.com"]"#;
        let tiers = parse_tracker_urls(json).unwrap();
        assert_eq!(tiers.len(), 1);
        assert_eq!(
            tiers[0],
            vec!["http://t1.example.com", "http://t2.example.com"]
        );
    }

    #[test]
    fn parse_tracker_urls_empty_array() {
        let tiers = parse_tracker_urls("[]").unwrap();
        assert!(tiers.is_empty());
    }

    #[test]
    fn parse_tracker_urls_invalid_json() {
        assert!(parse_tracker_urls("not json").is_err());
    }

    #[test]
    fn parse_tracker_urls_empty_string() {
        assert!(parse_tracker_urls("").is_err());
    }

    #[tokio::test]
    async fn upsert_torrent_stores_tiered_tracker_urls() {
        let db = OwnDb::connect_in_memory().await.unwrap();
        let info_hash = [0xBBu8; 20];
        let tiers = vec![
            vec![
                "http://t1.example.com".to_string(),
                "http://t2.example.com".to_string(),
            ],
            vec!["http://backup.example.com".to_string()],
        ];

        db.upsert_torrent(
            &info_hash,
            "test",
            262144,
            1048576,
            &tiers,
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();

        let row = db.get_torrent_info(&info_hash).await.unwrap().unwrap();
        assert_eq!(row.tracker_url_tiers.len(), 2);
        assert_eq!(
            row.tracker_url_tiers[0],
            vec!["http://t1.example.com", "http://t2.example.com"]
        );
        assert_eq!(row.tracker_url_tiers[1], vec!["http://backup.example.com"]);
    }

    #[tokio::test]
    async fn upsert_torrent_empty_tiers() {
        let db = OwnDb::connect_in_memory().await.unwrap();
        let info_hash = [0xCCu8; 20];
        let tiers: Vec<Vec<String>> = vec![];

        db.upsert_torrent(
            &info_hash,
            "test",
            262144,
            1048576,
            &tiers,
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();

        let row = db.get_torrent_info(&info_hash).await.unwrap().unwrap();
        assert!(row.tracker_url_tiers.is_empty());
    }

    #[tokio::test]
    async fn torrent_download_progress_excludes_terminal_and_failed_states() -> Result<()> {
        let dir = tempfile::TempDir::new()?;
        let db_path = dir.path().join("dl-counts.db");
        let db = OwnDb::connect(&db_path).await?;
        let hash = [0xD1u8; 20];
        db.upsert_torrent(
            &hash,
            "counts",
            16384,
            500,
            &[],
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;

        let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db_path.display())).await?;
        for (idx, state) in ["pending", "downloading", "failed", "complete", "cancelled"]
            .iter()
            .enumerate()
        {
            let dl_id: i64 = sqlx::query_scalar(
                "INSERT INTO downloads (target_path, target_size, state, bytes_downloaded, bytes_verified)
                 VALUES (?1, 100, ?2, 80, 45) RETURNING id",
            )
            .bind(format!("/tmp/file-{idx}.bin"))
            .bind(state)
            .fetch_one(&pool)
            .await?;
            sqlx::query(
                "INSERT INTO download_sources (download_id, info_hash, file_index, file_offset_in_torrent)
                 VALUES (?1, ?2, ?3, ?4)",
            )
            .bind(dl_id)
            .bind(&hash[..])
            .bind(idx as i32)
            .bind((idx as i64) * 100)
            .execute(&pool)
            .await?;
        }
        pool.close().await;

        assert_eq!(db.torrent_download_progress(&hash).await?, (2, 90, 200));
        Ok(())
    }
}
