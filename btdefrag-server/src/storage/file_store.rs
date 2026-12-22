use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use anyhow::{Context, Result};
use log::debug;
use sha2::{Digest, Sha256};

use crate::bep::bep_0052::merkle::StreamingMerkleRoot;
use crate::db::own::{DedupGroup, OwnDb};

/// Result of registering a single file.
pub enum RegisterResult {
    /// File was newly registered with the given file_id.
    Registered(i64),
    /// File was already known (inode match), location refreshed.
    AlreadyKnown(i64),
}

/// Content-addressed file store backed by the own database.
#[derive(Clone)]
pub struct FileStore {
    db: OwnDb,
}

impl FileStore {
    pub fn new(db: OwnDb) -> Self {
        Self { db }
    }

    /// Register a file: stat it, check if its inode+size+mtime is already known
    /// (skip hashing if so), otherwise compute SHA-256 and upsert managed_file + file_location.
    pub async fn register_file(&self, path: &Path) -> Result<RegisterResult> {
        let (result, _) = self.register_file_tracking(path).await?;
        Ok(result)
    }

    /// Like `register_file`, and also returns any paths (including hardlink
    /// aliases sharing the modified inode) whose content identity changed.
    pub async fn register_file_tracking(
        &self,
        path: &Path,
    ) -> Result<(RegisterResult, Vec<String>)> {
        let path = tokio::fs::canonicalize(path)
            .await
            .with_context(|| format!("canonicalize failed: {}", path.display()))?;
        let path_str = path.to_str().context("non-UTF-8 path")?.to_string();

        let meta = tokio::fs::metadata(&path)
            .await
            .with_context(|| format!("stat failed: {}", path.display()))?;

        let size = meta.len() as i64;
        let inode = meta.ino() as i64;
        let device = meta.dev() as i64;
        let mtime_ns = metadata_mtime_ns(&meta);

        // Fast path: only skip hashing when inode, device, size, and mtime all match.
        if let Some(file_id) = self
            .db
            .find_verified_location_by_inode(inode, device, size, mtime_ns)
            .await?
        {
            let invalidated = self
                .db
                .upsert_file_location_with_mtime(file_id, &path_str, inode, device, Some(mtime_ns))
                .await?;
            return Ok((RegisterResult::AlreadyKnown(file_id), invalidated));
        }

        // Slow path: open, fstat, hash (SHA-256 + BEP 52 Merkle root), and verify stability in one blocking unit.
        let path_owned = path.to_path_buf();
        let (sha256, v2_root, stable_size, stable_inode, stable_device, stable_mtime_ns) =
            tokio::task::spawn_blocking(move || FileDigest::new(&path_owned).hashes_checked())
                .await
                .context("sha256 task panicked")?
                .with_context(|| format!("sha256 failed: {}", path.display()))?;

        debug!("SHA-256 {} -> {}", path.display(), hex::encode(&sha256));

        let file_id = self
            .db
            .upsert_managed_file_with_v2_root(
                &sha256,
                stable_size,
                v2_root.as_ref().map(|r| r.as_slice()),
            )
            .await?;
        let invalidated = self
            .db
            .upsert_file_location_with_mtime(
                file_id,
                &path_str,
                stable_inode,
                stable_device,
                Some(stable_mtime_ns),
            )
            .await?;

        Ok((RegisterResult::Registered(file_id), invalidated))
    }

    /// Count how many of the given managed file IDs are paused from sharing.
    pub async fn count_paused(&self, file_ids: &[i64]) -> Result<u64> {
        self.db.count_paused_files(file_ids).await
    }

    /// Check if a path is already registered with matching size and mtime.
    pub async fn is_registered(&self, path: &Path) -> Result<bool> {
        let meta = tokio::fs::metadata(path).await?;
        let size = meta.len() as i64;
        let inode = meta.ino() as i64;
        let device = meta.dev() as i64;
        let mtime_ns = metadata_mtime_ns(&meta);
        Ok(self
            .db
            .find_verified_location_by_inode(inode, device, size, mtime_ns)
            .await?
            .is_some())
    }

    /// Find groups of files eligible for hardlink deduplication.
    pub async fn find_dedup_candidates(&self) -> Result<Vec<DedupGroup>> {
        self.db.find_hardlink_candidates().await
    }

    pub async fn relocate(
        &self,
        file_id: i64,
        path: &str,
        inode: i64,
        device: i64,
        mtime_ns: Option<i64>,
    ) -> Result<()> {
        let _ = self
            .db
            .upsert_file_location_with_mtime(file_id, path, inode, device, mtime_ns)
            .await?;
        Ok(())
    }
}

pub(crate) fn metadata_mtime_ns(meta: &std::fs::Metadata) -> i64 {
    meta.mtime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.mtime_nsec())
}

/// SHA-256 of the bytes at a path, read in 64KB chunks.
pub(crate) struct FileDigest<'a>(&'a Path);

impl FileDigest<'_> {
    pub(crate) fn new(path: &Path) -> FileDigest<'_> {
        FileDigest(path)
    }

    pub(crate) fn sha256(&self) -> Result<[u8; 32]> {
        let mut file = std::fs::File::open(self.0)
            .with_context(|| format!("open failed: {}", self.0.display()))?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = file
                .read(&mut buf)
                .with_context(|| format!("read failed: {}", self.0.display()))?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(hasher.finalize().into())
    }

    pub(crate) fn sha256_checked(&self) -> Result<([u8; 32], i64, i64, i64, i64)> {
        let (sha256, _v2_root, size, ino, dev, mtime) = self.hashes_checked()?;
        Ok((sha256, size, ino, dev, mtime))
    }

    /// Hash an opened file handle (SHA-256 and BEP 52 Merkle root in one pass)
    /// and verify its inode, device, size, and mtime did not change before/after
    /// reading or at the path on disk.
    pub(crate) fn hashes_checked(
        &self,
    ) -> Result<([u8; 32], Option<[u8; 32]>, i64, i64, i64, i64)> {
        let mut file = std::fs::File::open(self.0)
            .with_context(|| format!("open failed: {}", self.0.display()))?;
        let before = file
            .metadata()
            .with_context(|| format!("fstat before hash failed: {}", self.0.display()))?;
        anyhow::ensure!(before.is_file(), "not a regular file: {}", self.0.display());
        let mut hasher = Sha256::new();
        let mut merkle = StreamingMerkleRoot::new();
        let mut buf = [0u8; 64 * 1024];
        let mut total = 0u64;
        loop {
            let n = file
                .read(&mut buf)
                .with_context(|| format!("read failed: {}", self.0.display()))?;
            if n == 0 {
                break;
            }
            total += n as u64;
            hasher.update(&buf[..n]);
            merkle.update(&buf[..n]);
        }
        let after = file
            .metadata()
            .with_context(|| format!("fstat after hash failed: {}", self.0.display()))?;
        let on_path = std::fs::symlink_metadata(self.0)
            .with_context(|| format!("stat path after hash failed: {}", self.0.display()))?;
        let before_mtime = metadata_mtime_ns(&before);
        let after_mtime = metadata_mtime_ns(&after);
        let path_mtime = metadata_mtime_ns(&on_path);
        anyhow::ensure!(
            total == before.len()
                && before.len() == after.len()
                && before.ino() == after.ino()
                && before.dev() == after.dev()
                && before_mtime == after_mtime
                && on_path.is_file()
                && on_path.ino() == before.ino()
                && on_path.dev() == before.dev()
                && on_path.len() == before.len()
                && path_mtime == before_mtime,
            "file changed while hashing: {}",
            self.0.display()
        );
        Ok((
            hasher.finalize().into(),
            merkle.finish(),
            before.len() as i64,
            before.ino() as i64,
            before.dev() as i64,
            before_mtime,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn register_file_rehashes_on_in_place_edit_and_prunes_orphan() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("mutable.bin");

        std::fs::write(&path, b"version-one-data")?;
        let first_id = match store.register_file(&path).await? {
            RegisterResult::Registered(id) => id,
            RegisterResult::AlreadyKnown(_) => anyhow::bail!("expected initial registration"),
        };
        assert!(matches!(
            store.register_file(&path).await?,
            RegisterResult::AlreadyKnown(id) if id == first_id
        ));

        // Overwrite in-place with different size (preserves inode on Unix).
        std::fs::write(&path, b"version-two-longer-data")?;
        let second_id = match store.register_file(&path).await? {
            RegisterResult::Registered(id) => id,
            RegisterResult::AlreadyKnown(_) => anyhow::bail!("expected re-hash after edit"),
        };
        assert_ne!(first_id, second_id);

        // Orphaned managed_file from version-one must be pruned.
        let files = db.list_managed_files().await?;
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].0.id, second_id);
        assert_eq!(files[0].0.size, b"version-two-longer-data".len() as i64);
        Ok(())
    }
}
