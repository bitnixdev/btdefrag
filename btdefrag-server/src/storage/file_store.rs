use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use anyhow::{Context, Result};
use log::debug;
use sha2::{Digest, Sha256};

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

    /// Register a file: stat it, check if its inode is already known (skip hashing if so),
    /// otherwise compute SHA-256, upsert managed_file + file_location.
    pub async fn register_file(&self, path: &Path) -> Result<RegisterResult> {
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

        // Fast path: if we already have this inode+device, just refresh the location.
        if let Some(loc) = self.db.find_location_by_inode(inode, device).await? {
            self.db
                .upsert_file_location(loc.file_id, &path_str, inode, device)
                .await?;
            return Ok(RegisterResult::AlreadyKnown(loc.file_id));
        }

        // Slow path: compute SHA-256.
        let path_owned = path.to_path_buf();
        let sha256 = tokio::task::spawn_blocking(move || FileDigest::new(&path_owned).sha256())
            .await
            .context("sha256 task panicked")?
            .with_context(|| format!("sha256 failed: {}", path.display()))?;

        debug!("SHA-256 {} -> {}", path.display(), hex::encode(&sha256));

        let file_id = self.db.upsert_managed_file(&sha256, size).await?;
        self.db
            .upsert_file_location(file_id, &path_str, inode, device)
            .await?;

        Ok(RegisterResult::Registered(file_id))
    }

    /// Check if a path is already registered.
    pub async fn is_registered(&self, path: &Path) -> Result<bool> {
        let meta = tokio::fs::metadata(path).await?;
        let inode = meta.ino() as i64;
        let device = meta.dev() as i64;
        Ok(self
            .db
            .find_location_by_inode(inode, device)
            .await?
            .is_some())
    }

    /// Find groups of files eligible for hardlink deduplication.
    pub async fn find_dedup_candidates(&self) -> Result<Vec<DedupGroup>> {
        self.db.find_hardlink_candidates().await
    }

    pub async fn relocate(&self, file_id: i64, path: &str, inode: i64, device: i64) -> Result<()> {
        self.db
            .upsert_file_location(file_id, path, inode, device)
            .await
    }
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
}
