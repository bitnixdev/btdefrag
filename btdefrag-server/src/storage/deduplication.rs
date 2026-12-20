use std::collections::HashMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use log::{info, warn};
use rand::Rng;

use crate::db::own::FileLocation;
use crate::storage::file_store::{FileDigest, FileStore, metadata_mtime_ns};

/// Result of a deduplication run.
pub struct LinkResult {
    pub groups_processed: u64,
    pub links_created: u64,
    pub space_saved: u64,
    pub errors: Vec<String>,
}

/// Hardlink-based deduplication of identical managed files.
pub struct Deduplication {
    file_store: FileStore,
}

enum LinkOutcome {
    Linked {
        inode: i64,
        device: i64,
        mtime_ns: i64,
        bytes_saved: u64,
    },
    AlreadyLinked,
    Skipped(String),
}

fn verify_and_atomic_hardlink(
    canonical: &Path,
    duplicate: &Path,
    expected_sha256: &[u8],
    expected_size: i64,
) -> Result<LinkOutcome> {
    if expected_size <= 0 {
        return Ok(LinkOutcome::Skipped(format!(
            "zero-byte files are not hardlink deduplicated: {}",
            duplicate.display()
        )));
    }
    let canon_meta = std::fs::symlink_metadata(canonical)
        .with_context(|| format!("stat canonical failed: {}", canonical.display()))?;
    if !canon_meta.is_file() {
        return Ok(LinkOutcome::Skipped(format!(
            "canonical is not a regular file: {}",
            canonical.display()
        )));
    }
    let dup_meta = std::fs::symlink_metadata(duplicate)
        .with_context(|| format!("stat duplicate failed: {}", duplicate.display()))?;
    if !dup_meta.is_file() {
        return Ok(LinkOutcome::Skipped(format!(
            "duplicate is not a regular file: {}",
            duplicate.display()
        )));
    }
    if dup_meta.dev() != canon_meta.dev() {
        return Ok(LinkOutcome::Skipped(format!(
            "{}: different device from canonical",
            duplicate.display()
        )));
    }
    if dup_meta.ino() == canon_meta.ino() {
        return Ok(LinkOutcome::AlreadyLinked);
    }

    let (canon_digest, canon_size, canon_ino, canon_dev, canon_mtime) =
        FileDigest::new(canonical).sha256_checked()?;
    if canon_size != expected_size || canon_digest.as_slice() != expected_sha256 {
        anyhow::bail!(
            "canonical content or size mismatch: {}",
            canonical.display()
        );
    }
    let (dup_digest, dup_size, dup_ino, dup_dev, dup_mtime) =
        FileDigest::new(duplicate).sha256_checked()?;
    if dup_size != expected_size || dup_digest.as_slice() != expected_sha256 {
        anyhow::bail!(
            "duplicate content or size mismatch: {}",
            duplicate.display()
        );
    }

    let parent = duplicate
        .parent()
        .context("duplicate path has no parent directory")?;
    let nonce: u64 = rand::rng().random();
    let tmp_path = parent.join(format!(
        ".btdefrag-dedup-{}-{nonce:016x}",
        std::process::id()
    ));

    std::fs::hard_link(canonical, &tmp_path)
        .with_context(|| format!("hardlink failed for {}", duplicate.display()))?;

    // Re-check that the temporary link points to the authenticated canonical
    // inode and that neither canonical nor duplicate changed since verification.
    // Note: an external writer racing the final POSIX rename itself cannot be
    // prevented without OS-level file leases.
    let tmp_meta = std::fs::symlink_metadata(&tmp_path);
    let canon_now = std::fs::symlink_metadata(canonical);
    let dup_now = std::fs::symlink_metadata(duplicate);
    let stable = match (tmp_meta, canon_now, dup_now) {
        (Ok(t), Ok(c), Ok(d)) => {
            t.ino() as i64 == canon_ino
                && t.dev() as i64 == canon_dev
                && c.ino() as i64 == canon_ino
                && c.dev() as i64 == canon_dev
                && c.len() as i64 == canon_size
                && metadata_mtime_ns(&c) == canon_mtime
                && d.ino() as i64 == dup_ino
                && d.dev() as i64 == dup_dev
                && d.len() as i64 == dup_size
                && metadata_mtime_ns(&d) == dup_mtime
        }
        _ => false,
    };
    if !stable {
        let _ = std::fs::remove_file(&tmp_path);
        anyhow::bail!(
            "file changed between verification and atomic replace: {}",
            duplicate.display()
        );
    }

    if let Err(err) = std::fs::rename(&tmp_path, duplicate) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err)
            .with_context(|| format!("atomic rename failed for {}", duplicate.display()));
    }

    let new_meta = std::fs::symlink_metadata(duplicate).context("stat after hardlink")?;
    Ok(LinkOutcome::Linked {
        inode: new_meta.ino() as i64,
        device: new_meta.dev() as i64,
        mtime_ns: metadata_mtime_ns(&new_meta),
        bytes_saved: dup_size as u64,
    })
}

impl Deduplication {
    pub fn new(file_store: FileStore) -> Self {
        Self { file_store }
    }

    /// Find dedup candidates and replace duplicates with hardlinks.
    pub async fn deduplicate(&self) -> Result<LinkResult> {
        let groups = self.file_store.find_dedup_candidates().await?;

        let mut groups_processed = 0u64;
        let mut links_created = 0u64;
        let mut space_saved = 0u64;
        let mut errors = Vec::new();

        for group in &groups {
            // Group locations by device — hardlinks can only work within a device.
            let mut by_device: HashMap<i64, Vec<&FileLocation>> = HashMap::new();
            for loc in &group.locations {
                by_device.entry(loc.device).or_default().push(loc);
            }

            for (_device, locs) in &by_device {
                if locs.len() < 2 {
                    continue;
                }

                // Use the first existing location as the canonical source.
                let canonical = locs[0];
                let canonical_path = PathBuf::from(&canonical.path);
                if !tokio::fs::try_exists(&canonical_path)
                    .await
                    .unwrap_or(false)
                {
                    warn!("canonical path missing: {}", canonical.path);
                    continue;
                }

                groups_processed += 1;

                for dup in &locs[1..] {
                    let dup_path = PathBuf::from(&dup.path);
                    if !tokio::fs::try_exists(&dup_path).await.unwrap_or(false) {
                        warn!("duplicate path missing: {}", dup.path);
                        continue;
                    }

                    let canon_owned = canonical_path.clone();
                    let dup_owned = dup_path.clone();
                    let expected_sha256 = group.file.content_sha256.clone();
                    let expected_size = group.file.size;

                    let outcome = tokio::task::spawn_blocking(move || {
                        verify_and_atomic_hardlink(
                            &canon_owned,
                            &dup_owned,
                            &expected_sha256,
                            expected_size,
                        )
                    })
                    .await
                    .context("dedup task panicked")?;

                    match outcome {
                        Ok(LinkOutcome::AlreadyLinked) => {}
                        Ok(LinkOutcome::Skipped(reason)) => {
                            warn!("dedup skipped: {reason}");
                        }
                        Ok(LinkOutcome::Linked {
                            inode,
                            device,
                            mtime_ns,
                            bytes_saved,
                        }) => {
                            if let Err(e) = self
                                .file_store
                                .relocate(dup.file_id, &dup.path, inode, device, Some(mtime_ns))
                                .await
                            {
                                errors.push(format!("{}: db update failed: {}", dup.path, e));
                            }
                            links_created += 1;
                            space_saved += bytes_saved;
                            info!(
                                "hardlinked {} -> {} (saved {} bytes)",
                                dup.path, canonical.path, bytes_saved
                            );
                        }
                        Err(e) => {
                            errors.push(format!("{}: {e}", dup.path));
                        }
                    }
                }
            }
        }

        info!(
            "dedup complete: {} groups, {} links, {} bytes saved, {} errors",
            groups_processed,
            links_created,
            space_saved,
            errors.len()
        );

        Ok(LinkResult {
            groups_processed,
            links_created,
            space_saved,
            errors,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::own::OwnDb;

    #[tokio::test]
    async fn deduplicate_links_identical_files_and_rejects_modified_duplicate() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let dir = tempfile::tempdir()?;

        let canon = dir.path().join("canon.bin");
        let dup_ok = dir.path().join("dup_ok.bin");
        let dup_modified = dir.path().join("dup_modified.bin");
        let payload = b"shared-content-for-atomic-dedup";
        std::fs::write(&canon, payload)?;
        std::fs::write(&dup_ok, payload)?;
        std::fs::write(&dup_modified, payload)?;

        store.register_file(&canon).await?;
        store.register_file(&dup_ok).await?;
        store.register_file(&dup_modified).await?;

        // Mutate dup_modified after registration (same size) — dedup MUST NOT clobber it.
        let modified_payload = b"MODIFIED-content-for-atomic-ded";
        assert_eq!(modified_payload.len(), payload.len());
        std::fs::write(&dup_modified, modified_payload)?;

        let result = Deduplication::new(store).deduplicate().await?;
        assert_eq!(result.links_created, 1);
        assert_eq!(result.errors.len(), 1);

        let canon_ino = std::fs::symlink_metadata(&canon)?.ino();
        let dup_ok_ino = std::fs::symlink_metadata(&dup_ok)?.ino();
        let dup_mod_ino = std::fs::symlink_metadata(&dup_modified)?.ino();
        assert_eq!(canon_ino, dup_ok_ino);
        assert_ne!(canon_ino, dup_mod_ino);
        assert_eq!(std::fs::read(&dup_modified)?, modified_payload);
        Ok(())
    }

    #[tokio::test]
    async fn deduplicate_never_hardlinks_zero_byte_files() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db);
        let dir = tempfile::tempdir()?;

        let a = dir.path().join("a.keep");
        let b = dir.path().join("b.keep");
        std::fs::write(&a, b"")?;
        std::fs::write(&b, b"")?;

        store.register_file(&a).await?;
        store.register_file(&b).await?;

        let result = Deduplication::new(store).deduplicate().await?;
        assert_eq!(result.links_created, 0);
        assert!(result.errors.is_empty());

        assert_ne!(
            std::fs::symlink_metadata(&a)?.ino(),
            std::fs::symlink_metadata(&b)?.ino()
        );
        std::fs::write(&a, b"written-to-a")?;
        assert_eq!(std::fs::read(&b)?, b"");
        Ok(())
    }
}
