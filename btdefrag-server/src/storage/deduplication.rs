use std::collections::HashMap;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use anyhow::{Context, Result};
use log::{info, warn};

use crate::db::own::FileLocation;
use crate::storage::file_store::FileStore;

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

                // Use the first location as the canonical source.
                let canonical = locs[0];
                let canonical_path = Path::new(&canonical.path);

                // Verify canonical still exists and is accessible.
                if !canonical_path.exists() {
                    warn!("canonical path missing: {}", canonical.path);
                    continue;
                }

                groups_processed += 1;

                for dup in &locs[1..] {
                    let dup_path = Path::new(&dup.path);

                    // Verify the duplicate still exists.
                    if !dup_path.exists() {
                        warn!("duplicate path missing: {}", dup.path);
                        continue;
                    }

                    // Check that inodes are actually different (might have been linked already).
                    let dup_meta = match std::fs::metadata(dup_path) {
                        Ok(m) => m,
                        Err(e) => {
                            errors.push(format!("{}: stat failed: {}", dup.path, e));
                            continue;
                        }
                    };
                    let canon_meta = match std::fs::metadata(canonical_path) {
                        Ok(m) => m,
                        Err(e) => {
                            errors.push(format!("{}: stat failed: {}", canonical.path, e));
                            continue;
                        }
                    };

                    if dup_meta.ino() == canon_meta.ino() {
                        // Already the same inode — nothing to do.
                        continue;
                    }

                    let file_size = dup_meta.len();

                    // Atomic replace: rename to .bak, hardlink, remove .bak.
                    let bak_path = format!("{}.dedup-bak", dup.path);
                    let bak = Path::new(&bak_path);

                    if let Err(e) = std::fs::rename(dup_path, bak) {
                        errors.push(format!("{}: rename to bak failed: {}", dup.path, e));
                        continue;
                    }

                    if let Err(e) = std::fs::hard_link(canonical_path, dup_path) {
                        // Restore from backup.
                        if let Err(restore_err) = std::fs::rename(bak, dup_path) {
                            errors.push(format!(
                                "{}: hardlink failed ({}) AND restore failed ({})",
                                dup.path, e, restore_err
                            ));
                        } else {
                            errors.push(format!("{}: hardlink failed: {}", dup.path, e));
                        }
                        continue;
                    }

                    if let Err(e) = std::fs::remove_file(bak) {
                        warn!("failed to remove backup {}: {}", bak_path, e);
                    }

                    // Update the DB location with the new inode.
                    let new_meta = std::fs::metadata(dup_path).context("stat after hardlink")?;
                    let db = self.file_store.db();
                    if let Err(e) = db
                        .upsert_file_location(
                            dup.file_id,
                            &dup.path,
                            new_meta.ino() as i64,
                            new_meta.dev() as i64,
                        )
                        .await
                    {
                        errors.push(format!("{}: db update failed: {}", dup.path, e));
                    }

                    links_created += 1;
                    space_saved += file_size;

                    info!(
                        "hardlinked {} -> {} (saved {} bytes)",
                        dup.path, canonical.path, file_size
                    );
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
