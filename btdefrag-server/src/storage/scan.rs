use std::path::PathBuf;

use anyhow::{Context, Result};
use log::{info, warn};
use tokio::sync::mpsc;
use walkdir::WalkDir;

use crate::storage::file_store::{FileStore, RegisterResult};

/// Progress while a directory scan is walking or registering files.
pub enum ScanProgress {
    Walking,
    Registering {
        found: u64,
        registered: u64,
        skipped: u64,
        current: PathBuf,
    },
    Reconciling {
        found: u64,
        registered: u64,
        skipped: u64,
    },
}

/// Result of a directory scan.
pub struct ScanResult {
    pub files_found: u64,
    pub files_registered: u64,
    pub files_skipped: u64,
    pub errors: Vec<String>,
    pub file_paths: Vec<String>,
    pub edited_paths: Vec<String>,
    /// Scanned `(file_id, canonical_disk_path)` pairs observed during this scan.
    pub seen_files: Vec<(i64, String)>,
}

/// A directory scan that walks paths and registers files via FileStore.
pub struct DirectoryScan {
    file_store: FileStore,
}

impl DirectoryScan {
    pub fn new(file_store: FileStore) -> Self {
        Self { file_store }
    }

    /// Scan the given directories, registering all regular files.
    /// When `include_dotfiles` is false, files and directories starting with '.' are skipped.
    /// Sends progress updates to `progress_tx` during the walk and registration phases.
    pub async fn scan_directories(
        &self,
        dirs: &[String],
        include_dotfiles: bool,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<ScanResult> {
        let _ = progress_tx.send(ScanProgress::Walking).await;

        // Collect all file paths using spawn_blocking (walkdir is sync).
        let dirs_owned: Vec<String> = dirs.to_vec();
        let paths: Vec<PathBuf> = tokio::task::spawn_blocking(move || {
            let mut paths = Vec::new();
            for dir in &dirs_owned {
                let walker = WalkDir::new(dir).follow_links(false);
                let mut it = walker.into_iter();
                while let Some(entry) = it.next() {
                    match entry {
                        Ok(e) => {
                            let name = e.file_name().to_string_lossy();
                            if !include_dotfiles && e.depth() > 0 && name.starts_with('.') {
                                if e.file_type().is_dir() {
                                    it.skip_current_dir();
                                }
                                continue;
                            }
                            if e.file_type().is_file() {
                                paths.push(e.into_path());
                            }
                        }
                        Err(e) => {
                            warn!("walk error: {}", e);
                        }
                    }
                }
            }
            paths
        })
        .await
        .context("directory walk task panicked")?;

        let files_found = paths.len() as u64;
        let file_paths: Vec<String> = paths.iter().map(|p| p.display().to_string()).collect();
        let mut files_registered = 0u64;
        let mut files_skipped = 0u64;
        let mut seen_files_map: std::collections::BTreeMap<i64, String> =
            std::collections::BTreeMap::new();
        let mut errors = Vec::new();
        let mut edited_paths = Vec::new();

        let _ = progress_tx
            .send(ScanProgress::Registering {
                found: files_found,
                registered: 0,
                skipped: 0,
                current: PathBuf::new(),
            })
            .await;

        for (i, path) in paths.iter().enumerate() {
            if (i + 1) % 1000 == 0 {
                info!("scan progress: {}/{} files", i + 1, files_found);
            }

            match self.file_store.register_file_tracking(path).await {
                Ok((RegisterResult::Registered(file_id), edited)) => {
                    files_registered += 1;
                    edited_paths.extend(edited);
                    let canonical = tokio::fs::canonicalize(path)
                        .await
                        .unwrap_or_else(|_| path.clone());
                    seen_files_map.insert(file_id, canonical.to_string_lossy().into_owned());
                }
                Ok((RegisterResult::AlreadyKnown(file_id), edited)) => {
                    files_skipped += 1;
                    edited_paths.extend(edited);
                    let canonical = tokio::fs::canonicalize(path)
                        .await
                        .unwrap_or_else(|_| path.clone());
                    seen_files_map.insert(file_id, canonical.to_string_lossy().into_owned());
                }
                Err(e) => {
                    errors.push(format!("{}: {}", path.display(), e));
                }
            }

            // Send progress every 10 files
            if (i + 1) % 10 == 0 || i + 1 == paths.len() {
                let _ = progress_tx
                    .send(ScanProgress::Registering {
                        found: files_found,
                        registered: files_registered,
                        skipped: files_skipped,
                        current: path.clone(),
                    })
                    .await;
            }
        }

        let ids: Vec<i64> = seen_files_map.keys().copied().collect();
        let seen_files: Vec<(i64, String)> = seen_files_map.into_iter().collect();
        match self.file_store.count_paused(&ids).await {
            Ok(paused_matches) if paused_matches > 0 => {
                info!(
                    "scan matched {} paused file(s); sharing remains paused until resume-file",
                    paused_matches
                );
            }
            Ok(_) => {}
            Err(e) => {
                log::debug!("scan: failed to count paused matches: {e}");
            }
        }

        info!(
            "scan complete: {} found, {} registered, {} skipped, {} errors",
            files_found,
            files_registered,
            files_skipped,
            errors.len()
        );

        Ok(ScanResult {
            files_found,
            files_registered,
            files_skipped,
            errors,
            file_paths,
            edited_paths,
            seen_files,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::own::OwnDb;

    #[tokio::test]
    async fn scan_registers_empty_zero_byte_files() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let dir = tempfile::tempdir()?;
        let empty = dir.path().join("empty.txt");
        std::fs::write(&empty, b"")?;

        let (tx, _rx) = mpsc::channel(16);
        let res = DirectoryScan::new(store)
            .scan_directories(&[dir.path().to_string_lossy().into_owned()], false, &tx)
            .await?;

        assert_eq!(res.files_found, 1);
        assert_eq!(res.files_registered, 1);
        assert_eq!(res.files_skipped, 0);
        assert!(res.errors.is_empty());

        let files = db.list_managed_files().await?;
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].0.size, 0);
        Ok(())
    }
}
