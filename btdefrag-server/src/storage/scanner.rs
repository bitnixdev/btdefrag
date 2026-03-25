use std::path::PathBuf;

use anyhow::{Context, Result};
use log::{info, warn};
use walkdir::WalkDir;

use crate::storage::file_store::{FileStore, RegisterResult};

/// Result of a directory scan.
pub struct ScanResult {
    pub files_found: u64,
    pub files_registered: u64,
    pub files_skipped: u64,
    pub errors: Vec<String>,
}

/// Directory scanner that walks paths and registers files via FileStore.
pub struct Scanner {
    file_store: FileStore,
}

impl Scanner {
    pub fn new(file_store: FileStore) -> Self {
        Self { file_store }
    }

    /// Scan the given directories, registering all regular files.
    pub async fn scan_directories(&self, dirs: &[String]) -> Result<ScanResult> {
        // Collect all file paths using spawn_blocking (walkdir is sync).
        let dirs_owned: Vec<String> = dirs.to_vec();
        let paths: Vec<PathBuf> = tokio::task::spawn_blocking(move || {
            let mut paths = Vec::new();
            for dir in &dirs_owned {
                for entry in WalkDir::new(dir).follow_links(false) {
                    match entry {
                        Ok(e) if e.file_type().is_file() => {
                            paths.push(e.into_path());
                        }
                        Ok(_) => {} // skip directories and symlinks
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
        let mut files_registered = 0u64;
        let mut files_skipped = 0u64;
        let mut errors = Vec::new();

        for (i, path) in paths.iter().enumerate() {
            if (i + 1) % 1000 == 0 {
                info!("scan progress: {}/{} files", i + 1, files_found);
            }

            // Skip empty files.
            match tokio::fs::metadata(path).await {
                Ok(meta) if meta.len() == 0 => {
                    files_skipped += 1;
                    continue;
                }
                Err(e) => {
                    errors.push(format!("{}: {}", path.display(), e));
                    continue;
                }
                _ => {}
            }

            match self.file_store.register_file(path).await {
                Ok(RegisterResult::Registered(_)) => {
                    files_registered += 1;
                }
                Ok(RegisterResult::AlreadyKnown(_)) => {
                    files_skipped += 1;
                }
                Err(e) => {
                    errors.push(format!("{}: {}", path.display(), e));
                }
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
        })
    }
}
