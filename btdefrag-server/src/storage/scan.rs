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
                            if !include_dotfiles && name.starts_with('.') {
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
        let mut errors = Vec::new();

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
        })
    }
}
