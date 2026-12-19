// Seeding loop: single-threaded actor that owns all mutable seeding state.
//
// All mutation operations are received as Command messages via an mpsc channel.
// The actor owns the SeedingCoordinator (which in turn owns active_swarms,
// OwnDb, FileStore, TrackerClient, SwarmRoutes).
// Only reachable via the command channel.

use anyhow::{Result, bail};
use log::{info, warn};
use tokio::sync::mpsc;

use btdefrag_proto::btdefrag::ScanProgress;

use crate::storage::scan::DirectoryScan;
use crate::swarm::commands::{Command, ScanCommandResult};
use crate::swarm::coordinator::{DetachResult, SeedingCoordinator};
use crate::web::events::{EventTx, StateEvent};

pub struct SeedingLoop {
    coordinator: SeedingCoordinator,
    rx: mpsc::Receiver<Command>,
    event_tx: EventTx,
}

impl SeedingLoop {
    pub fn new(
        coordinator: SeedingCoordinator,
        rx: mpsc::Receiver<Command>,
        event_tx: EventTx,
    ) -> Self {
        Self {
            coordinator,
            rx,
            event_tx,
        }
    }

    /// Run the actor loop. Resumes seeding on startup, then processes commands.
    pub async fn run(mut self) {
        // Resume seeding before entering the command loop
        if let Err(e) = self.coordinator.resume_seeding().await {
            warn!("failed to resume seeding: {e}");
        }

        while let Some(cmd) = self.rx.recv().await {
            self.handle_command(cmd).await;
        }

        info!("seeding loop shutting down (channel closed)");
    }

    fn emit_event(&self) {
        let _ = self.event_tx.send(StateEvent::DataChanged);
    }

    async fn handle_command(&mut self, cmd: Command) {
        match cmd {
            Command::AddTorrent {
                torrent_path,
                data_directory,
                progress_tx,
                reply,
            } => {
                let result = self
                    .coordinator
                    .add_torrent(&torrent_path, &data_directory, progress_tx)
                    .await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::AttachPaths {
                info_hash,
                paths,
                reply,
            } => {
                let result = self.coordinator.attach_paths(&info_hash, &paths).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::DetachPaths {
                info_hash,
                paths,
                reply,
            } => {
                let result = match info_hash {
                    Some(ih) => self.coordinator.detach_paths(&ih, &paths).await,
                    None => self.detach_from_all_torrents(&paths).await,
                };
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::StopTorrent { info_hash, reply } => {
                let result = self.coordinator.stop_torrent(&info_hash).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::StopFile { disk_path, reply } => {
                let result = self.coordinator.stop_file(&disk_path).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::RemoveFile { disk_path, reply } => {
                let result = self.coordinator.remove_file(&disk_path).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::UnregisterFile {
                file_id,
                file_path,
                reply,
            } => {
                let result = self.handle_unregister_file(file_id, &file_path).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::Scan {
                paths,
                include_dotfiles,
                progress_tx,
                reply,
            } => {
                let result = self
                    .handle_scan(&paths, include_dotfiles, &progress_tx)
                    .await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::FillFile {
                target_path,
                source_info_hash,
                source_file_index,
                reply,
            } => {
                let result = self
                    .coordinator
                    .fill_file(&target_path, &source_info_hash, source_file_index)
                    .await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }
        }
    }

    /// Detach paths from all torrents that reference them.
    async fn detach_from_all_torrents(&mut self, paths: &[String]) -> Result<DetachResult> {
        let matching_paths;
        let all_info_hashes: std::collections::HashSet<Vec<u8>>;
        {
            let db = self.coordinator.db();
            matching_paths = db.find_file_paths_matching(paths).await?;
            let all_info_hashes_vec = db.find_torrents_by_file_paths(&matching_paths).await?;
            all_info_hashes = all_info_hashes_vec.into_iter().collect();
        }

        let mut total_detached = 0u32;
        for ih_vec in &all_info_hashes {
            let info_hash: [u8; 20] = match ih_vec.clone().try_into() {
                Ok(h) => h,
                Err(_) => continue,
            };
            match self.coordinator.detach_paths(&info_hash, paths).await {
                Ok(r) => total_detached += r.files_detached,
                Err(e) => warn!("detach from {} failed: {e}", hex::encode(&info_hash)),
            }
        }

        // Clean up file_locations/managed_files for paths with no remaining memberships.
        // This handles files that had no torrent associations (the per-torrent loop above
        // won't touch those since find_torrents_by_file_paths returns nothing for them).
        let locations_removed = self
            .coordinator
            .db()
            .remove_file_locations_by_paths(&matching_paths)
            .await?;

        Ok(DetachResult {
            files_detached: total_detached + locations_removed as u32,
            pieces_have: 0,
            pieces_total: 0,
            state: format!("detached from {} torrent(s)", all_info_hashes.len()),
        })
    }

    async fn handle_unregister_file(
        &self,
        file_id: i64,
        file_path: &str,
    ) -> Result<(bool, String)> {
        let db = self.coordinator.db();
        if file_id != 0 {
            let ok = db.unregister_file_by_id(file_id).await?;
            Ok((ok, format!("file_id={}", file_id)))
        } else if !file_path.is_empty() {
            let ok = db.unregister_file_by_path(file_path).await?;
            Ok((ok, file_path.to_string()))
        } else {
            bail!("file_id or file_path required")
        }
    }

    async fn handle_scan(
        &mut self,
        paths: &[String],
        include_dotfiles: bool,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<ScanCommandResult> {
        let result = DirectoryScan::new(self.coordinator.file_store().clone())
            .scan_directories(paths, include_dotfiles, progress_tx)
            .await?;

        let scan_result = ScanCommandResult {
            files_found: result.files_found,
            files_registered: result.files_registered,
            files_skipped: result.files_skipped,
            errors: result.errors,
            file_paths: result.file_paths,
        };

        // Reconcile memberships and check inactive torrents after scan
        let _ = progress_tx
            .send(ScanProgress {
                phase: "reconciling".into(),
                files_found: result.files_found,
                files_registered: result.files_registered,
                files_skipped: result.files_skipped,
                files_total: result.files_found,
                ..Default::default()
            })
            .await;

        if let Err(e) = self.coordinator.reconcile_memberships().await {
            warn!("post-scan membership reconciliation failed: {e}");
        }
        if result.files_registered > 0 {
            if let Err(e) = self.coordinator.check_inactive_torrents().await {
                warn!("post-scan torrent check failed: {e}");
            }
        }

        Ok(scan_result)
    }
}
