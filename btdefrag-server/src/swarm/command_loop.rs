// Seeding loop: single-threaded actor that owns all mutable seeding state.
//
// All mutation operations are received as Command messages via an mpsc channel.
// The actor owns the SeedCatalog (which in turn owns active_swarms,
// OwnDb, FileStore, TrackerClient, SwarmRoutes).
// Only reachable via the command channel.

use anyhow::Result;
use log::{info, warn};
use tokio::sync::mpsc;

use btdefrag_proto::btdefrag::ScanProgress;

use crate::storage::scan::DirectoryScan;
use crate::swarm::catalog::SeedCatalog;
use crate::swarm::commands::{Command, FileRef, ScanCommandResult};
use crate::web::events::{EventTx, StateEvent};

pub struct SeedingLoop {
    catalog: SeedCatalog,
    rx: mpsc::Receiver<Command>,
    event_tx: EventTx,
}

impl SeedingLoop {
    pub fn new(catalog: SeedCatalog, rx: mpsc::Receiver<Command>, event_tx: EventTx) -> Self {
        Self {
            catalog,
            rx,
            event_tx,
        }
    }

    /// Run the actor loop. Resumes seeding on startup, then processes commands.
    pub async fn run(mut self) {
        // Resume seeding before entering the command loop
        if let Err(e) = self.catalog.resume_seeding().await {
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

    pub(super) async fn handle_command(&mut self, cmd: Command) {
        match cmd {
            Command::AddTorrent {
                torrent_path,
                data_directory,
                progress_tx,
                reply,
            } => {
                let result = self
                    .catalog
                    .add_torrent(&torrent_path, data_directory.as_deref(), progress_tx)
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
                let result = self.catalog.attach_paths(&info_hash, &paths).await;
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
                    Some(ih) => self.catalog.detach_paths(&ih, &paths).await,
                    None => self.catalog.detach_all(&paths).await,
                };
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::StopTorrent { info_hash, reply } => {
                let result = self.catalog.stop_torrent(&info_hash).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::StopFile { disk_path, reply } => {
                let result = self.catalog.stop_file(&disk_path).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::RemoveFile { disk_path, reply } => {
                let result = self.catalog.remove_file(&disk_path).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::UnregisterFile { file, reply } => {
                let result = self.handle_unregister_file(file).await;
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
                    .catalog
                    .fill_file(&target_path, &source_info_hash, source_file_index)
                    .await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }
        }
    }

    async fn handle_unregister_file(&self, file: FileRef) -> Result<(bool, String)> {
        let db = self.catalog.db();
        match file {
            FileRef::Id(file_id) => {
                let ok = db.unregister_file_by_id(file_id).await?;
                Ok((ok, format!("file_id={file_id}")))
            }
            FileRef::Path(path) => {
                let path = path.to_string_lossy().into_owned();
                let ok = db.unregister_file_by_path(&path).await?;
                Ok((ok, path))
            }
        }
    }

    async fn handle_scan(
        &mut self,
        paths: &[String],
        include_dotfiles: bool,
        progress_tx: &mpsc::Sender<ScanProgress>,
    ) -> Result<ScanCommandResult> {
        let result = DirectoryScan::new(self.catalog.file_store().clone())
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

        if let Err(e) = self.catalog.reconcile_memberships().await {
            warn!("post-scan membership reconciliation failed: {e}");
        }
        if result.files_registered > 0 {
            if let Err(e) = self.catalog.check_inactive_torrents().await {
                warn!("post-scan torrent check failed: {e}");
            }
        }

        Ok(scan_result)
    }
}
