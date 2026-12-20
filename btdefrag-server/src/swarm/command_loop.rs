// Seeding loop: single-threaded actor that owns all mutable seeding state.
//
// All mutation operations are received as Command messages via an mpsc channel.
// The actor owns the SeedCatalog (which in turn owns active_swarms,
// OwnDb, FileStore, TrackerClient, SwarmRoutes).
// Only reachable via the command channel.

use log::{info, warn};
use tokio::sync::mpsc;

use crate::swarm::catalog::SeedCatalog;
use crate::swarm::commands::Command;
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

            Command::ResumeFile { disk_path, reply } => {
                let result = self.catalog.resume_file(&disk_path).await;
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
                let result = self.catalog.unregister(file).await;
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
                    .catalog
                    .scan(&paths, include_dotfiles, &progress_tx)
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

            Command::SeedPublished { info_hashes } => {
                self.catalog.seed_published(&info_hashes).await;
                self.emit_event();
            }
        }
    }
}
