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

            Command::RegisterMetainfo {
                meta,
                data_directory,
                preferred_topic,
                gate,
                reply,
            } => {
                if !gate.try_begin_registration() {
                    let _ = reply.send(Err(crate::swarm::catalog::CatalogError::conflict(
                        "magnet cancelled",
                    )
                    .into()));
                    return;
                }
                let info_hash = meta.info_hash;
                let result = self
                    .catalog
                    .register_metainfo(*meta, None, data_directory.as_deref(), None)
                    .await;
                if result.is_ok() {
                    if let Some(topic) = preferred_topic
                        && topic != info_hash
                    {
                        let _ = self.catalog.set_preferred_topic(&info_hash, &topic).await;
                    }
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

            Command::StartTorrent { info_hash, reply } => {
                let result = self.catalog.start_torrent(&info_hash).await;
                if result.is_ok()
                    || matches!(
                        result
                            .as_ref()
                            .err()
                            .and_then(|e| e.downcast_ref::<crate::swarm::catalog::CatalogError>()),
                        Some(crate::swarm::catalog::CatalogError::Conflict(_))
                    )
                {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::oneshot;

    use crate::bep::bep_0052::metainfo::TorrentVersion;
    use crate::swarm::inbound::SwarmRoutes;
    use crate::tracker::TrackerClient;

    #[tokio::test]
    async fn start_torrent_conflict_emits_data_changed_event() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = crate::db::own::OwnDb::connect(&dir.path().join("loop.db"))
            .await
            .unwrap();
        let hash = [0x44u8; 20];
        db.upsert_torrent(
            &hash,
            "zero-pieces",
            16_384,
            100,
            &[],
            &[0; 20],
            0,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();
        db.update_torrent_state(&hash, crate::db::own::TorrentState::Stopped)
            .await
            .unwrap();

        let catalog = SeedCatalog::new(
            db,
            SwarmRoutes::default(),
            [0x11; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (_tx, rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = tokio::sync::broadcast::channel(8);
        let mut actor = SeedingLoop::new(catalog, rx, event_tx);

        let (reply_tx, reply_rx) = oneshot::channel();
        actor
            .handle_command(Command::StartTorrent {
                info_hash: hash,
                reply: reply_tx,
            })
            .await;

        let err = reply_rx.await.unwrap().unwrap_err();
        assert!(matches!(
            err.downcast_ref::<crate::swarm::catalog::CatalogError>(),
            Some(crate::swarm::catalog::CatalogError::Conflict(_))
        ));
        assert!(
            matches!(event_rx.try_recv(), Ok(StateEvent::DataChanged)),
            "expected DataChanged event after StartTorrent conflict"
        );
    }
}
