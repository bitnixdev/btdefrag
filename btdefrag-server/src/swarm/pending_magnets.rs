//! Persistent, non-blocking coordinator for user-submitted magnet links.
//!
//! Accepting a magnet validates the URI immediately, persists it in SQLite
//! (`pending_magnets`), spawns a background non-blocking discovery task, and
//! hands off authenticated `Metainfo` to `SeedCatalog` via `Command::RegisterMetainfo`.

use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use anyhow::{Context, Result, ensure};
use log::{info, warn};
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::bep::bep_0009::{Magnet, MetadataIdentity};
use crate::db::own::{OwnDb, PendingMagnetState, TorrentRow, TorrentState};
use crate::swarm::catalog::CatalogError;
use crate::swarm::commands::{Command, CommandQueue, RegistrationGate};
use crate::swarm::magnet::{DiscoveryPolicy, MagnetLookup, MetadataProgress};
use crate::web::events::{EventTx, StateEvent};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitMagnetOutcome {
    Resolving {
        info_hash: String,
        name: String,
    },
    AlreadyResolving {
        info_hash: String,
        name: String,
    },
    AlreadyTracked {
        info_hash: String,
        name: String,
        state: String,
    },
}

struct ActiveMagnet {
    generation: u64,
    identity: MetadataIdentity,
    gate: RegistrationGate,
    cancel: CancellationToken,
    progress: watch::Receiver<MetadataProgress>,
    task: JoinHandle<()>,
}

/// Manages the lifecycle of pending magnets without holding locks across
/// network/DHT I/O. Short lifecycle transitions (`submit`, `cancel`, completion)
/// are serialized via `lifecycle` and guarded by a monotonic `generation`.
pub struct PendingMagnets {
    db: OwnDb,
    lookup: MagnetLookup,
    command_tx: CommandQueue,
    events: EventTx,
    lifecycle: Arc<AsyncMutex<()>>,
    next_gen: AtomicU64,
    active: Arc<Mutex<HashMap<[u8; 20], ActiveMagnet>>>,
}

impl PendingMagnets {
    pub fn new(db: OwnDb, lookup: MagnetLookup, command_tx: CommandQueue, events: EventTx) -> Self {
        Self {
            db,
            lookup,
            command_tx,
            events,
            lifecycle: Arc::new(AsyncMutex::new(())),
            next_gen: AtomicU64::new(1),
            active: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Validate, persist, and begin resolving a magnet in the background.
    /// Returns immediately without waiting on DHT, trackers, or peers.
    pub async fn submit(
        &self,
        uri: &str,
        data_directory: Option<String>,
    ) -> Result<SubmitMagnetOutcome> {
        let magnet = Magnet::try_from(uri)?;
        let identity = magnet.identity();
        let wire_hash = magnet.wire_hash();
        let hex_hash = hex::encode(wire_hash);

        let _guard = self.lifecycle.lock().await;

        // Fast path: torrent already fully registered in `torrents` AND matches
        // the full magnet identity (rejects conflicting hybrid btih/btmh topics).
        if let Some(row) = self.db.known_swarm(identity).await?
            && let Some(info) = row.info_dict.as_deref()
        {
            ensure!(identity.verify(info), "stored magnet identity mismatch");
            if is_fully_registered(&row) {
                return Ok(SubmitMagnetOutcome::AlreadyTracked {
                    info_hash: hex::encode(&row.info_hash),
                    name: row.name,
                    state: row.state.as_str().to_owned(),
                });
            }
        }

        let display_name = display_name_for(&magnet, &hex_hash);

        // Idempotent if already resolving in memory with the same full identity.
        {
            let guard = self.active.lock().expect("pending_magnets lock poisoned");
            if let Some(existing) = guard.get(&wire_hash) {
                ensure!(
                    existing.identity == identity,
                    "conflicting magnet identity already resolving"
                );
                return Ok(SubmitMagnetOutcome::AlreadyResolving {
                    info_hash: hex_hash,
                    name: display_name,
                });
            }
        }

        self.db
            .upsert_pending_magnet(&wire_hash, uri, &display_name, data_directory.as_deref())
            .await?;

        self.spawn_resolution(wire_hash, magnet, data_directory);
        let _ = self.events.send(StateEvent::DataChanged);

        Ok(SubmitMagnetOutcome::Resolving {
            info_hash: hex_hash,
            name: display_name,
        })
    }

    /// Resume all `resolving` magnets persisted in SQLite from a prior run.
    /// Non-blocking: spawns background tasks and returns immediately.
    pub async fn resume_all(&self) -> Result<usize> {
        let _guard = self.lifecycle.lock().await;
        let rows = self.db.list_pending_magnets().await?;
        let mut resumed = 0usize;
        for row in rows {
            if row.state != PendingMagnetState::Resolving {
                continue;
            }
            let Ok(wire_hash): Result<[u8; 20], _> = row.info_hash.as_slice().try_into() else {
                continue;
            };
            let Ok(magnet) = Magnet::try_from(row.uri.as_str()) else {
                let _ = self
                    .db
                    .update_pending_magnet_status(
                        &wire_hash,
                        PendingMagnetState::Failed,
                        Some("Stored magnet URI is invalid"),
                    )
                    .await;
                continue;
            };
            // Clean up any stale pending row ONLY when registration completed
            // durably (`registered`/`seeding`/`stopped`) AND identity verifies.
            if let Some(known) = self.db.known_swarm(magnet.identity()).await?
                && let Some(info) = known.info_dict.as_deref()
            {
                if !magnet.identity().verify(info) {
                    let _ = self
                        .db
                        .update_pending_magnet_status(
                            &wire_hash,
                            PendingMagnetState::Failed,
                            Some("Stored magnet identity mismatch"),
                        )
                        .await;
                    continue;
                }
                if is_fully_registered(&known) {
                    let _ = self.db.delete_pending_magnet(&wire_hash).await;
                    continue;
                }
            }
            self.spawn_resolution(wire_hash, magnet, row.data_directory);
            resumed += 1;
        }
        Ok(resumed)
    }

    /// Cancel an in-flight magnet resolution and delete its persistent row.
    /// Returns `CatalogError::Conflict` if `SeedingLoop` has already begun
    /// durable registration for this magnet.
    pub async fn cancel(&self, info_hash: [u8; 20]) -> Result<bool> {
        let _guard = self.lifecycle.lock().await;
        let removed_active = {
            let mut guard = self.active.lock().expect("pending_magnets lock poisoned");
            if let Some(active) = guard.get(&info_hash)
                && !active.gate.try_cancel()
            {
                return Err(CatalogError::conflict("magnet is already registering").into());
            }
            guard.remove(&info_hash)
        };
        let had_active = if let Some(active) = removed_active {
            active.cancel.cancel();
            active.task.abort();
            true
        } else {
            false
        };
        let deleted = self.db.delete_pending_magnet(&info_hash).await?;
        if deleted || had_active {
            let _ = self.events.send(StateEvent::DataChanged);
        }
        Ok(deleted || had_active)
    }

    /// Lock-free snapshot of live metadata resolution progress for one magnet.
    pub fn live_progress(&self, info_hash: &[u8; 20]) -> Option<MetadataProgress> {
        let guard = self.active.lock().expect("pending_magnets lock poisoned");
        guard
            .get(info_hash)
            .map(|active| active.progress.borrow().clone())
    }

    /// Snapshot of all active resolving magnets for dashboard rendering.
    pub fn live_all(&self) -> HashMap<[u8; 20], MetadataProgress> {
        let guard = self.active.lock().expect("pending_magnets lock poisoned");
        guard
            .iter()
            .map(|(&hash, active)| (hash, active.progress.borrow().clone()))
            .collect()
    }

    fn spawn_resolution(
        &self,
        wire_hash: [u8; 20],
        magnet: Magnet,
        data_directory: Option<String>,
    ) {
        let generation = self.next_gen.fetch_add(1, Ordering::Relaxed);
        let identity = magnet.identity();
        let gate = RegistrationGate::new();
        let task_gate = gate.clone();
        let cancel = CancellationToken::new();
        let (progress_tx, progress_rx) = watch::channel(MetadataProgress::default());

        let db = self.db.clone();
        let lookup = self.lookup.clone();
        let command_tx = self.command_tx.clone();
        let events = self.events.clone();
        let lifecycle = Arc::clone(&self.lifecycle);
        let active_map = Arc::clone(&self.active);
        let task_cancel = cancel.clone();

        // Hold `active` lock while spawning so the task cannot finish and attempt
        // to remove its map entry before `insert` completes.
        let mut guard = self.active.lock().expect("pending_magnets lock poisoned");
        let task = tokio::spawn(async move {
            let outcome = lookup
                .resolve_continuous(
                    &magnet,
                    DiscoveryPolicy::FallbackPublic,
                    progress_tx,
                    task_cancel.clone(),
                )
                .await;

            if task_cancel.is_cancelled() {
                return;
            }

            // Serialize completion against concurrent cancel/resubmit transitions.
            match outcome {
                Ok(resolved) => {
                    let (meta, hints) = resolved.into_parts();
                    let preferred_topic = (hints.topic() != meta.info_hash).then(|| hints.topic());
                    let (reply_tx, reply_rx) = tokio::select! {
                        _ = task_cancel.cancelled() => return,
                        slots = command_tx.manifest_reply() => slots,
                    };
                    let send_res = command_tx
                        .send(Command::RegisterMetainfo {
                            meta: Box::new(meta),
                            data_directory,
                            preferred_topic,
                            gate: task_gate,
                            reply: reply_tx,
                        })
                        .await;
                    let register_res = match send_res {
                        Ok(()) => reply_rx
                            .await
                            .context("seeding loop dropped magnet registration reply")
                            .and_then(|r| r),
                        Err(_) => Err(anyhow::anyhow!("seeding loop unavailable")),
                    };

                    let _guard = lifecycle.lock().await;
                    if !is_current_generation(&active_map, &wire_hash, generation)
                        || task_cancel.is_cancelled()
                    {
                        return;
                    }
                    match register_res {
                        Ok(added) => {
                            info!(
                                "magnet resolved and registered: {} ({}, state={})",
                                added.name, added.info_hash, added.state
                            );
                            let _ = db.delete_pending_magnet(&wire_hash).await;
                        }
                        Err(err)
                            if matches!(
                                err.downcast_ref::<CatalogError>(),
                                Some(CatalogError::Conflict(_))
                            ) =>
                        {
                            let _ = db.delete_pending_magnet(&wire_hash).await;
                        }
                        Err(err) => {
                            warn!(
                                "magnet {} registration failed: {err:#}",
                                hex::encode(wire_hash)
                            );
                            let _ = db
                                .update_pending_magnet_status(
                                    &wire_hash,
                                    PendingMagnetState::Failed,
                                    Some(&format!("Registration failed: {err}")),
                                )
                                .await;
                        }
                    }
                    remove_if_generation(&active_map, &wire_hash, generation);
                }
                Err(err) => {
                    let _guard = lifecycle.lock().await;
                    if !is_current_generation(&active_map, &wire_hash, generation)
                        || task_cancel.is_cancelled()
                    {
                        return;
                    }
                    warn!(
                        "magnet {} resolution stopped: {err:#}",
                        hex::encode(wire_hash)
                    );
                    let _ = db
                        .update_pending_magnet_status(
                            &wire_hash,
                            PendingMagnetState::Failed,
                            Some(&err.to_string()),
                        )
                        .await;
                    remove_if_generation(&active_map, &wire_hash, generation);
                }
            }

            let _ = events.send(StateEvent::DataChanged);
        });

        if let Some(old) = guard.insert(
            wire_hash,
            ActiveMagnet {
                generation,
                identity,
                gate,
                cancel,
                progress: progress_rx,
                task,
            },
        ) {
            let _ = old.gate.try_cancel();
            old.cancel.cancel();
            old.task.abort();
        }
    }
}

fn is_fully_registered(row: &TorrentRow) -> bool {
    matches!(
        row.state,
        TorrentState::Registered | TorrentState::Seeding | TorrentState::Stopped
    )
}

fn is_current_generation(
    active: &Mutex<HashMap<[u8; 20], ActiveMagnet>>,
    wire_hash: &[u8; 20],
    generation: u64,
) -> bool {
    active
        .lock()
        .expect("pending_magnets lock poisoned")
        .get(wire_hash)
        .is_some_and(|entry| entry.generation == generation)
}

fn remove_if_generation(
    active: &Mutex<HashMap<[u8; 20], ActiveMagnet>>,
    wire_hash: &[u8; 20],
    generation: u64,
) {
    let mut guard = active.lock().expect("pending_magnets lock poisoned");
    if guard
        .get(wire_hash)
        .is_some_and(|entry| entry.generation == generation)
    {
        guard.remove(wire_hash);
    }
}

fn display_name_for(magnet: &Magnet, fallback_hex: &str) -> String {
    magnet
        .parameters("dn")
        .map(str::trim)
        .find(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| fallback_hex.to_owned())
}

/// Strip userinfo, path passkeys, query strings, and fragments from a tracker URL
/// so credentials/passkeys are never exposed in API or UI responses.
pub fn sanitize_tracker_url(raw: &str) -> Option<String> {
    let mut url = Url::parse(raw).ok()?;
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    let host = url.host_str()?;
    Some(match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    })
}

/// Extract display-safe tracker URLs from a magnet URI.
pub fn sanitized_trackers(uri: &str) -> Vec<String> {
    let Ok(magnet) = Magnet::try_from(uri) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for raw in magnet.trackers() {
        let Some(cleaned) = sanitize_tracker_url(raw) else {
            continue;
        };
        if !out.contains(&cleaned) {
            out.push(cleaned);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::{
        bep_0003::{
            handshake::Handshake,
            messages::{PeerCodec, PeerMessage},
        },
        bep_0009::{METADATA_PIECE_SIZE, UtMetadataMessage},
        bep_0010::{ExtensionMessage, UT_METADATA_ID},
    };
    use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
    use crate::tracker::TrackerClient;
    use futures::{SinkExt, StreamExt};
    use serde_bencode::value::Value::{Bytes, Dict, Int, List};
    use sha1::{Digest, Sha1};
    use std::time::{Duration, Instant};
    use tokio::net::TcpListener;
    use tokio::sync::broadcast;
    use tokio::time::timeout;
    use tokio_util::codec::Framed;

    fn two_file_info(content_a: &[u8], content_b: &[u8]) -> Vec<u8> {
        let mut concat = Vec::new();
        concat.extend_from_slice(content_a);
        concat.extend_from_slice(content_b);
        let piece_len = 16384usize;
        let mut pieces = Vec::new();
        for chunk in concat.chunks(piece_len) {
            pieces.extend_from_slice(&Sha1::digest(chunk));
        }
        let files = List(vec![
            Dict(
                [
                    (b"length".to_vec(), Int(content_a.len() as i64)),
                    (b"path".to_vec(), List(vec![Bytes(b"matched.bin".to_vec())])),
                ]
                .into(),
            ),
            Dict(
                [
                    (b"length".to_vec(), Int(content_b.len() as i64)),
                    (
                        b"path".to_vec(),
                        List(vec![Bytes(b"unmatched.bin".to_vec())]),
                    ),
                ]
                .into(),
            ),
        ]);
        serde_bencode::to_bytes(&Dict(
            [
                (b"files".to_vec(), files),
                (b"name".to_vec(), Bytes(b"bundle".to_vec())),
                (b"piece length".to_vec(), Int(piece_len as i64)),
                (b"pieces".to_vec(), Bytes(pieces)),
            ]
            .into(),
        ))
        .unwrap()
    }

    async fn serve_metadata_once(listener: TcpListener, info: Vec<u8>) {
        let hash: [u8; 20] = Sha1::digest(&info).into();
        let size = info.len();
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(hs) = Handshake::read(&mut stream).await else {
            return;
        };
        if !hs.identifies(&hash) {
            return;
        }
        if Handshake::new(hash, [0x77; 20])
            .write(&mut stream)
            .await
            .is_err()
        {
            return;
        }
        let mut wire = Framed::new(stream, PeerCodec::default());
        let _ = wire.next().await;
        let _ = wire.next().await;
        let _ = wire
            .send(PeerMessage::Extended {
                ext_id: 0,
                payload: format!("d1:md11:ut_metadatai5ee13:metadata_sizei{size}ee").into_bytes(),
            })
            .await;
        while let Some(Ok(msg)) = wire.next().await {
            if let PeerMessage::Extended { ext_id: 5, payload } = msg
                && let Ok(UtMetadataMessage::Request { piece }) =
                    UtMetadataMessage::decode(&payload)
            {
                let start = (piece as usize) * METADATA_PIECE_SIZE;
                let end = (start + METADATA_PIECE_SIZE).min(size);
                let _ = wire
                    .send(PeerMessage::Extended {
                        ext_id: UT_METADATA_ID,
                        payload: UtMetadataMessage::Data {
                            piece,
                            total_size: size as u64,
                            data: info[start..end].to_vec(),
                        }
                        .encode(),
                    })
                    .await;
            }
        }
    }

    #[tokio::test]
    async fn submit_is_non_blocking_idempotent_and_cancellable() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let (cmd_tx, _cmd_rx) = CommandQueue::channel(8);
        let (events, _) = broadcast::channel(16);
        let lookup = MagnetLookup::new(
            SwarmRoutes::default(),
            Arc::new(TrackerClient::new()),
            [1; 20],
            None,
        );
        let pm = PendingMagnets::new(db.clone(), lookup, cmd_tx, events);

        // Silent dead tracker — submit must STILL return immediately (< 100ms).
        let hash = [0xaa; 20];
        let hex_hash = hex::encode(hash);
        let uri =
            format!("magnet:?xt=urn:btih:{hex_hash}&dn=Ubuntu+ISO&tr=udp://127.0.0.1:1/announce");
        let start = Instant::now();
        let first = pm.submit(&uri, None).await?;
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "submit blocked for {:?}",
            start.elapsed()
        );
        assert_eq!(
            first,
            SubmitMagnetOutcome::Resolving {
                info_hash: hex_hash.clone(),
                name: "Ubuntu ISO".to_owned(),
            }
        );

        // Second submit is idempotent.
        let second = pm.submit(&uri, None).await?;
        assert_eq!(
            second,
            SubmitMagnetOutcome::AlreadyResolving {
                info_hash: hex_hash,
                name: "Ubuntu ISO".to_owned(),
            }
        );
        assert!(pm.live_progress(&hash).is_some());
        assert_eq!(db.list_pending_magnets().await?.len(), 1);

        // Cancel deletes DB row and stops background task.
        assert!(pm.cancel(hash).await?);
        assert!(pm.live_progress(&hash).is_none());
        assert!(db.list_pending_magnets().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn resolves_and_registers_matching_existing_file_without_auto_downloading() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("test.db")).await?;

        // Pre-register one matching 16 KiB file on disk; second file is absent.
        let content_a = vec![0x41u8; 16384];
        let content_b = vec![0x42u8; 16384];
        let disk_a = dir.path().join("matched.bin");
        std::fs::write(&disk_a, &content_a)?;

        let routes = SwarmRoutes::default();
        let trackers = Arc::new(TrackerClient::new());
        let catalog = SeedCatalog::new(db.clone(), routes.clone(), [2; 20], None, trackers.clone());
        catalog.register_file(&disk_a).await?;

        let (cmd_tx, cmd_rx) = CommandQueue::channel(16);
        let (events, mut events_rx) = broadcast::channel(16);
        let seeding_task = tokio::spawn(SeedingLoop::new(catalog, cmd_rx, events.clone()).run());

        let info = two_file_info(&content_a, &content_b);
        let hash: [u8; 20] = Sha1::digest(&info).into();
        let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer_addr = peer_listener.local_addr()?;
        let peer_task = tokio::spawn(serve_metadata_once(peer_listener, info));

        let lookup = MagnetLookup::new(routes, trackers, [3; 20], None);
        let pm = PendingMagnets::new(db.clone(), lookup, cmd_tx, events);
        let uri = format!(
            "magnet:?xt=urn:btih:{}&dn=bundle&x.pe={peer_addr}",
            hex::encode(hash)
        );

        let res = pm.submit(&uri, None).await?;
        assert!(matches!(res, SubmitMagnetOutcome::Resolving { .. }));

        // Wait until torrent appears in `torrents` and `pending_magnets` clears.
        if timeout(Duration::from_secs(3), async {
            loop {
                if let Some(row) = db.get_pending_magnet(&hash).await.unwrap()
                    && row.state == PendingMagnetState::Failed
                {
                    panic!("magnet failed unexpectedly: {:?}", row.last_error);
                }
                if db.get_torrent_info(&hash).await.unwrap().is_some()
                    && db.list_pending_magnets().await.unwrap().is_empty()
                {
                    break;
                }
                let _ = timeout(Duration::from_millis(50), events_rx.recv()).await;
            }
        })
        .await
        .is_err()
        {
            panic!(
                "timed out: progress={:?}, pending={:?}, torrent={:?}",
                pm.live_progress(&hash),
                db.list_pending_magnets().await?,
                db.get_torrent_info(&hash).await?.map(|t| (t.name, t.state))
            );
        }

        let torrent = db
            .get_torrent_info(&hash)
            .await?
            .expect("torrent registered");
        assert_eq!(torrent.name, "bundle");
        // File 0 matched and verified -> 1 contributing file, 1 inactive file, 0 downloads!
        assert_eq!(db.count_torrent_contributing_files(&hash).await?, 1);
        assert_eq!(db.get_torrent_inactive_files(&hash).await?.len(), 1);
        assert_eq!(db.torrent_download_progress(&hash).await?, (0, 0, 0));

        // Re-submitting the same magnet now returns AlreadyTracked immediately.
        let again = pm.submit(&uri, None).await?;
        assert!(matches!(again, SubmitMagnetOutcome::AlreadyTracked { .. }));

        peer_task.abort();
        seeding_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn resume_all_restarts_persisted_magnets_across_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("resume.db")).await?;

        let content_a = vec![0x51u8; 16384];
        let content_b = vec![0x52u8; 16384];
        let info = two_file_info(&content_a, &content_b);
        let hash: [u8; 20] = Sha1::digest(&info).into();

        let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer_addr = peer_listener.local_addr()?;
        let peer_task = tokio::spawn(serve_metadata_once(peer_listener, info));

        let uri = format!(
            "magnet:?xt=urn:btih:{}&dn=resumed-bundle&x.pe={peer_addr}",
            hex::encode(hash)
        );
        db.upsert_pending_magnet(&hash, &uri, "resumed-bundle", None)
            .await?;

        let routes = SwarmRoutes::default();
        let trackers = Arc::new(TrackerClient::new());
        let catalog = SeedCatalog::new(db.clone(), routes.clone(), [4; 20], None, trackers.clone());
        let (cmd_tx, cmd_rx) = CommandQueue::channel(16);
        let (events, _) = broadcast::channel(16);
        let seeding_task = tokio::spawn(SeedingLoop::new(catalog, cmd_rx, events.clone()).run());

        let pm = PendingMagnets::new(
            db.clone(),
            MagnetLookup::new(routes, trackers, [5; 20], None),
            cmd_tx,
            events,
        );
        assert_eq!(pm.resume_all().await?, 1);

        timeout(Duration::from_secs(5), async {
            loop {
                if db.get_torrent_info(&hash).await.unwrap().is_some()
                    && db.list_pending_magnets().await.unwrap().is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await?;

        peer_task.abort();
        seeding_task.abort();
        Ok(())
    }

    #[test]
    fn sanitized_trackers_strips_passkeys_and_query_params() {
        let uri = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&tr=https%3A%2F%2Fuser:pass@tracker.example.org:8443/secret-passkey/announce?token=abc&tr=udp://open.tracker.test:6969/announce";
        assert_eq!(
            sanitized_trackers(uri),
            vec![
                "https://tracker.example.org:8443".to_owned(),
                "udp://open.tracker.test:6969".to_owned(),
            ]
        );
    }

    #[test]
    fn property_sanitized_trackers_never_leaks_credentials_paths_or_queries() {
        // Deterministic LCG seed for reproducible property testing across 200 cases.
        let mut state: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_u64 = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state
        };
        let schemes = ["http", "https", "udp"];
        for case in 0..200u32 {
            let scheme = schemes[(next_u64() as usize) % schemes.len()];
            let port_opt = (next_u64() % 2 == 0).then(|| 1024 + (next_u64() % 60000) as u16);
            let secret_user = format!("usr{:x}", next_u64() & 0xffff_ffff);
            let secret_pass = format!("pwd{:x}", next_u64() & 0xffff_ffff);
            let secret_path = format!("key{:x}", next_u64() & 0xffff_ffff);
            let secret_query = format!("tok{:x}", next_u64() & 0xffff_ffff);
            let host = format!("t{case}.example.test");
            let port_part = port_opt.map(|p| format!(":{p}")).unwrap_or_default();
            let raw_tr = format!(
                "{scheme}://{secret_user}:{secret_pass}@{host}{port_part}/{secret_path}/announce?passkey={secret_query}#frag"
            );
            let encoded_tr =
                url::form_urlencoded::byte_serialize(raw_tr.as_bytes()).collect::<String>();
            let uri = format!(
                "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&tr={encoded_tr}&tr={encoded_tr}"
            );
            let sanitized = sanitized_trackers(&uri);
            assert_eq!(sanitized.len(), 1, "case {case} must deduplicate");
            let out = &sanitized[0];
            assert!(!out.contains(&secret_user), "case {case} leaked username");
            assert!(!out.contains(&secret_pass), "case {case} leaked password");
            assert!(
                !out.contains(&secret_path),
                "case {case} leaked path passkey"
            );
            assert!(
                !out.contains(&secret_query),
                "case {case} leaked query token"
            );
            assert!(!out.contains('#'), "case {case} leaked fragment");
            assert!(
                out.starts_with(&format!("{scheme}://{host}")),
                "case {case} lost host"
            );
        }
    }

    #[tokio::test]
    async fn property_pending_magnet_lifecycle_matches_model() -> Result<()> {
        use std::collections::HashSet;

        let db = OwnDb::connect_in_memory().await?;
        let (cmd_tx, _cmd_rx) = CommandQueue::channel(16);
        let (events, _) = broadcast::channel(64);
        let lookup = MagnetLookup::new(
            SwarmRoutes::default(),
            Arc::new(TrackerClient::new()),
            [0x19; 20],
            None,
        );
        let pm = PendingMagnets::new(db.clone(), lookup, cmd_tx, events);

        let mut state: u64 = 0xA1B2_C3D4_E5F6_0718;
        let mut next_u64 = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state
        };

        let pool_hashes: Vec<[u8; 20]> = (0..8u8).map(|i| [i + 1; 20]).collect();
        let names = ["", "   ", "Ubuntu 24.04", "日本語テスト", "a&b=c"];
        let mut model: HashSet<[u8; 20]> = HashSet::new();

        for _step in 0..40 {
            let hash = pool_hashes[(next_u64() as usize) % pool_hashes.len()];
            let op = next_u64() % 3;
            if op < 2 {
                // Submit (idempotent if already present)
                let dn = names[(next_u64() as usize) % names.len()];
                let encoded_dn =
                    url::form_urlencoded::byte_serialize(dn.as_bytes()).collect::<String>();
                let uri = format!(
                    "magnet:?xt=urn:btih:{}&dn={encoded_dn}&tr=udp://127.0.0.1:1/announce",
                    hex::encode(hash)
                );
                let out = pm.submit(&uri, None).await?;
                if model.contains(&hash) {
                    assert!(matches!(out, SubmitMagnetOutcome::AlreadyResolving { .. }));
                } else {
                    assert!(matches!(out, SubmitMagnetOutcome::Resolving { .. }));
                    model.insert(hash);
                }
            } else {
                // Cancel
                let removed = pm.cancel(hash).await?;
                assert_eq!(removed, model.remove(&hash));
            }
            let db_rows = db.list_pending_magnets().await?;
            assert_eq!(db_rows.len(), model.len());
            for h in &pool_hashes {
                assert_eq!(pm.live_progress(h).is_some(), model.contains(h));
            }
        }
        // Clean up all background tasks.
        for h in pool_hashes {
            let _ = pm.cancel(h).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancel_aborts_queued_registration_before_seeding_loop_commits() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("cancel-queued.db")).await?;

        let content_a = vec![0x61u8; 16384];
        let content_b = vec![0x62u8; 16384];
        let info = two_file_info(&content_a, &content_b);
        let hash: [u8; 20] = Sha1::digest(&info).into();

        let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer_addr = peer_listener.local_addr()?;
        let peer_task = tokio::spawn(serve_metadata_once(peer_listener, info));

        // Do NOT spawn SeedingLoop yet so Command::RegisterMetainfo stays queued.
        let (cmd_tx, mut cmd_rx) = CommandQueue::channel(16);
        let (events, _) = broadcast::channel(16);
        let routes = SwarmRoutes::default();
        let trackers = Arc::new(TrackerClient::new());
        let pm = PendingMagnets::new(
            db.clone(),
            MagnetLookup::new(routes.clone(), trackers.clone(), [6; 20], None),
            cmd_tx,
            events.clone(),
        );

        let uri = format!(
            "magnet:?xt=urn:btih:{}&dn=cancelled&x.pe={peer_addr}",
            hex::encode(hash)
        );
        pm.submit(&uri, None).await?;

        // Wait until RegisterMetainfo is actually queued in the command channel.
        let cmd = timeout(Duration::from_secs(5), cmd_rx.recv())
            .await?
            .expect("expected queued RegisterMetainfo");

        // Cancel BEFORE SeedingLoop drains the queued command.
        assert!(pm.cancel(hash).await?);

        // Now drain via SeedingLoop — cancelled command must NOT register the torrent.
        let catalog = SeedCatalog::new(db.clone(), routes, [7; 20], None, trackers);
        let mut loop_actor = SeedingLoop::new(catalog, cmd_rx, events);
        loop_actor.handle_command(cmd).await;

        assert!(
            db.get_torrent_info(&hash).await?.is_none(),
            "cancelled magnet must not be registered by queued command"
        );
        peer_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn cancel_after_actor_admits_registration_returns_conflict() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("cancel-admitted.db")).await?;

        let content_a = vec![0x63u8; 16384];
        let content_b = vec![0x64u8; 16384];
        let info = two_file_info(&content_a, &content_b);
        let hash: [u8; 20] = Sha1::digest(&info).into();

        let peer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer_addr = peer_listener.local_addr()?;
        let peer_task = tokio::spawn(serve_metadata_once(peer_listener, info));

        let (cmd_tx, mut cmd_rx) = CommandQueue::channel(16);
        let (events, _) = broadcast::channel(16);
        let pm = PendingMagnets::new(
            db.clone(),
            MagnetLookup::new(
                SwarmRoutes::default(),
                Arc::new(TrackerClient::new()),
                [6; 20],
                None,
            ),
            cmd_tx,
            events,
        );

        let uri = format!(
            "magnet:?xt=urn:btih:{}&dn=admitted&x.pe={peer_addr}",
            hex::encode(hash)
        );
        pm.submit(&uri, None).await?;

        let Command::RegisterMetainfo { gate, reply, .. } =
            timeout(Duration::from_secs(5), cmd_rx.recv())
                .await?
                .expect("expected queued RegisterMetainfo")
        else {
            panic!("unexpected command");
        };

        // Actor claims registration gate before cancel arrives.
        assert!(gate.try_begin_registration());
        let cancel_err = pm.cancel(hash).await.unwrap_err();
        assert!(matches!(
            cancel_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::Conflict(_))
        ));
        drop(reply);
        peer_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn conflicting_hybrid_identity_is_rejected_against_stored_torrent() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect(&dir.path().join("conflict.db")).await?;

        let content_a = vec![0x71u8; 16384];
        let content_b = vec![0x72u8; 16384];
        let info = two_file_info(&content_a, &content_b);
        let v1_hash: [u8; 20] = Sha1::digest(&info).into();
        let meta = crate::torrent::Metainfo::restore(&info, Vec::new(), Vec::new())?;
        db.register_torrent(&meta, &[1; 20], None).await?;
        db.update_torrent_state(&v1_hash, TorrentState::Registered)
            .await?;

        let (cmd_tx, _cmd_rx) = CommandQueue::channel(8);
        let (events, _) = broadcast::channel(8);
        let pm = PendingMagnets::new(
            db.clone(),
            MagnetLookup::new(
                SwarmRoutes::default(),
                Arc::new(TrackerClient::new()),
                [8; 20],
                None,
            ),
            cmd_tx,
            events,
        );

        // Hybrid magnet matching stored v1 btih but claiming an unrelated v2 btmh must fail.
        let bad_uri = format!(
            "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}",
            hex::encode(v1_hash),
            hex::encode([0xee; 32])
        );
        assert!(pm.submit(&bad_uri, None).await.is_err());

        // Partial registration (state = discovered) must NOT be deleted on resume_all.
        db.update_torrent_state(&v1_hash, TorrentState::Discovered)
            .await?;
        let valid_uri = format!("magnet:?xt=urn:btih:{}", hex::encode(v1_hash));
        db.upsert_pending_magnet(&v1_hash, &valid_uri, "partial", None)
            .await?;
        assert_eq!(pm.resume_all().await?, 1);
        assert!(db.get_pending_magnet(&v1_hash).await?.is_some());
        pm.cancel(v1_hash).await?;
        Ok(())
    }
}
