use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use btdefrag_proto::btdefrag::bt_defrag_server::BtDefrag;
use btdefrag_proto::btdefrag::*;

use crate::db::bitmagnet::BitmagnetDb;
use crate::db::own::OwnDb;
use crate::storage::file_store::FileStore;
use crate::swarm::commands::{Command, CommandQueue, FileRef};
use crate::swarm::downloads::Downloads;

#[cfg(test)]
mod scan_tests;
#[cfg(test)]
mod torrent_tests;

/// Shared server state accessible to all API handlers.
pub struct ServerState {
    pub scans: (crate::web::ScanTracker, crate::web::events::EventTx),
    pub dht: Option<crate::bep::bep_0005::node::DhtHandle>,
    pub tracker_client: Arc<crate::tracker::TrackerClient>,
    pub bitmagnet: Option<BitmagnetDb>,
    pub own_db: Option<OwnDb>,
    pub file_store: Option<FileStore>,
    pub command_tx: Option<CommandQueue>,
    pub downloads: Option<Arc<tokio::sync::Mutex<Downloads>>>,
}

pub struct BtDefragRpc {
    pub state: Arc<tokio::sync::RwLock<ServerState>>,
}

/// Helper to get the command sender from state.
async fn get_command_tx(state: &tokio::sync::RwLock<ServerState>) -> Result<CommandQueue, Status> {
    let s = state.read().await;
    s.command_tx.clone().ok_or_else(|| {
        Status::unavailable("seeding not configured (requires --db and --bt-listen)")
    })
}

fn proto_scan_progress(progress: &crate::storage::scan::ScanProgress) -> ScanProgress {
    use crate::storage::scan::ScanProgress as Domain;
    match progress {
        Domain::Walking => ScanProgress {
            phase: "walking".into(),
            ..Default::default()
        },
        Domain::Registering {
            found,
            registered,
            skipped,
            current,
            ..
        } => ScanProgress {
            phase: "registering".into(),
            files_found: *found,
            files_registered: *registered,
            files_skipped: *skipped,
            files_total: *found,
            current_path: current.display().to_string(),
            ..Default::default()
        },
        Domain::Reconciling {
            found,
            registered,
            skipped,
            ..
        } => ScanProgress {
            phase: "reconciling".into(),
            files_found: *found,
            files_registered: *registered,
            files_skipped: *skipped,
            files_total: *found,
            ..Default::default()
        },
    }
}

/// Helper to get the own_db from state.
async fn get_db(state: &tokio::sync::RwLock<ServerState>) -> Result<OwnDb, Status> {
    let s = state.read().await;
    s.own_db
        .clone()
        .ok_or_else(|| Status::unavailable("btdefrag database not configured"))
}

impl BtDefragRpc {
    async fn torrent_updates(
        &self,
    ) -> Result<crate::bep::bep_0046::Updates<crate::bep::bep_0005::node::DhtHandle>, Status> {
        let state = self.state.read().await;
        Ok(crate::bep::bep_0046::Updates::new(
            state
                .dht
                .clone()
                .ok_or_else(|| Status::unavailable("BEP 46 requires a DHT listener"))?,
            state
                .own_db
                .clone()
                .ok_or_else(|| Status::unavailable("btdefrag database not configured"))?,
            state
                .downloads
                .clone()
                .ok_or_else(|| Status::unavailable("downloading not configured"))?,
        ))
    }
}

#[tonic::async_trait]
impl BtDefrag for BtDefragRpc {
    type FollowUpdateStream = crate::bep::bep_0046::Subscription;
    type PublishUpdateStream = crate::bep::bep_0046::Subscription;

    async fn follow_update(
        &self,
        request: Request<FollowUpdateRequest>,
    ) -> Result<Response<Self::FollowUpdateStream>, Status> {
        let request = request.into_inner();
        let source = crate::bep::bep_0046::UpdateSource::try_from(request.uri.as_str())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let stream = self
            .torrent_updates()
            .await?
            .follow(source, request.output_directory.into())
            .await
            .map_err(|_| {
                Status::invalid_argument("expected an existing BEP 46 output directory")
            })?;
        Ok(Response::new(stream))
    }

    async fn publish_update(
        &self,
        request: Request<PublishUpdateRequest>,
    ) -> Result<Response<Self::PublishUpdateStream>, Status> {
        let stream = self
            .torrent_updates()
            .await?
            .publish(request.into_inner())
            .await
            .map_err(|_| {
                Status::failed_precondition(
                    "expected a signed, current revision of a registered public torrent",
                )
            })?;
        Ok(Response::new(stream))
    }

    async fn dht_scrape(
        &self,
        request: Request<DhtScrapeRequest>,
    ) -> Result<Response<DhtScrapeResponse>, Status> {
        let scrape = crate::bep::bep_0033::SwarmScrape::try_from(request.into_inner())?;
        let db = get_db(&self.state).await?;
        let (dht, tracker) = {
            let state = self.state.read().await;
            let dht = state
                .dht
                .clone()
                .ok_or_else(|| Status::failed_precondition("DHT is disabled"))?;
            (dht, state.tracker_client.clone())
        };
        Ok(Response::new(scrape.run(&db, &dht, &tracker).await?))
    }
    async fn scrape(
        &self,
        request: Request<ScrapeRequest>,
    ) -> Result<Response<ScrapeResponse>, Status> {
        let scrape = crate::bep::bep_0048::Scrape::try_from(request.into_inner())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let tracker = self.state.read().await.tracker_client.clone();
        // Never send tracker passkeys or arbitrary refusal text to the CLI.
        let report = tracker
            .scrape(scrape)
            .await
            .map_err(|_| Status::unavailable("tracker scrape failed or deferred"))?;
        Ok(Response::new(report.into()))
    }

    async fn dht_sample(
        &self,
        request: Request<DhtSampleRequest>,
    ) -> Result<Response<DhtSampleResponse>, Status> {
        let query = crate::bep::bep_0051::SampleRequest::try_from(request.into_inner())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let dht = self
            .state
            .read()
            .await
            .dht
            .clone()
            .ok_or_else(|| Status::failed_precondition("DHT is disabled"))?;
        query
            .execute(&dht)
            .await
            .map(Response::new)
            .map_err(|e| Status::unavailable(e.to_string()))
    }

    async fn health(
        &self,
        _request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        let state = self.state.read().await;
        let bitmagnet_connected = if let Some(ref bm) = state.bitmagnet {
            bm.ping().await.is_ok()
        } else {
            false
        };

        let database_connected = if let Some(ref db) = state.own_db {
            db.ping().await.is_ok()
        } else {
            false
        };

        Ok(Response::new(HealthResponse {
            status: "ok".to_string(),
            bitmagnet_connected,
            database_connected,
        }))
    }

    type ScanStream = ReceiverStream<Result<ScanProgress, Status>>;

    async fn scan(
        &self,
        request: Request<ScanRequest>,
    ) -> Result<Response<Self::ScanStream>, Status> {
        let req = request.into_inner();
        if req.directories.is_empty() {
            return Err(Status::invalid_argument("at least one directory required"));
        }

        let command_tx = get_command_tx(&self.state).await?;

        let (tracker, events) = self.state.read().await.scans.clone();
        let (resp_tx, resp_rx) = mpsc::channel(64);
        if tracker.try_run(req.directories.join(", "), None).is_err() {
            let _ = resp_tx.try_send(Ok(ScanProgress {
                phase: "error".into(),
                error: "directory scan already running".into(),
                ..Default::default()
            }));
            return Ok(Response::new(ReceiverStream::new(resp_rx)));
        }
        tokio::spawn(async move {
            let result = tracker
                .drive(
                    command_tx,
                    events,
                    move |progress_tx, reply| Command::Scan {
                        paths: req.directories,
                        include_dotfiles: req.include_dotfiles,
                        fast: req.fast,
                        include_paths: true,
                        progress_tx,
                        reply,
                    },
                    |progress| {
                        // A slow reader can miss intermediate counters, never the
                        // reconciliation transition or the terminal paths and errors.
                        if resp_tx.capacity() > 2
                            || matches!(
                                progress,
                                crate::storage::scan::ScanProgress::Reconciling { .. }
                            )
                        {
                            let _ = resp_tx.try_send(Ok(proto_scan_progress(progress)));
                        }
                    },
                )
                .await;

            // Send final message
            let final_msg = match result {
                Ok(r) => ScanProgress {
                    phase: "done".into(),
                    files_found: r.files_found,
                    files_registered: r.files_registered,
                    files_skipped: r.files_skipped,
                    files_total: r.files_found,
                    file_paths: r.file_paths,
                    errors: r.errors,
                    ..Default::default()
                },
                Err(e) => ScanProgress {
                    phase: "error".into(),
                    error: format!("{e:#}"),
                    ..Default::default()
                },
            };
            let _ = resp_tx.send(Ok(final_msg)).await;
        });

        Ok(Response::new(ReceiverStream::new(resp_rx)))
    }

    // --- Pure DB reads (no command channel needed) ---

    async fn status(
        &self,
        _request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let db = get_db(&self.state).await?;

        let managed_files = db
            .count_managed_files()
            .await
            .map_err(|e| Status::internal(format!("count query failed: {e}")))?;
        let tracked_torrents = db
            .count_tracked_torrents()
            .await
            .map_err(|e| Status::internal(format!("count query failed: {e}")))?;

        Ok(Response::new(StatusResponse {
            managed_files,
            tracked_torrents,
        }))
    }

    async fn search(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        let state = self.state.read().await;
        let bm = state
            .bitmagnet
            .as_ref()
            .ok_or_else(|| Status::unavailable("bitmagnet database not connected"))?;

        let req = request.into_inner();
        let file_names: Vec<String> = req.file_names;
        let file_sizes: Vec<i64> = req.file_sizes;
        let min_seeders = req.min_seeders;

        if file_names.is_empty() && file_sizes.is_empty() {
            return Err(Status::invalid_argument(
                "at least one of file_names or file_sizes required",
            ));
        }

        let candidates = bm
            .search_files(&file_names, &file_sizes)
            .await
            .map_err(|e| Status::internal(format!("search failed: {}", e)))?;

        if candidates.is_empty() {
            return Ok(Response::new(SearchResponse { results: vec![] }));
        }

        let info_hashes: Vec<Vec<u8>> = candidates
            .iter()
            .map(|c| c.info_hash.clone())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();

        let seeder_map = bm
            .get_seeders(&info_hashes, min_seeders)
            .await
            .map_err(|e| Status::internal(format!("seeder query failed: {}", e)))?;

        let name_map = bm
            .get_torrent_names(&seeder_map.keys().cloned().collect::<Vec<_>>())
            .await
            .map_err(|e| Status::internal(format!("name query failed: {}", e)))?;

        let results: Vec<SearchResult> = candidates
            .iter()
            .filter_map(|c| {
                let si = seeder_map.get(&c.info_hash)?;
                Some(SearchResult {
                    info_hash: hex::encode(&c.info_hash),
                    torrent_name: name_map
                        .get(&c.info_hash)
                        .cloned()
                        .unwrap_or_else(|| "<unknown>".to_string()),
                    file_path: c.path.clone(),
                    file_size: c.size,
                    seeders: si.seeders,
                })
            })
            .collect();

        Ok(Response::new(SearchResponse { results }))
    }

    async fn find_alternatives(
        &self,
        request: Request<FindAlternativesRequest>,
    ) -> Result<Response<FindAlternativesResponse>, Status> {
        let state = self.state.read().await;
        let bm = state
            .bitmagnet
            .as_ref()
            .ok_or_else(|| Status::unavailable("bitmagnet database not connected"))?;

        let req = request.into_inner();
        let torrent_path = &req.torrent_path;
        let min_seeders = req.min_seeders;
        let min_file_size = req.min_file_size;
        let filters = &req.filters;
        let matches_only = req.matches_only;

        let bytes = tokio::fs::read(torrent_path)
            .await
            .map_err(|e| Status::invalid_argument(format!("failed to read torrent: {e}")))?;
        let torrent = crate::torrent::Metainfo::parse(&bytes)
            .map_err(|e| Status::invalid_argument(format!("invalid torrent: {e}")))?;
        let source_info_hash = torrent.info_hash;
        let info_hash_hex = hex::encode(source_info_hash);
        let file_infos = torrent
            .comparable_files()
            .ok_or_else(|| Status::invalid_argument("invalid file sizes or piece data"))?;
        let mut file_alternatives = Vec::new();

        for file_info in file_infos.into_iter().filter(|file| {
            file.size >= min_file_size
                && (filters.is_empty() || filters.iter().any(|flt| file.path.contains(flt)))
        }) {
            let mut candidates = bm
                .find_size_matches(file_info.size, &source_info_hash)
                .await
                .map_err(|e| Status::internal(format!("size match query failed: {}", e)))?;

            // Only advertise identifiers accepted by the download API.
            candidates.retain(|c| c.info_hash.len() == 20 && c.file_index >= 0);
            if candidates.is_empty() {
                if !matches_only {
                    file_alternatives.push(FileAlternatives {
                        file_path: file_info.path.clone(),
                        file_size: file_info.size,
                        alternatives: vec![],
                    });
                }
                continue;
            }

            // Batch queries per torrent while retaining each equal-size file.
            let mut candidate_info = std::collections::HashMap::new();
            for candidate in candidates {
                candidate_info
                    .entry(candidate.info_hash)
                    .or_insert_with(Vec::new)
                    .push((candidate.file_index, candidate.path));
            }
            let candidate_hashes: Vec<_> = candidate_info.keys().cloned().collect();

            let seeder_map = bm
                .get_seeders(&candidate_hashes, min_seeders)
                .await
                .map_err(|e| Status::internal(format!("seeder query failed: {}", e)))?;

            if seeder_map.is_empty() {
                if !matches_only {
                    file_alternatives.push(FileAlternatives {
                        file_path: file_info.path.clone(),
                        file_size: file_info.size,
                        alternatives: vec![],
                    });
                }
                continue;
            }

            let seeded_hashes: Vec<Vec<u8>> = seeder_map.keys().cloned().collect();
            let name_map = bm
                .get_torrent_names(&seeded_hashes)
                .await
                .map_err(|e| Status::internal(format!("name query failed: {}", e)))?;

            let piece_map = bm
                .get_piece_data(&seeded_hashes)
                .await
                .map_err(|e| Status::internal(format!("piece data query failed: {}", e)))?;

            let hashes_with_pieces: Vec<Vec<u8>> = piece_map.keys().cloned().collect();
            let candidate_files = if !hashes_with_pieces.is_empty() {
                bm.get_torrent_files(&hashes_with_pieces)
                    .await
                    .map_err(|e| Status::internal(format!("file list query failed: {}", e)))?
            } else {
                std::collections::HashMap::new()
            };

            let mut alternatives = Vec::new();
            let mut seeded_entries: Vec<_> = seeder_map.iter().collect();
            seeded_entries.sort_by_key(|(ih, si)| (std::cmp::Reverse(si.seeders), *ih));

            for (ih, si) in seeded_entries {
                let Some(siblings) = candidate_info.get(ih) else {
                    continue;
                };
                let compared = match (piece_map.get(ih), candidate_files.get(ih)) {
                    (Some(pd), Some(files)) => {
                        file_info.compare_candidates(pd.piece_length, &pd.pieces, files)
                    }
                    _ => None,
                };
                let mut matches = compared.unwrap_or_else(|| {
                    siblings
                        .iter()
                        .map(|(index, path)| (*index, path.as_str(), Default::default()))
                        .collect()
                });
                matches.sort_by_key(|(index, _, _)| *index);
                for (index, path, comparison) in matches {
                    let Some(verification) = comparison.verification() else {
                        continue;
                    };
                    alternatives.push(AlternativeMatch {
                        info_hash: hex::encode(ih),
                        torrent_name: name_map
                            .get(ih)
                            .cloned()
                            .unwrap_or_else(|| "<unknown>".to_string()),
                        file_path: path.to_owned(),
                        file_index: Some(index),
                        seeders: si.seeders,
                        verification: verification.to_owned(),
                        matching_pieces: comparison.matching,
                        total_pieces: comparison.compared,
                        mismatching_pieces: comparison.compared - comparison.matching,
                    });
                }
            }

            if !alternatives.is_empty() || !matches_only {
                file_alternatives.push(FileAlternatives {
                    file_path: file_info.path.clone(),
                    file_size: file_info.size,
                    alternatives,
                });
            }
        }

        Ok(Response::new(FindAlternativesResponse {
            source_name: torrent.name.clone(),
            source_info_hash: info_hash_hex,
            files: file_alternatives,
        }))
    }

    // --- Command-based mutations ---

    type AddTorrentStream = ReceiverStream<Result<AddTorrentProgress, Status>>;

    async fn add_torrent(
        &self,
        request: Request<AddTorrentRequest>,
    ) -> Result<Response<Self::AddTorrentStream>, Status> {
        let req = request.into_inner();

        if req.torrent_path.is_empty() {
            return Err(Status::invalid_argument("torrent_path required"));
        }

        let command_tx = get_command_tx(&self.state).await?;

        let (reply_tx, reply_rx) = command_tx.manifest_reply().await;
        let (resp_tx, resp_rx) = mpsc::channel(64);

        tokio::spawn(async move {
            let (progress_tx, mut progress_rx) = mpsc::channel::<AddTorrentProgress>(64);

            // Forward progress updates to the gRPC stream
            let resp_tx2 = resp_tx.clone();
            let fwd = tokio::spawn(async move {
                while let Some(p) = progress_rx.recv().await {
                    if resp_tx2.send(Ok(p)).await.is_err() {
                        break; // client disconnected
                    }
                }
            });

            let data_directory = (!req.data_directory.is_empty()).then_some(req.data_directory);
            let send_result = command_tx
                .send(Command::AddTorrent {
                    torrent_path: req.torrent_path,
                    data_directory,
                    progress_tx,
                    reply: reply_tx,
                })
                .await;

            let result = if let Err(err) = send_result {
                drop(err); // Close progress and release the manifest slot before waiting for fwd.
                Err(anyhow::anyhow!("seeding loop unavailable"))
            } else {
                match reply_rx.await {
                    Ok(r) => r,
                    Err(_) => Err(anyhow::anyhow!("seeding loop dropped reply")),
                }
            };

            // Wait for progress forwarder to drain
            let _ = fwd.await;

            // Send final message
            let final_msg = match result {
                Ok(r) => AddTorrentProgress {
                    phase: "done".into(),
                    pieces_done: r.pieces_total,
                    pieces_have: r.pieces_have,
                    pieces_total: r.pieces_total,
                    info_hash: r.info_hash,
                    name: r.name,
                    state: r.state,
                    ..Default::default()
                },
                Err(e) => AddTorrentProgress {
                    phase: "error".into(),
                    error: format!("{e:#}"),
                    state: "error".into(),
                    ..Default::default()
                },
            };
            let _ = resp_tx.send(Ok(final_msg)).await;
        });

        Ok(Response::new(ReceiverStream::new(resp_rx)))
    }

    /// list_torrents — pure DB read, no command channel needed.
    async fn list_torrents(
        &self,
        _request: Request<ListTorrentsRequest>,
    ) -> Result<Response<ListTorrentsResponse>, Status> {
        let db = get_db(&self.state).await?;

        let rows = db
            .get_all_torrents()
            .await
            .map_err(|e| Status::internal(format!("list failed: {e}")))?;

        let downloads = self.state.read().await.downloads.clone();
        let mut infos = Vec::new();
        for row in rows {
            let (have, staged, total) =
                Downloads::piece_counts(&db, downloads.as_ref(), &row.info_hash)
                    .await
                    .map_err(|e| Status::internal(format!("count pieces failed: {e}")))?;

            infos.push(TorrentInfo {
                info_hash: hex::encode(&row.info_hash),
                name: row.name,
                state: row.state.to_string(),
                pieces_total: total,
                pieces_have: have + staged,
                uploaded: row.uploaded as u64,
                downloaded: row.downloaded as u64,
                last_seeder_seen_at: row.last_seeder_seen_at,
                last_download_at: row.last_download_at,
                last_upload_at: row.last_upload_at,
                peers_connected: row.peer_count as u32,
                tracker_urls: row.tracker_url_tiers.into_iter().flatten().collect(),
            });
        }

        Ok(Response::new(ListTorrentsResponse { torrents: infos }))
    }

    async fn stop_torrent(
        &self,
        request: Request<StopTorrentRequest>,
    ) -> Result<Response<StopTorrentResponse>, Status> {
        let db = get_db(&self.state).await?;
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        let prefix = req.info_hash.to_lowercase();

        // Resolve prefix to full info_hash by querying DB directly
        let all_torrents = db
            .get_all_torrents()
            .await
            .map_err(|e| Status::internal(format!("list failed: {e}")))?;

        let matches: Vec<_> = all_torrents
            .iter()
            .filter(|t| hex::encode(&t.info_hash).starts_with(&prefix))
            .collect();

        let info_hash_hex = match matches.len() {
            0 => {
                return Err(Status::not_found(format!(
                    "no torrent matching prefix '{prefix}'"
                )));
            }
            1 => hex::encode(&matches[0].info_hash),
            n => {
                return Err(Status::invalid_argument(format!(
                    "prefix '{prefix}' is ambiguous, matches {n} torrents — provide more characters"
                )));
            }
        };

        let info_hash_bytes = hex::decode(&info_hash_hex)
            .map_err(|e| Status::internal(format!("invalid info_hash hex: {e}")))?;
        let info_hash: [u8; 20] = info_hash_bytes
            .try_into()
            .map_err(|_| Status::internal("info_hash not 20 bytes"))?;

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(Command::StopTorrent {
                info_hash,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok(()) => Ok(Response::new(StopTorrentResponse {
                success: true,
                message: format!("stopped {info_hash_hex}"),
            })),
            Err(e) => Ok(Response::new(StopTorrentResponse {
                success: false,
                message: format!("{e:#}"),
            })),
        }
    }

    async fn stop_file(
        &self,
        request: Request<StopFileRequest>,
    ) -> Result<Response<StopFileResponse>, Status> {
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        if req.file_path.is_empty() {
            return Err(Status::invalid_argument("file_path required"));
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(Command::StopFile {
                disk_path: req.file_path,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok(stopped) => Ok(Response::new(StopFileResponse {
                stopped_info_hashes: stopped,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(StopFileResponse {
                stopped_info_hashes: vec![],
                error: format!("{e:#}"),
            })),
        }
    }

    async fn resume_file(
        &self,
        request: Request<ResumeFileRequest>,
    ) -> Result<Response<ResumeFileResponse>, Status> {
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        if req.file_path.is_empty() {
            return Err(Status::invalid_argument("file_path required"));
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(Command::ResumeFile {
                disk_path: req.file_path,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok(resumed) => Ok(Response::new(ResumeFileResponse {
                resumed_info_hashes: resumed,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(ResumeFileResponse {
                resumed_info_hashes: vec![],
                error: format!("{e:#}"),
            })),
        }
    }

    async fn remove_file(
        &self,
        request: Request<RemoveFileRequest>,
    ) -> Result<Response<RemoveFileResponse>, Status> {
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        if req.file_path.is_empty() {
            return Err(Status::invalid_argument("file_path required"));
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(Command::RemoveFile {
                disk_path: req.file_path,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok(removed) => Ok(Response::new(RemoveFileResponse {
                removed_info_hashes: removed,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(RemoveFileResponse {
                removed_info_hashes: vec![],
                error: format!("{e:#}"),
            })),
        }
    }

    type ReadRssStream =
        std::pin::Pin<Box<dyn futures::Stream<Item = Result<RssEntry, Status>> + Send>>;
    async fn read_rss(
        &self,
        request: Request<ReadRssRequest>,
    ) -> Result<Response<Self::ReadRssStream>, Status> {
        let state = self.state.read().await;
        let feed = crate::bep::bep_0036::Subscription::from_request(
            request.into_inner(),
            &state.tracker_client,
            state.downloads.clone(),
        )
        .map_err(|_| Status::invalid_argument("invalid RSS request or downloads unavailable"))?;
        Ok(Response::new(Box::pin(feed.updates())))
    }

    async fn distributed_feed(
        &self,
        request: Request<DistributedFeedRequest>,
    ) -> Result<Response<DistributedFeedResponse>, Status> {
        let (downloads, dht) = {
            let state = self.state.read().await;
            (
                state
                    .downloads
                    .clone()
                    .ok_or_else(|| Status::unavailable("downloading not configured"))?,
                state.dht.clone(),
            )
        };
        let resolver = downloads.lock().await.sources();
        let selection = resolver
            .prepare_feed(request.into_inner(), dht.as_ref())
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let mut coordinator = downloads.lock().await;
        let report = selection
            .apply(&mut coordinator)
            .await
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        Ok(Response::new(report))
    }

    async fn download_magnet(
        &self,
        request: Request<DownloadMagnetRequest>,
    ) -> Result<Response<DownloadMagnetResponse>, Status> {
        let dl_coord = self
            .state
            .read()
            .await
            .downloads
            .clone()
            .ok_or_else(|| Status::unavailable("downloading not configured"))?;
        let req = request.into_inner();
        if crate::bep::bep_0046::UpdateSource::recognizes(&req.uri) {
            let source = crate::bep::bep_0046::UpdateSource::try_from(req.uri.as_str())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let download_ids = self
                .torrent_updates()
                .await?
                .once(source, std::path::Path::new(&req.output_directory))
                .await
                .map_err(|_| {
                    Status::failed_precondition("no usable public BEP 46 revision found")
                })?;
            return Ok(Response::new(DownloadMagnetResponse { download_ids }));
        }
        let resolver = dl_coord.lock().await.sources();
        let magnet = resolver
            .select(&req.uri)
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let mut coordinator = dl_coord.lock().await;
        let download_ids = magnet
            .start(
                &mut coordinator,
                std::path::Path::new(&req.output_directory),
            )
            .await
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        Ok(Response::new(DownloadMagnetResponse { download_ids }))
    }

    async fn download_file(
        &self,
        request: Request<DownloadFileRequest>,
    ) -> Result<Response<DownloadFileResponse>, Status> {
        let state = self.state.read().await;
        let dl_coord = state
            .downloads
            .as_ref()
            .ok_or_else(|| Status::unavailable("downloading not configured"))?
            .clone();

        let req = request.into_inner();
        if req.output_path.is_empty() {
            return Err(Status::invalid_argument("output_path required"));
        }
        if req.sources.is_empty() {
            return Err(Status::invalid_argument("at least one source required"));
        }
        if req.file_size <= 0 {
            return Err(Status::invalid_argument("file_size must be positive"));
        }

        drop(state);
        let source_count = req.sources.len() as i32;
        let memberships = req
            .sources
            .into_iter()
            .map(crate::swarm::downloads::SourceMembership::try_from)
            .collect::<anyhow::Result<Vec<_>>>()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let resolver = dl_coord.lock().await.sources();
        let result = async {
            let prepared = resolver.prepare(req.file_size, memberships).await?;
            let mut coordinator = dl_coord.lock().await;
            prepared.start(&mut coordinator, &req.output_path).await
        }
        .await;
        match result {
            Ok(download_id) => Ok(Response::new(DownloadFileResponse {
                download_id,
                state: "downloading".to_string(),
                source_count,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(DownloadFileResponse {
                download_id: 0,
                state: "error".to_string(),
                source_count: 0,
                error: format!("{e:#}"),
            })),
        }
    }

    async fn list_downloads(
        &self,
        _request: Request<ListDownloadsRequest>,
    ) -> Result<Response<ListDownloadsResponse>, Status> {
        let state = self.state.read().await;
        let dl_coord = state
            .downloads
            .as_ref()
            .ok_or_else(|| Status::unavailable("downloading not configured"))?;

        let coord = dl_coord.lock().await;
        let downloads = coord
            .list_downloads()
            .await
            .map_err(|e| Status::internal(format!("list downloads failed: {e}")))?;

        let infos = downloads.into_iter().map(Into::into).collect();

        Ok(Response::new(ListDownloadsResponse { downloads: infos }))
    }

    async fn cancel_download(
        &self,
        request: Request<CancelDownloadRequest>,
    ) -> Result<Response<CancelDownloadResponse>, Status> {
        let state = self.state.read().await;
        let dl_coord = state
            .downloads
            .as_ref()
            .ok_or_else(|| Status::unavailable("downloading not configured"))?
            .clone();

        let req = request.into_inner();
        let mut coord = dl_coord.lock().await;
        match coord.cancel_download(req.download_id).await {
            Ok(was_active) => {
                let msg = if was_active {
                    format!("cancelled download {}", req.download_id)
                } else {
                    format!("download {} is not active", req.download_id)
                };
                Ok(Response::new(CancelDownloadResponse {
                    success: was_active,
                    message: msg,
                }))
            }
            Err(e) => Ok(Response::new(CancelDownloadResponse {
                success: false,
                message: format!("{e:#}"),
            })),
        }
    }

    /// list_files — pure DB read.
    async fn list_files(
        &self,
        _request: Request<ListFilesRequest>,
    ) -> Result<Response<ListFilesResponse>, Status> {
        let db = get_db(&self.state).await?;

        let files = db
            .list_managed_files()
            .await
            .map_err(|e| Status::internal(format!("list files failed: {e}")))?;

        let mut infos = Vec::new();
        for (file, locations) in files {
            let torrent_rows = db
                .get_file_torrent_info(file.id)
                .await
                .map_err(|e| Status::internal(format!("get torrent info failed: {e}")))?;

            let torrents = torrent_rows
                .into_iter()
                .map(|t| FileTorrentInfo {
                    info_hash: hex::encode(&t.info_hash),
                    torrent_name: t.torrent_name,
                    file_index: t.file_index,
                    path_in_torrent: t.path_in_torrent,
                    state: t.state.to_string(),
                })
                .collect();

            infos.push(ManagedFileInfo {
                file_id: file.id,
                size: file.size,
                content_sha256: hex::encode(&file.content_sha256),
                paths: locations.into_iter().map(|l| l.path).collect(),
                torrents,
            });
        }

        Ok(Response::new(ListFilesResponse { files: infos }))
    }

    async fn unregister_file(
        &self,
        request: Request<UnregisterFileRequest>,
    ) -> Result<Response<UnregisterFileResponse>, Status> {
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        let file =
            FileRef::from_request(req.file_id, &req.file_path).map_err(Status::invalid_argument)?;

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(Command::UnregisterFile {
                file,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok((true, label)) => Ok(Response::new(UnregisterFileResponse {
                success: true,
                message: format!("unregistered {label}"),
            })),
            Ok((false, label)) => Ok(Response::new(UnregisterFileResponse {
                success: false,
                message: format!("no registered file for {label}"),
            })),
            Err(e) => Ok(Response::new(UnregisterFileResponse {
                success: false,
                message: format!("{e:#}"),
            })),
        }
    }

    async fn attach_paths(
        &self,
        request: Request<AttachPathsRequest>,
    ) -> Result<Response<AttachPathsResponse>, Status> {
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        if req.info_hash.is_empty() {
            return Err(Status::invalid_argument("info_hash required"));
        }
        if req.paths.is_empty() {
            return Err(Status::invalid_argument("at least one path required"));
        }

        let info_hash_bytes = hex::decode(&req.info_hash)
            .map_err(|e| Status::invalid_argument(format!("invalid info_hash: {e}")))?;
        let info_hash: [u8; 20] = info_hash_bytes
            .try_into()
            .map_err(|_| Status::invalid_argument("info_hash must be 20 bytes"))?;

        let (reply_tx, reply_rx) = command_tx.attachment_reply().await;
        command_tx
            .send(Command::AttachPaths {
                info_hash,
                paths: req.paths,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok(r) => Ok(Response::new(AttachPathsResponse {
                files_resolved: r.files_resolved,
                pieces_have: r.pieces_have,
                pieces_total: r.pieces_total,
                state: r.state,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(AttachPathsResponse {
                files_resolved: 0,
                pieces_have: 0,
                pieces_total: 0,
                state: String::new(),
                error: format!("{e:#}"),
            })),
        }
    }

    async fn fill_file(
        &self,
        request: Request<FillFileRequest>,
    ) -> Result<Response<FillFileResponse>, Status> {
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        if req.target_path.is_empty() {
            return Err(Status::invalid_argument("target_path required"));
        }
        if req.source_info_hash.is_empty() {
            return Err(Status::invalid_argument("source_info_hash required"));
        }

        let info_hash_bytes = hex::decode(&req.source_info_hash)
            .map_err(|e| Status::invalid_argument(format!("invalid source_info_hash: {e}")))?;
        let source_info_hash: [u8; 20] = info_hash_bytes
            .try_into()
            .map_err(|_| Status::invalid_argument("source_info_hash must be 20 bytes"))?;

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(Command::FillFile {
                target_path: req.target_path,
                source_info_hash,
                source_file_index: req.source_file_index,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok(r) => Ok(Response::new(FillFileResponse {
                pieces_checked: r.pieces_checked,
                pieces_filled: r.pieces_filled,
                pieces_already_ok: r.pieces_already_ok,
                pieces_failed: r.pieces_failed,
                file_registered: r.registered.is_some(),
                file_id: r.registered.unwrap_or_default(),
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(FillFileResponse {
                error: format!("{e:#}"),
                ..Default::default()
            })),
        }
    }

    async fn detach_paths(
        &self,
        request: Request<DetachPathsRequest>,
    ) -> Result<Response<DetachPathsResponse>, Status> {
        let command_tx = get_command_tx(&self.state).await?;

        let req = request.into_inner();
        if req.paths.is_empty() {
            return Err(Status::invalid_argument("at least one path required"));
        }

        let info_hash = if req.info_hash.is_empty() {
            None
        } else {
            let info_hash_bytes = hex::decode(&req.info_hash)
                .map_err(|e| Status::invalid_argument(format!("invalid info_hash: {e}")))?;
            let ih: [u8; 20] = info_hash_bytes
                .try_into()
                .map_err(|_| Status::invalid_argument("info_hash must be 20 bytes"))?;
            Some(ih)
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        command_tx
            .send(Command::DetachPaths {
                info_hash,
                paths: req.paths,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("seeding loop unavailable"))?;

        match reply_rx
            .await
            .map_err(|_| Status::internal("seeding loop dropped reply"))?
        {
            Ok(r) => Ok(Response::new(DetachPathsResponse {
                files_detached: r.files_detached,
                pieces_have: r.pieces_have,
                pieces_total: r.pieces_total,
                state: r.state,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(DetachPathsResponse {
                files_detached: 0,
                pieces_have: 0,
                pieces_total: 0,
                state: String::new(),
                error: format!("{e:#}"),
            })),
        }
    }
}
