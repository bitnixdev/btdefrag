use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use btdefrag_proto::btdefrag::bt_defrag_server::BtDefrag;
use btdefrag_proto::btdefrag::*;

use crate::db::bitmagnet::BitmagnetDb;
use crate::db::own::OwnDb;
use crate::storage::file_store::FileStore;
use crate::storage::scanner::Scanner;
use crate::swarm::coordinator::SeedingCoordinator;
use crate::swarm::download_coordinator::DownloadCoordinator;

/// Shared server state accessible to all API handlers.
pub struct ServerState {
    pub bitmagnet: Option<BitmagnetDb>,
    pub own_db: Option<OwnDb>,
    pub file_store: Option<FileStore>,
    pub coordinator: Option<Arc<tokio::sync::Mutex<SeedingCoordinator>>>,
    pub download_coordinator: Option<Arc<tokio::sync::Mutex<DownloadCoordinator>>>,
}

pub struct BtDefragService {
    pub state: Arc<tokio::sync::RwLock<ServerState>>,
}

#[tonic::async_trait]
impl BtDefrag for BtDefragService {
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

    async fn scan(
        &self,
        request: Request<ScanRequest>,
    ) -> Result<Response<ScanResponse>, Status> {
        let state = self.state.read().await;
        let file_store = state
            .file_store
            .as_ref()
            .ok_or_else(|| Status::unavailable("btdefrag database not configured"))?;

        let req = request.into_inner();
        if req.directories.is_empty() {
            return Err(Status::invalid_argument("at least one directory required"));
        }

        let scanner = Scanner::new(file_store.clone());
        let result = scanner
            .scan_directories(&req.directories, req.include_dotfiles)
            .await
            .map_err(|e| Status::internal(format!("scan failed: {}", e)))?;

        // Reconcile memberships and check registered torrents after every scan
        if let Some(ref coordinator) = state.coordinator {
            let mut coord = coordinator.lock().await;
            if let Err(e) = coord.reconcile_memberships().await {
                log::warn!("post-scan membership reconciliation failed: {e}");
            }
            if result.files_registered > 0 {
                if let Err(e) = coord.check_inactive_torrents().await {
                    log::warn!("post-scan torrent check failed: {e}");
                }
            }
        }

        Ok(Response::new(ScanResponse {
            files_found: result.files_found,
            files_registered: result.files_registered,
            files_skipped: result.files_skipped,
            errors: result.errors,
            file_paths: result.file_paths,
        }))
    }

    async fn status(
        &self,
        _request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let state = self.state.read().await;
        let (managed_files, tracked_torrents) = if let Some(ref db) = state.own_db {
            let mf = db
                .count_managed_files()
                .await
                .map_err(|e| Status::internal(format!("count query failed: {}", e)))?;
            let tt = db
                .count_tracked_torrents()
                .await
                .map_err(|e| Status::internal(format!("count query failed: {}", e)))?;
            (mf, tt)
        } else {
            (0, 0)
        };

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

        // Parse the torrent file
        let torrent = lava_torrent::torrent::v1::Torrent::read_from_file(torrent_path)
            .map_err(|e| Status::invalid_argument(format!("failed to read torrent: {}", e)))?;

        let info_hash_hex = torrent.info_hash();
        let source_info_hash = hex::decode(&info_hash_hex)
            .map_err(|e| Status::internal(format!("invalid info_hash: {}", e)))?;

        let file_infos = crate::torrent::metadata::compute_file_piece_info(&torrent);

        let file_infos: Vec<_> = file_infos
            .iter()
            .filter(|f| {
                if !filters.is_empty() {
                    filters.iter().any(|flt| f.path.contains(flt))
                } else {
                    true
                }
            })
            .filter(|f| f.size >= min_file_size)
            .collect();

        let mut file_alternatives = Vec::new();

        for file_info in &file_infos {
            let candidates = bm
                .find_size_matches(file_info.size, &source_info_hash)
                .await
                .map_err(|e| Status::internal(format!("size match query failed: {}", e)))?;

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

            let candidate_info: std::collections::HashMap<Vec<u8>, (String, i32)> = candidates
                .iter()
                .map(|c| (c.info_hash.clone(), (c.path.clone(), c.file_index)))
                .collect();
            let candidate_hashes: Vec<Vec<u8>> = candidate_info.keys().cloned().collect();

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
            seeded_entries.sort_by(|a, b| b.1.seeders.cmp(&a.1.seeders));

            for (ih, si) in &seeded_entries {
                let ih_hex = hex::encode(ih);
                let name = name_map
                    .get(*ih)
                    .cloned()
                    .unwrap_or_else(|| "<unknown>".to_string());

                let (cand_path, _) = match candidate_info.get(*ih) {
                    Some(v) => v,
                    None => continue,
                };

                let (verification, matching_pieces, total_pieces) =
                    if let Some(pd) = piece_map.get(*ih) {
                        if pd.piece_length == file_info.piece_length {
                            if let Some(cand_files) = candidate_files.get(*ih) {
                                if let Some(cand_info) =
                                    crate::torrent::metadata::compute_candidate_piece_info(
                                        pd.piece_length,
                                        &pd.pieces,
                                        cand_files,
                                        cand_path,
                                        file_info.size,
                                    )
                                {
                                    let src = &file_info.interior_piece_hashes;
                                    let cand = &cand_info.interior_piece_hashes;
                                    let comparable = src.len().min(cand.len());
                                    if comparable == 0 {
                                        ("SIZE ONLY".to_string(), 0u32, 0u32)
                                    } else {
                                        let matching = src
                                            .iter()
                                            .zip(cand.iter())
                                            .filter(|(a, b)| a == b)
                                            .count();
                                        ("VERIFIED".to_string(), matching as u32, comparable as u32)
                                    }
                                } else {
                                    ("SIZE ONLY".to_string(), 0, 0)
                                }
                            } else {
                                ("SIZE ONLY".to_string(), 0, 0)
                            }
                        } else {
                            ("SIZE ONLY".to_string(), 0, 0)
                        }
                    } else {
                        ("SIZE ONLY".to_string(), 0, 0)
                    };

                alternatives.push(AlternativeMatch {
                    info_hash: ih_hex,
                    torrent_name: name,
                    seeders: si.seeders,
                    verification,
                    matching_pieces,
                    total_pieces,
                });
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

    type AddTorrentStream = ReceiverStream<Result<AddTorrentProgress, Status>>;

    async fn add_torrent(
        &self,
        request: Request<AddTorrentRequest>,
    ) -> Result<Response<Self::AddTorrentStream>, Status> {
        let state = self.state.clone();
        let req = request.into_inner();

        if req.torrent_path.is_empty() {
            return Err(Status::invalid_argument("torrent_path required"));
        }
        // data_directory is optional — primary file resolution is content-based via managed_files

        let coordinator = {
            let s = state.read().await;
            s.coordinator
                .as_ref()
                .ok_or_else(|| Status::unavailable("seeding not configured (requires --db and --bt-listen)"))?
                .clone()
        };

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

            let mut coord = coordinator.lock().await;
            let result = coord
                .add_torrent(&req.torrent_path, &req.data_directory, progress_tx)
                .await;

            // Wait for progress forwarder to drain
            drop(coord);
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

    async fn list_torrents(
        &self,
        _request: Request<ListTorrentsRequest>,
    ) -> Result<Response<ListTorrentsResponse>, Status> {
        let state = self.state.read().await;
        let coordinator = state
            .coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("seeding not configured"))?;

        let coord = coordinator.lock().await;
        let torrents = coord
            .list_torrents()
            .await
            .map_err(|e| Status::internal(format!("list failed: {e}")))?;

        let infos = torrents
            .into_iter()
            .map(|t| TorrentInfo {
                info_hash: t.info_hash,
                name: t.name,
                state: t.state,
                pieces_total: t.pieces_total,
                pieces_have: t.pieces_have,
                uploaded: t.uploaded,
                peers_connected: t.peers_connected,
                tracker_urls: t.tracker_urls,
            })
            .collect();

        Ok(Response::new(ListTorrentsResponse { torrents: infos }))
    }

    async fn stop_torrent(
        &self,
        request: Request<StopTorrentRequest>,
    ) -> Result<Response<StopTorrentResponse>, Status> {
        let state = self.state.read().await;
        let coordinator = state
            .coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("seeding not configured"))?;

        let req = request.into_inner();
        let prefix = req.info_hash.to_lowercase();

        // Resolve prefix to full info_hash by searching tracked torrents
        let coord = coordinator.lock().await;
        let torrents = coord
            .list_torrents()
            .await
            .map_err(|e| Status::internal(format!("list failed: {e}")))?;

        let matches: Vec<_> = torrents
            .iter()
            .filter(|t| t.info_hash.starts_with(&prefix))
            .collect();

        let info_hash_hex = match matches.len() {
            0 => return Err(Status::not_found(format!("no torrent matching prefix '{prefix}'"))),
            1 => matches[0].info_hash.clone(),
            n => return Err(Status::invalid_argument(
                format!("prefix '{prefix}' is ambiguous, matches {n} torrents — provide more characters"),
            )),
        };
        drop(torrents);
        drop(coord);

        let info_hash_bytes = hex::decode(&info_hash_hex)
            .map_err(|e| Status::internal(format!("invalid info_hash hex: {e}")))?;
        let info_hash: [u8; 20] = info_hash_bytes
            .try_into()
            .map_err(|_| Status::internal("info_hash not 20 bytes"))?;

        let mut coord = coordinator.lock().await;
        match coord.stop_torrent(&info_hash).await {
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
        let state = self.state.read().await;
        let coordinator = state
            .coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("seeding not configured"))?;

        let req = request.into_inner();
        if req.file_path.is_empty() {
            return Err(Status::invalid_argument("file_path required"));
        }

        let mut coord = coordinator.lock().await;
        match coord.stop_file(&req.file_path).await {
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

    async fn remove_file(
        &self,
        request: Request<RemoveFileRequest>,
    ) -> Result<Response<RemoveFileResponse>, Status> {
        let state = self.state.read().await;
        let coordinator = state
            .coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("seeding not configured"))?;

        let req = request.into_inner();
        if req.file_path.is_empty() {
            return Err(Status::invalid_argument("file_path required"));
        }

        let mut coord = coordinator.lock().await;
        match coord.remove_file(&req.file_path).await {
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

    async fn download_file(
        &self,
        request: Request<DownloadFileRequest>,
    ) -> Result<Response<DownloadFileResponse>, Status> {
        let state = self.state.read().await;
        let dl_coord = state
            .download_coordinator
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

        let memberships: Vec<crate::swarm::download_coordinator::SourceMembership> = req
            .sources
            .iter()
            .map(|s| {
                let info_hash_bytes = hex::decode(&s.info_hash)
                    .map_err(|e| Status::invalid_argument(format!("invalid info_hash: {e}")))?;
                let info_hash: [u8; 20] = info_hash_bytes
                    .try_into()
                    .map_err(|_| Status::invalid_argument("info_hash must be 20 bytes"))?;
                Ok(crate::swarm::download_coordinator::SourceMembership {
                    info_hash,
                    file_index: s.file_index,
                    torrent_path: s.torrent_path.clone(),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;

        let mut coord = dl_coord.lock().await;
        match coord
            .start_download(&req.output_path, req.file_size, memberships)
            .await
        {
            Ok(download_id) => Ok(Response::new(DownloadFileResponse {
                download_id,
                state: "downloading".to_string(),
                source_count: req.sources.len() as i32,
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
            .download_coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("downloading not configured"))?;

        let coord = dl_coord.lock().await;
        let downloads = coord
            .list_downloads()
            .await
            .map_err(|e| Status::internal(format!("list downloads failed: {e}")))?;

        let infos = downloads
            .into_iter()
            .map(|d| {
                let progress_pct = if d.target_size > 0 {
                    d.bytes_verified as f64 / d.target_size as f64 * 100.0
                } else {
                    0.0
                };
                DownloadInfo {
                    download_id: d.download_id,
                    target_path: d.target_path,
                    target_size: d.target_size,
                    state: d.state,
                    bytes_downloaded: d.bytes_downloaded,
                    bytes_verified: d.bytes_verified,
                    progress_pct,
                    source_count: d.source_count,
                    peers_connected: d.peers_connected,
                }
            })
            .collect();

        Ok(Response::new(ListDownloadsResponse { downloads: infos }))
    }

    async fn cancel_download(
        &self,
        request: Request<CancelDownloadRequest>,
    ) -> Result<Response<CancelDownloadResponse>, Status> {
        let state = self.state.read().await;
        let dl_coord = state
            .download_coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("downloading not configured"))?
            .clone();

        let req = request.into_inner();
        let mut coord = dl_coord.lock().await;
        match coord.cancel_download(req.download_id).await {
            Ok(was_active) => {
                let msg = if was_active {
                    format!("cancelled active download {}", req.download_id)
                } else {
                    format!("marked download {} as cancelled", req.download_id)
                };
                Ok(Response::new(CancelDownloadResponse {
                    success: true,
                    message: msg,
                }))
            }
            Err(e) => Ok(Response::new(CancelDownloadResponse {
                success: false,
                message: format!("{e:#}"),
            })),
        }
    }

    async fn list_files(
        &self,
        _request: Request<ListFilesRequest>,
    ) -> Result<Response<ListFilesResponse>, Status> {
        let state = self.state.read().await;
        let db = state
            .own_db
            .as_ref()
            .ok_or_else(|| Status::unavailable("btdefrag database not configured"))?;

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
                    state: t.state,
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
        let state = self.state.read().await;
        let db = state
            .own_db
            .as_ref()
            .ok_or_else(|| Status::unavailable("btdefrag database not configured"))?;

        let req = request.into_inner();

        let result = if req.file_id != 0 {
            db.unregister_file_by_id(req.file_id)
                .await
                .map(|ok| (ok, format!("file_id={}", req.file_id)))
        } else if !req.file_path.is_empty() {
            db.unregister_file_by_path(&req.file_path)
                .await
                .map(|ok| (ok, req.file_path.clone()))
        } else {
            return Err(Status::invalid_argument("file_id or file_path required"));
        };

        match result {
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
        let state = self.state.read().await;
        let coordinator = state
            .coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("seeding not configured"))?
            .clone();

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

        let mut coord = coordinator.lock().await;
        match coord.attach_paths(&info_hash, &req.paths).await {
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

    async fn detach_paths(
        &self,
        request: Request<DetachPathsRequest>,
    ) -> Result<Response<DetachPathsResponse>, Status> {
        let state = self.state.read().await;
        let coordinator = state
            .coordinator
            .as_ref()
            .ok_or_else(|| Status::unavailable("seeding not configured"))?
            .clone();

        let req = request.into_inner();
        if req.paths.is_empty() {
            return Err(Status::invalid_argument("at least one path required"));
        }

        let mut coord = coordinator.lock().await;

        if req.info_hash.is_empty() {
            // Detach from all torrents containing these paths
            let state_inner = self.state.read().await;
            let db = state_inner
                .own_db
                .as_ref()
                .ok_or_else(|| Status::unavailable("database not configured"))?;

            // Find all file_locations paths matching the input
            let matching_paths = db
                .find_file_paths_matching(&req.paths)
                .await
                .map_err(|e| Status::internal(format!("path lookup failed: {e}")))?;

            // Find torrents via memberships (file_locations → managed_files → torrent_memberships)
            let all_info_hashes_vec = db
                .find_torrents_by_file_paths(&matching_paths)
                .await
                .map_err(|e| Status::internal(format!("torrent lookup failed: {e}")))?;
            let all_info_hashes: std::collections::HashSet<Vec<u8>> =
                all_info_hashes_vec.into_iter().collect();

            let mut total_detached = 0u32;
            for ih_vec in &all_info_hashes {
                let info_hash: [u8; 20] = match ih_vec.clone().try_into() {
                    Ok(h) => h,
                    Err(_) => continue,
                };
                match coord.detach_paths(&info_hash, &req.paths).await {
                    Ok(r) => total_detached += r.files_detached,
                    Err(e) => log::warn!("detach from {} failed: {e}", hex::encode(&info_hash)),
                }
            }

            Ok(Response::new(DetachPathsResponse {
                files_detached: total_detached,
                pieces_have: 0,
                pieces_total: 0,
                state: format!("detached from {} torrent(s)", all_info_hashes.len()),
                error: String::new(),
            }))
        } else {
            let info_hash_bytes = hex::decode(&req.info_hash)
                .map_err(|e| Status::invalid_argument(format!("invalid info_hash: {e}")))?;
            let info_hash: [u8; 20] = info_hash_bytes
                .try_into()
                .map_err(|_| Status::invalid_argument("info_hash must be 20 bytes"))?;

            match coord.detach_paths(&info_hash, &req.paths).await {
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
}
