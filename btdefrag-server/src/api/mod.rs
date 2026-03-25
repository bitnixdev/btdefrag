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

/// Shared server state accessible to all API handlers.
pub struct ServerState {
    pub bitmagnet: Option<BitmagnetDb>,
    pub own_db: Option<OwnDb>,
    pub file_store: Option<FileStore>,
    pub coordinator: Option<Arc<tokio::sync::Mutex<SeedingCoordinator>>>,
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
            .scan_directories(&req.directories)
            .await
            .map_err(|e| Status::internal(format!("scan failed: {}", e)))?;

        Ok(Response::new(ScanResponse {
            files_found: result.files_found,
            files_registered: result.files_registered,
            files_skipped: result.files_skipped,
            errors: result.errors,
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
        if req.data_directory.is_empty() {
            return Err(Status::invalid_argument("data_directory required"));
        }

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
}
