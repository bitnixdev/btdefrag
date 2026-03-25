use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

use btdefrag_proto::btdefrag::bt_defrag_client::BtDefragClient;
use btdefrag_proto::btdefrag::*;

#[derive(Parser, Debug)]
#[command(name = "btdefrag")]
#[command(about = "Multi-source BitTorrent client CLI")]
struct Cli {
    /// Server address
    #[arg(long, default_value = "http://[::1]:50051", env = "BTDEFRAG_SERVER")]
    server: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Check server health
    Health,

    /// Scan directories for files
    Scan {
        /// Directories to scan
        directories: Vec<String>,
        /// Include dotfiles and dot-directories
        #[arg(long)]
        include_dotfiles: bool,
    },

    /// List registered (managed) files
    Files,

    /// Unregister a managed file (does not delete from disk)
    Unregister {
        /// File ID to unregister
        #[arg(long)]
        id: Option<i64>,
        /// Path to the file to unregister
        #[arg(long)]
        path: Option<String>,
    },

    /// Show status of managed files and torrents
    Status,

    /// Search bitmagnet for files
    Search {
        /// Search by file name (substring match)
        #[arg(long)]
        file_name: Vec<String>,
        /// Search by exact file size in bytes
        #[arg(long)]
        file_size: Vec<i64>,
        /// Minimum seeders to consider
        #[arg(long, default_value = "1")]
        min_seeders: i32,
    },

    /// Find alternative torrents containing the same files
    FindAlternatives {
        /// Path to .torrent file
        #[arg(long, required = true)]
        torrent: String,
        /// Minimum seeders to consider
        #[arg(long, default_value = "1")]
        min_seeders: i32,
        /// Skip files smaller than this
        #[arg(long, default_value = "1048576")]
        min_file_size: i64,
        /// Filter to specific files within the torrent
        #[arg(long)]
        filter: Vec<String>,
        /// Only show files that have at least one alternative
        #[arg(long)]
        matches_only: bool,
    },

    /// Add a torrent for seeding
    Seed {
        /// Path to .torrent file
        torrent: String,
        /// Optional directory hint for data files (primary resolution is content-based)
        #[arg(long)]
        data_dir: Option<String>,
    },

    /// List tracked torrents (hides stopped by default)
    Torrents {
        /// Include stopped torrents
        #[arg(long)]
        all: bool,
    },

    /// Stop seeding a torrent
    StopSeed {
        /// Info hash (hex or prefix) of the torrent to stop
        info_hash: String,
    },

    /// Stop seeding all torrents containing a file
    StopFile {
        /// Absolute path to the file
        file_path: String,
    },

    /// Remove a file — stop seeding and delete all torrent tracking data
    RemoveFile {
        /// Path to the file
        file_path: String,
    },

    /// Attach file/directory paths to a registered torrent
    Attach {
        /// Info hash (hex) of the torrent
        info_hash: String,
        /// File or directory paths to attach
        paths: Vec<String>,
    },

    /// Detach file/directory paths from a torrent (or all torrents if no info hash given)
    Detach {
        /// Info hash (hex) of the torrent (omit to detach from all)
        #[arg(long)]
        info_hash: Option<String>,
        /// File or directory paths to detach
        paths: Vec<String>,
    },

    /// Download a file from one or more torrent sources
    Download {
        /// Output file path
        #[arg(long, required = true)]
        output: String,
        /// File size in bytes
        #[arg(long, required = true)]
        size: i64,
        /// Source in format info_hash:file_index (can be repeated)
        #[arg(long)]
        source: Vec<String>,
        /// Path to .torrent file for each source (same order as --source)
        #[arg(long)]
        torrent: Vec<String>,
    },

    /// List active and completed downloads
    Downloads,

    /// Cancel an active download
    CancelDownload {
        /// Download ID
        download_id: i64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let cli = Cli::parse();

    let mut client = BtDefragClient::connect(cli.server.clone())
        .await
        .context(format!("failed to connect to server at {}", cli.server))?;

    match cli.command {
        Commands::Health => {
            let response = client
                .health(HealthRequest {})
                .await
                .context("health check failed")?;
            let r = response.into_inner();
            println!("Server status: {}", r.status);
            println!("Database connected: {}", r.database_connected);
            println!("Bitmagnet connected: {}", r.bitmagnet_connected);
        }

        Commands::Scan { directories, include_dotfiles } => {
            let response = client
                .scan(ScanRequest { directories, include_dotfiles })
                .await
                .context("scan failed")?;

            let mut stream = response.into_inner();
            let mut last_phase = String::new();

            while let Some(msg) = stream.message().await.context("stream error")? {
                match msg.phase.as_str() {
                    "walking" => {
                        if last_phase != "walking" {
                            eprint!("Scanning directories...");
                        }
                    }
                    "registering" => {
                        if last_phase != "registering" && !last_phase.is_empty() {
                            eprintln!(" done");
                        }
                        if msg.files_total > 0 {
                            let pct = (msg.files_registered + msg.files_skipped) as f64
                                / msg.files_total as f64
                                * 100.0;
                            let short_path = msg.current_path.rsplit('/').next()
                                .unwrap_or(&msg.current_path);
                            eprint!(
                                "\rRegistering files: {}/{} ({:.0}%) {}",
                                msg.files_registered + msg.files_skipped,
                                msg.files_total,
                                pct,
                                short_path,
                            );
                        }
                    }
                    "reconciling" => {
                        if last_phase != "reconciling" {
                            eprintln!(" done");
                            eprint!("Reconciling memberships...");
                        }
                    }
                    "done" => {
                        if !last_phase.is_empty() {
                            eprintln!(" done");
                        }
                        for path in &msg.file_paths {
                            println!("  {}", path);
                        }
                        println!("Files found: {}", msg.files_found);
                        println!("Files registered: {}", msg.files_registered);
                    }
                    "error" => {
                        if !last_phase.is_empty() {
                            eprintln!();
                        }
                        println!("Error: {}", msg.error);
                    }
                    _ => {}
                }
                last_phase = msg.phase;
            }
        }

        Commands::Files => {
            let response = client
                .list_files(ListFilesRequest {})
                .await
                .context("list files failed")?;
            let r = response.into_inner();

            if r.files.is_empty() {
                println!("No registered files.");
                return Ok(());
            }

            for f in &r.files {
                let size_display = format_size(f.size);
                println!("[{}] {} ({})", f.file_id, &f.content_sha256[..16], size_display);
                for path in &f.paths {
                    println!("  path: {}", path);
                }
                for t in &f.torrents {
                    println!(
                        "  torrent: {} {} [{}] file_index:{}",
                        &t.info_hash[..16.min(t.info_hash.len())],
                        t.torrent_name,
                        t.state,
                        t.file_index,
                    );
                }
                if f.torrents.is_empty() {
                    println!("  (no torrents)");
                }
            }
            println!("\n{} file(s)", r.files.len());
        }

        Commands::Unregister { id, path } => {
            let (file_id, file_path) = match (id, path) {
                (Some(id), _) => (id, String::new()),
                (None, Some(p)) => {
                    let resolved = std::fs::canonicalize(&p)
                        .with_context(|| format!("failed to resolve file path: {p}"))?
                        .to_string_lossy()
                        .into_owned();
                    (0, resolved)
                }
                (None, None) => anyhow::bail!("provide --id or --path"),
            };
            let response = client
                .unregister_file(UnregisterFileRequest { file_id, file_path })
                .await
                .context("unregister failed")?;
            let r = response.into_inner();

            if r.success {
                println!("{}", r.message);
            } else {
                println!("Failed: {}", r.message);
            }
        }

        Commands::Status => {
            let response = client
                .status(StatusRequest {})
                .await
                .context("status query failed")?;
            let r = response.into_inner();
            println!("Managed files: {}", r.managed_files);
            println!("Tracked torrents: {}", r.tracked_torrents);
        }

        Commands::Search {
            file_name,
            file_size,
            min_seeders,
        } => {
            let response = client
                .search(SearchRequest {
                    file_names: file_name,
                    file_sizes: file_size,
                    min_seeders,
                })
                .await
                .context("search failed")?;
            let r = response.into_inner();

            if r.results.is_empty() {
                println!("No matching files found.");
                return Ok(());
            }

            // Group by file path + size
            let mut by_file: std::collections::HashMap<(String, i64), Vec<&SearchResult>> =
                std::collections::HashMap::new();
            for result in &r.results {
                by_file
                    .entry((result.file_path.clone(), result.file_size))
                    .or_default()
                    .push(result);
            }

            let mut entries: Vec<_> = by_file.iter().collect();
            entries.sort_by_key(|((path, _), _)| path.clone());

            for ((path, size), matches) in &entries {
                let size_display = format_size(*size);
                println!("--- {} ({}) ---", path, size_display);

                let mut sorted: Vec<_> = matches.iter().collect();
                sorted.sort_by(|a, b| b.seeders.cmp(&a.seeders));

                for m in sorted {
                    println!(
                        "  {}  {:?} — seeders: {}",
                        &m.info_hash[..16.min(m.info_hash.len())],
                        m.torrent_name,
                        m.seeders
                    );
                }
                println!();
            }

            println!("=== {} file(s) with seeded torrents ===", entries.len());
        }

        Commands::FindAlternatives {
            torrent,
            min_seeders,
            min_file_size,
            filter,
            matches_only,
        } => {
            let response = client
                .find_alternatives(FindAlternativesRequest {
                    torrent_path: torrent,
                    min_seeders,
                    min_file_size,
                    filters: filter,
                    matches_only,
                })
                .await
                .context("find-alternatives failed")?;
            let r = response.into_inner();

            println!(
                "=== Source: {} (info_hash: {}) ===",
                r.source_name, r.source_info_hash
            );
            println!();

            let mut files_with_alternatives = 0u32;

            for file in &r.files {
                let size_display = format_size(file.file_size);
                println!("--- {} ({}) ---", file.file_path, size_display);

                if file.alternatives.is_empty() {
                    println!("  (no seeded alternatives found)");
                } else {
                    files_with_alternatives += 1;
                    for alt in &file.alternatives {
                        if alt.verification == "VERIFIED" && alt.total_pieces > 0 {
                            let pct =
                                alt.matching_pieces as f64 / alt.total_pieces as f64 * 100.0;
                            println!(
                                "  [VERIFIED]  {}  {:?} — seeders: {}, pieces: {}/{} ({:.1}%)",
                                &alt.info_hash[..16.min(alt.info_hash.len())],
                                alt.torrent_name,
                                alt.seeders,
                                alt.matching_pieces,
                                alt.total_pieces,
                                pct
                            );
                        } else {
                            println!(
                                "  [SIZE ONLY] {}  {:?} — seeders: {}",
                                &alt.info_hash[..16.min(alt.info_hash.len())],
                                alt.torrent_name,
                                alt.seeders
                            );
                        }
                    }
                }
                println!();
            }

            println!(
                "=== Summary: {}/{} files have seeded alternatives ===",
                files_with_alternatives,
                r.files.len()
            );
        }

        Commands::Seed { torrent, data_dir } => {
            let torrent_path = std::fs::canonicalize(&torrent)
                .with_context(|| format!("failed to resolve torrent path: {torrent}"))?
                .to_string_lossy()
                .into_owned();
            let data_directory = match data_dir {
                Some(dir) => std::fs::canonicalize(&dir)
                    .with_context(|| format!("failed to resolve data directory: {dir}"))?
                    .to_string_lossy()
                    .into_owned(),
                None => String::new(),
            };
            let response = client
                .add_torrent(AddTorrentRequest {
                    torrent_path,
                    data_directory,
                })
                .await
                .context("add torrent failed")?;

            let mut stream = response.into_inner();
            let mut last_phase = String::new();

            while let Some(msg) = stream.message().await.context("stream error")? {
                match msg.phase.as_str() {
                    "parsing" => {
                        if last_phase != "parsing" {
                            eprint!("Parsing torrent...");
                        }
                    }
                    "inserting" => {
                        if last_phase != "inserting" {
                            if !last_phase.is_empty() { eprintln!(" done"); }
                            eprint!("Inserting {} pieces into DB...", msg.pieces_total);
                        }
                    }
                    "verifying" => {
                        if last_phase != "verifying" {
                            if !last_phase.is_empty() { eprintln!(" done"); }
                        }
                        let pct = if msg.pieces_total > 0 {
                            msg.pieces_done as f64 / msg.pieces_total as f64 * 100.0
                        } else {
                            0.0
                        };
                        eprint!(
                            "\rVerifying pieces: {}/{} ({:.1}%)",
                            msg.pieces_done, msg.pieces_total, pct
                        );
                    }
                    "done" => {
                        eprintln!(" done");
                        println!("Torrent: {} ({})", msg.name, msg.info_hash);
                        println!("Pieces: {}/{}", msg.pieces_have, msg.pieces_total);
                        println!("State: {}", msg.state);
                    }
                    "error" => {
                        if !last_phase.is_empty() { eprintln!(); }
                        println!("Error: {}", msg.error);
                    }
                    _ => {}
                }
                last_phase = msg.phase;
            }
        }

        Commands::Torrents { all } => {
            let response = client
                .list_torrents(ListTorrentsRequest {})
                .await
                .context("list torrents failed")?;
            let r = response.into_inner();

            let visible: Vec<_> = r.torrents.iter()
                .filter(|t| all || t.state != "stopped")
                .collect();
            let hidden = r.torrents.len() - visible.len();

            if visible.is_empty() && hidden == 0 {
                println!("No tracked torrents.");
                return Ok(());
            }

            for t in &visible {
                println!(
                    "{} {} [{}] pieces:{}/{} up:{} peers:{}",
                    &t.info_hash[..16.min(t.info_hash.len())],
                    t.name,
                    t.state,
                    t.pieces_have,
                    t.pieces_total,
                    format_size(t.uploaded as i64),
                    t.peers_connected,
                );
            }
            if hidden > 0 {
                println!("\n{} torrent(s), {} stopped (use --all to show)", visible.len(), hidden);
            } else {
                println!("\n{} torrent(s)", visible.len());
            }
        }

        Commands::StopSeed { info_hash } => {
            let response = client
                .stop_torrent(StopTorrentRequest { info_hash })
                .await
                .context("stop torrent failed")?;
            let r = response.into_inner();

            if r.success {
                println!("Stopped: {}", r.message);
            } else {
                println!("Failed: {}", r.message);
            }
        }

        Commands::StopFile { file_path } => {
            let file_path = std::fs::canonicalize(&file_path)
                .with_context(|| format!("failed to resolve file path: {file_path}"))?
                .to_string_lossy()
                .into_owned();
            let response = client
                .stop_file(StopFileRequest { file_path })
                .await
                .context("stop file failed")?;
            let r = response.into_inner();

            if !r.error.is_empty() {
                println!("Error: {}", r.error);
            } else {
                for ih in &r.stopped_info_hashes {
                    println!("Stopped: {}", ih);
                }
                println!("{} torrent(s) stopped", r.stopped_info_hashes.len());
            }
        }

        Commands::RemoveFile { file_path } => {
            let file_path = std::fs::canonicalize(&file_path)
                .with_context(|| format!("failed to resolve file path: {file_path}"))?
                .to_string_lossy()
                .into_owned();
            let response = client
                .remove_file(RemoveFileRequest { file_path })
                .await
                .context("remove file failed")?;
            let r = response.into_inner();

            if !r.error.is_empty() {
                println!("Error: {}", r.error);
            } else {
                for ih in &r.removed_info_hashes {
                    println!("Removed: {}", ih);
                }
                println!("{} torrent(s) removed", r.removed_info_hashes.len());
            }
        }

        Commands::Attach { info_hash, paths } => {
            let resolved_paths: Vec<String> = paths
                .iter()
                .map(|p| {
                    std::fs::canonicalize(p)
                        .with_context(|| format!("failed to resolve path: {p}"))
                        .map(|c| c.to_string_lossy().into_owned())
                })
                .collect::<Result<Vec<_>, _>>()?;

            let response = client
                .attach_paths(AttachPathsRequest {
                    info_hash,
                    paths: resolved_paths,
                })
                .await
                .context("attach paths failed")?;
            let r = response.into_inner();

            if !r.error.is_empty() {
                println!("Error: {}", r.error);
            } else {
                println!(
                    "Attached: {} files resolved, {}/{} pieces, state: {}",
                    r.files_resolved, r.pieces_have, r.pieces_total, r.state
                );
            }
        }

        Commands::Detach { info_hash, paths } => {
            if paths.is_empty() {
                anyhow::bail!("at least one path required");
            }
            let resolved_paths: Vec<String> = paths
                .iter()
                .map(|p| {
                    std::fs::canonicalize(p)
                        .with_context(|| format!("failed to resolve path: {p}"))
                        .map(|c| c.to_string_lossy().into_owned())
                })
                .collect::<Result<Vec<_>, _>>()?;

            let response = client
                .detach_paths(DetachPathsRequest {
                    info_hash: info_hash.unwrap_or_default(),
                    paths: resolved_paths,
                })
                .await
                .context("detach paths failed")?;
            let r = response.into_inner();

            if !r.error.is_empty() {
                println!("Error: {}", r.error);
            } else if r.pieces_total > 0 {
                println!(
                    "Detached: {} files removed, {}/{} pieces remaining, state: {}",
                    r.files_detached, r.pieces_have, r.pieces_total, r.state
                );
            } else {
                println!(
                    "Detached: {} files removed, {}",
                    r.files_detached, r.state
                );
            }
        }

        Commands::Download {
            output,
            size,
            source,
            torrent,
        } => {
            if source.len() != torrent.len() {
                anyhow::bail!(
                    "each --source must have a matching --torrent ({} sources, {} torrents)",
                    source.len(),
                    torrent.len()
                );
            }

            let output_path = std::path::Path::new(&output);
            // Canonicalize parent dir if it exists, otherwise use as-is
            let output_path = if let Some(parent) = output_path.parent() {
                if parent.exists() {
                    let parent = std::fs::canonicalize(parent)
                        .with_context(|| format!("failed to resolve output dir: {}", parent.display()))?;
                    parent
                        .join(output_path.file_name().unwrap())
                        .to_string_lossy()
                        .into_owned()
                } else {
                    output.clone()
                }
            } else {
                output.clone()
            };

            let mut sources = Vec::new();
            for (s, t) in source.iter().zip(torrent.iter()) {
                let parts: Vec<&str> = s.splitn(2, ':').collect();
                if parts.len() != 2 {
                    anyhow::bail!("source must be in format info_hash:file_index, got: {s}");
                }
                let torrent_path = std::fs::canonicalize(t)
                    .with_context(|| format!("failed to resolve torrent path: {t}"))?
                    .to_string_lossy()
                    .into_owned();

                sources.push(DownloadSourceMsg {
                    info_hash: parts[0].to_string(),
                    file_index: parts[1]
                        .parse()
                        .with_context(|| format!("invalid file_index: {}", parts[1]))?,
                    torrent_path,
                });
            }

            let response = client
                .download_file(DownloadFileRequest {
                    file_id: 0,
                    file_size: size,
                    output_path: output_path.clone(),
                    sources,
                })
                .await
                .context("download request failed")?;
            let r = response.into_inner();

            if !r.error.is_empty() {
                println!("Error: {}", r.error);
            } else {
                println!("Download started: id={}", r.download_id);
                println!("Output: {}", output_path);
                println!("Sources: {}", r.source_count);
                println!("State: {}", r.state);
            }
        }

        Commands::Downloads => {
            let response = client
                .list_downloads(ListDownloadsRequest {})
                .await
                .context("list downloads failed")?;
            let r = response.into_inner();

            if r.downloads.is_empty() {
                println!("No downloads.");
                return Ok(());
            }

            for d in &r.downloads {
                let size_display = format_size(d.target_size);
                let dl_display = format_size(d.bytes_downloaded);
                println!(
                    "#{} {} [{}] {}/{} ({:.1}%) sources:{} peers:{}",
                    d.download_id,
                    d.target_path,
                    d.state,
                    dl_display,
                    size_display,
                    d.progress_pct,
                    d.source_count,
                    d.peers_connected,
                );
            }
            println!("\n{} download(s)", r.downloads.len());
        }

        Commands::CancelDownload { download_id } => {
            let response = client
                .cancel_download(CancelDownloadRequest { download_id })
                .await
                .context("cancel download failed")?;
            let r = response.into_inner();

            if r.success {
                println!("Cancelled: {}", r.message);
            } else {
                println!("Failed: {}", r.message);
            }
        }
    }

    Ok(())
}

fn format_size(bytes: i64) -> String {
    let gb = bytes as f64 / (1024.0 * 1024.0 * 1024.0);
    if gb >= 1.0 {
        format!("{:.1} GB", gb)
    } else {
        let mb = bytes as f64 / (1024.0 * 1024.0);
        format!("{:.1} MB", mb)
    }
}
