use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
mod updates;

use btdefrag_proto::btdefrag::bt_defrag_client::BtDefragClient;
use btdefrag_proto::btdefrag::*;

mod feed;
mod scrape;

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
    /// Inspect or retrieve a distributed torrent feed.
    /// Resolving a magnet source can contact peers and trackers even without --output.
    Feed(feed::Feed),

    /// Follow a signed BEP 46 torrent source and download selected revisions until stopped.
    /// Metadata discovery may reveal a requested hash before its private flag is known.
    FollowUpdate(updates::Following),

    /// Sign and publish a BEP 46 torrent update and keep it available until stopped
    PublishUpdate(updates::Publication),

    /// Request a single BEP 51 sample from a public DHT node
    DhtSample {
        /// Numeric address including UDP port
        node: std::net::SocketAddr,
        /// Routing target as 40 hexadecimal digits, random by default
        target: Option<String>,
    },

    /// Check server health
    Health,

    /// Query a registered public torrent's trackers, then estimate via DHT on a miss
    DhtScrape {
        /// Full v1 or v2 hash (40 or 64 hex digits)
        info_hash: String,
    },

    /// Query tracker statistics without joining the listed swarms
    Scrape {
        /// HTTP(S) announce URL or UDP tracker URL
        tracker_url: String,
        /// 40 or 64 hex digits per hash
        #[arg(required = true)]
        info_hashes: Vec<String>,
    },

    /// Scan directories for files
    Scan {
        /// Directories to scan
        #[arg(required = true)]
        directories: Vec<String>,
        /// Include dotfiles and dot-directories
        #[arg(long)]
        include_dotfiles: bool,
        /// Check known bindings and sample exact-size copies. May miss partial files.
        #[arg(long)]
        fast: bool,
    },

    /// List registered (managed) files
    Files,

    /// Unregister a managed file (does not delete from disk)
    #[command(group(clap::ArgGroup::new("selector").args(["id", "path"]).required(true)))]
    Unregister {
        /// File ID to unregister
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        id: Option<i64>,
        /// Path to the file to unregister
        #[arg(long)]
        path: Option<String>,
    },

    /// Show status of managed files and torrents
    Status,

    /// Search bitmagnet for files
    #[command(group(clap::ArgGroup::new("query").args(["file_name", "file_size"]).required(true).multiple(true)))]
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

    /// Pause sharing a managed file across all torrents until resumed
    StopFile {
        /// Path to the file
        file_path: String,
    },

    /// Resume sharing a previously paused managed file
    ResumeFile {
        /// Path to the file
        file_path: String,
    },

    /// Detach and forget a managed file from the catalog (keeps surviving torrents)
    RemoveFile {
        /// Path to the file
        file_path: String,
    },

    /// Attach file/directory paths to a registered torrent
    Attach {
        /// Info hash (hex) of the torrent
        info_hash: String,
        /// File or directory paths to attach
        #[arg(required = true)]
        paths: Vec<String>,
    },

    /// Detach file/directory paths from a torrent (or all torrents if no info hash given)
    Detach {
        /// Info hash (hex) of the torrent (omit to detach from all)
        #[arg(long)]
        info_hash: Option<String>,
        /// File or directory paths to detach
        #[arg(required = true)]
        paths: Vec<String>,
    },

    /// Preview a torrent RSS feed. Item links are followed only with --output.
    /// Magnet metadata discovery may reveal a requested hash before its private flag is known.
    Rss {
        /// Public HTTP(S) feed URL
        url: String,
        /// Trust this feed's links and trackers. Add public downloads under this directory.
        #[arg(long)]
        output: Option<String>,
        /// Refresh until disconnected, respecting BEP 36 ttl in seconds
        #[arg(long)]
        watch: bool,
        /// Only consider the ID printed by a previous preview
        #[arg(long)]
        only: Option<String>,
    },

    /// Fetch magnet metadata and add the selected files (BEP 53 so= ranges).
    /// Metadata discovery may reveal the requested hash before its private flag is known.
    Magnet {
        uri: String,
        /// Existing directory. Each output is named INDEX-BASENAME.
        #[arg(long)]
        output: String,
    },

    /// Download distinct versions separately, sharing verified pieces
    Download {
        /// Output for the first source. Other versions append .<full_info_hash> to the entire filename
        #[arg(long, required = true)]
        output: String,
        /// File size in bytes
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        size: i64,
        /// INFO_HASH:FILE_INDEX (40 or 64 hex digits, zero-based index). Repeat for same-size sources
        #[arg(long, required = true, value_parser = parse_source)]
        source: Vec<(String, i32)>,
        /// A .torrent path or magnet URI for each source (same order as --source)
        #[arg(long, required = true)]
        torrent: Vec<String>,
    },

    /// List active and completed downloads
    Downloads,

    /// Cancel an active download
    CancelDownload {
        /// Download ID
        #[arg(value_parser = clap::value_parser!(i64).range(1..))]
        download_id: i64,
    },
}

fn additional_outputs(download: &DownloadInfo) -> impl Iterator<Item = &str> {
    let mut seen = std::collections::HashSet::from([download.target_path.as_str()]);
    download
        .output_paths
        .iter()
        .map(String::as_str)
        .filter(move |path| seen.insert(*path))
}

fn format_alternative(alt: &AlternativeMatch) -> String {
    let source = match alt.file_index {
        Some(index) => format!("--source {}:{index}", alt.info_hash),
        None => alt.info_hash.clone(),
    };
    let mut label = format!(
        "[{}] {}  {:?} — seeders: {}",
        alt.verification, source, alt.torrent_name, alt.seeders
    );
    if alt.total_pieces > 0 {
        let pct = alt.matching_pieces as f64 / alt.total_pieces as f64 * 100.0;
        let mismatches = alt.total_pieces.saturating_sub(alt.matching_pieces);
        label.push_str(&format!(
            ", matched: {}/{} ({pct:.1}%), mismatches: {mismatches}",
            alt.matching_pieces, alt.total_pieces
        ));
    }
    label
}

fn parse_source(value: &str) -> Result<(String, i32)> {
    let (hash, index) = value
        .split_once(':')
        .context("expected info_hash:file_index")?;
    ensure!(
        matches!(hash.len(), 40 | 64) && hash.bytes().all(|b| b.is_ascii_hexdigit()),
        "expected a 40 or 64 digit hexadecimal info hash"
    );
    let index: i32 = index.parse().context("invalid file index")?;
    ensure!(index >= 0, "file index must be nonnegative");
    Ok((hash.to_owned(), index))
}

/// Keep reporting every item even after one download fails.
#[derive(Default)]
enum RssReport {
    #[default]
    Empty,
    Received,
    Failed,
}

impl RssReport {
    fn include(self, entry: &RssEntry) -> Self {
        if entry.failed || matches!(self, Self::Failed) {
            Self::Failed
        } else {
            Self::Received
        }
    }

    fn finish(self, requested_id: bool) -> Result<()> {
        match self {
            Self::Empty if requested_id => bail!("requested RSS entry was not found"),
            Self::Failed => bail!("one or more RSS downloads could not be scheduled"),
            _ => Ok(()),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let cli = Cli::parse();
    if let Commands::Download {
        source, torrent, ..
    } = &cli.command
    {
        ensure!(
            source.len() == torrent.len(),
            "each --source must have a matching --torrent ({} sources, {} torrents)",
            source.len(),
            torrent.len()
        );
    }

    let mut client = BtDefragClient::connect(cli.server.clone())
        .await
        .context(format!("failed to connect to server at {}", cli.server))?;

    match cli.command {
        Commands::Feed(feed) => feed.read(&mut client).await?,
        Commands::DhtScrape { info_hash } => {
            let reply = client
                .dht_scrape(DhtScrapeRequest { info_hash })
                .await?
                .into_inner();
            println!("{}", scrape::SwarmTable::try_from(reply)?);
        }
        Commands::Scrape {
            tracker_url,
            info_hashes,
        } => {
            let reply = client
                .scrape(ScrapeRequest {
                    tracker_url,
                    info_hashes,
                })
                .await?
                .into_inner();
            println!("{}", scrape::TrackerTable::from(reply));
        }
        Commands::DhtSample { node, target } => {
            let page = client
                .dht_sample(DhtSampleRequest {
                    node_addr: node.to_string(),
                    target,
                })
                .await?
                .into_inner();
            println!(
                "NODE\t{}\tKEYS\t{}\tINTERVAL_SECONDS\t{}",
                page.node_id, page.num, page.interval
            );
            for hash in page.samples {
                println!("INFO_HASH\t{hash}");
            }
            for contact in page.contacts {
                println!("CONTACT\t{}\t{}", contact.node_id, contact.node_addr);
            }
        }
        Commands::Health => {
            let response = client
                .health(HealthRequest {})
                .await
                .context("health check failed")?;
            let r = response.into_inner();
            println!("Server status: {}", r.status);
            println!("Database connected: {}", r.database_connected);
            println!("Bitmagnet connected: {}", r.bitmagnet_connected);
            ensure!(r.database_connected, "server database unavailable");
        }

        Commands::Scan {
            directories,
            include_dotfiles,
            fast,
        } => {
            let response = client
                .scan(ScanRequest {
                    directories,
                    include_dotfiles,
                    fast,
                })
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
                            let short_path = msg
                                .current_path
                                .rsplit('/')
                                .next()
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
                        if !msg.errors.is_empty() {
                            bail!(
                                "scan completed with {} errors:\n{}",
                                msg.errors.len(),
                                msg.errors.join("\n")
                            );
                        }
                    }
                    "error" => {
                        if !last_phase.is_empty() {
                            eprintln!();
                        }
                        bail!("{}", msg.error);
                    }
                    _ => {}
                }
                last_phase = msg.phase;
            }
            ensure!(
                last_phase == "done",
                "progress stream ended without a result"
            );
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
                println!(
                    "[{}] {} ({})",
                    f.file_id,
                    &f.content_sha256[..16],
                    size_display
                );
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

            ensure!(r.success, "{}", r.message);
            println!("{}", r.message);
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
                        println!("  {}", format_alternative(alt));
                        if !alt.file_path.is_empty() {
                            println!("    {}", alt.file_path);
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
                            if !last_phase.is_empty() {
                                eprintln!(" done");
                            }
                            eprint!("Inserting {} pieces into DB...", msg.pieces_total);
                        }
                    }
                    "verifying" => {
                        if last_phase != "verifying" && !last_phase.is_empty() {
                            eprintln!(" done");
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
                        if !last_phase.is_empty() {
                            eprintln!();
                        }
                        bail!("{}", msg.error);
                    }
                    _ => {}
                }
                last_phase = msg.phase;
            }
            ensure!(
                last_phase == "done",
                "progress stream ended without a result"
            );
        }

        Commands::Torrents { all } => {
            let response = client
                .list_torrents(ListTorrentsRequest {})
                .await
                .context("list torrents failed")?;
            let r = response.into_inner();

            let visible: Vec<_> = r
                .torrents
                .iter()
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
                println!(
                    "\n{} torrent(s), {} stopped (use --all to show)",
                    visible.len(),
                    hidden
                );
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

            ensure!(r.success, "{}", r.message);
            println!("Stopped: {}", r.message);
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

            ensure!(r.error.is_empty(), "{}", r.error);
            for ih in &r.stopped_info_hashes {
                println!("Stopped: {}", ih);
            }
            println!("{} torrent(s) stopped", r.stopped_info_hashes.len());
        }

        Commands::ResumeFile { file_path } => {
            let file_path = std::fs::canonicalize(&file_path)
                .with_context(|| format!("failed to resolve file path: {file_path}"))?
                .to_string_lossy()
                .into_owned();
            let response = client
                .resume_file(ResumeFileRequest { file_path })
                .await
                .context("resume file failed")?;
            let r = response.into_inner();

            ensure!(r.error.is_empty(), "{}", r.error);
            for ih in &r.resumed_info_hashes {
                println!("Resumed: {}", ih);
            }
            println!("{} torrent(s) resumed", r.resumed_info_hashes.len());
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

            ensure!(r.error.is_empty(), "{}", r.error);
            for ih in &r.removed_info_hashes {
                println!("Stopped: {}", ih);
            }
            println!("{} torrent(s) stopped", r.removed_info_hashes.len());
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

            ensure!(r.error.is_empty(), "{}", r.error);
            println!(
                "Attached: {} files resolved, {}/{} pieces, state: {}",
                r.files_resolved, r.pieces_have, r.pieces_total, r.state
            );
        }

        Commands::Detach { info_hash, paths } => {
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
                bail!("{}", r.error);
            } else if r.pieces_total > 0 {
                println!(
                    "Detached: {} files removed, {}/{} pieces remaining, state: {}",
                    r.files_detached, r.pieces_have, r.pieces_total, r.state
                );
            } else {
                println!("Detached: {} files removed, {}", r.files_detached, r.state);
            }
        }

        Commands::Rss {
            url,
            output,
            watch,
            only,
        } => {
            let output_directory = output
                .map(|path| -> Result<String> {
                    let dir = std::fs::canonicalize(path).context("RSS output directory")?;
                    ensure!(dir.is_dir(), "expected a directory for --output");
                    dir.into_os_string()
                        .into_string()
                        .map_err(|_| anyhow::anyhow!("invalid output path"))
                })
                .transpose()?;
            let requested_id = only.is_some();
            let mut report = RssReport::default();
            let mut entries = client
                .read_rss(ReadRssRequest {
                    url,
                    output_directory,
                    watch,
                    only,
                })
                .await?
                .into_inner();
            while let Some(entry) = entries.message().await? {
                report = report.include(&entry);
                println!(
                    "{} {:?} {:?}  refresh={}s",
                    entry.id, entry.title, entry.description, entry.refresh_seconds
                );
                if let Some(bytes) = entry.torrent_bytes {
                    println!("  metainfo bytes={bytes}");
                }
                if let Some(bytes) = entry.content_bytes {
                    println!("  content bytes={bytes}");
                }
                for id in entry.download_ids {
                    println!("  download id={id}");
                }
                if entry.failed {
                    eprintln!("  download unavailable, private or invalid");
                }
            }
            if !watch {
                report.finish(requested_id)?;
            }
        }
        Commands::FollowUpdate(command) => {
            let stream = client
                .follow_update(FollowUpdateRequest::try_from(command)?)
                .await?;
            updates::Notices::from(stream.into_inner()).print().await?;
        }
        Commands::PublishUpdate(command) => {
            let stream = client
                .publish_update(PublishUpdateRequest::try_from(command)?)
                .await?;
            updates::Notices::from(stream.into_inner()).print().await?;
        }
        Commands::Magnet { uri, output } => {
            let directory = std::fs::canonicalize(output).context("magnet output directory")?;
            ensure!(directory.is_dir(), "expected a directory for --output");
            let reply = client
                .download_magnet(DownloadMagnetRequest {
                    uri,
                    output_directory: directory
                        .to_str()
                        .context("invalid output path")?
                        .to_owned(),
                })
                .await?
                .into_inner();
            for id in reply.download_ids {
                println!("Download started: id={id}");
            }
        }
        Commands::Download {
            output,
            size,
            source,
            torrent,
        } => {
            let output_path = std::path::Path::new(&output);
            let name = output_path
                .file_name()
                .context("--output must include a file name")?;
            // Canonicalize parent dir if it exists, otherwise use as-is
            let output_path = if let Some(parent) = output_path.parent() {
                if parent.exists() {
                    let parent = std::fs::canonicalize(parent).with_context(|| {
                        format!("failed to resolve output dir: {}", parent.display())
                    })?;
                    parent.join(name).to_string_lossy().into_owned()
                } else {
                    output.clone()
                }
            } else {
                output.clone()
            };

            ensure!(
                source.len() == torrent.len(),
                "one --torrent required for each --source"
            );
            let mut sources = Vec::new();
            for ((info_hash, file_index), t) in source.into_iter().zip(torrent.iter()) {
                use btdefrag_proto::TorrentReference;
                let torrent_path = match TorrentReference::from(t.as_str()) {
                    TorrentReference::Magnet(uri) => uri.to_owned(),
                    TorrentReference::File(file) => std::fs::canonicalize(file)
                        .with_context(|| format!("failed to resolve torrent path: {file}"))?
                        .to_string_lossy()
                        .into_owned(),
                };

                sources.push(DownloadSourceMsg {
                    info_hash,
                    file_index,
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

            ensure!(r.error.is_empty(), "{}", r.error);
            println!("Download started: id={}", r.download_id);
            println!("Primary output: {}", output_path);
            println!("Sources: {}", r.source_count);
            println!("State: {}", r.state);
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
                let dl_display = format_size(d.bytes_verified);
                println!(
                    "#{} {} [{}] verified across sources: {}/{} ({:.1}%) sources:{} peers:{}",
                    d.download_id,
                    d.target_path,
                    d.state,
                    dl_display,
                    size_display,
                    d.progress_pct,
                    d.source_count,
                    d.peers_connected,
                );
                for path in additional_outputs(d) {
                    println!("    Version: {path}");
                }
            }
            println!("\n{} download(s)", r.downloads.len());
        }

        Commands::CancelDownload { download_id } => {
            let response = client
                .cancel_download(CancelDownloadRequest { download_id })
                .await
                .context("cancel download failed")?;
            let r = response.into_inner();

            ensure!(r.success, "{}", r.message);
            println!("Cancelled: {}", r.message);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dht_scrape_requires_one_registered_topic() {
        let hash = "01".repeat(20);
        assert!(Cli::try_parse_from(["btdefrag", "dht-scrape"]).is_err());
        assert!(Cli::try_parse_from(["btdefrag", "dht-scrape", &hash, &hash]).is_err());
        let cli = Cli::try_parse_from(["btdefrag", "dht-scrape", &hash]).unwrap();
        assert!(matches!(cli.command,Commands::DhtScrape{info_hash} if info_hash==hash));
    }
    #[test]
    fn dht_sample_accepts_one_numeric_endpoint_and_an_optional_target() {
        assert!(Cli::try_parse_from(["btdefrag", "dht-sample", "node.invalid:6881"]).is_err());
        let cli = Cli::try_parse_from([
            "btdefrag",
            "dht-sample",
            "[2001:db8::1]:6881",
            &"ab".repeat(20),
        ])
        .unwrap();
        let Commands::DhtSample { node, target } = cli.command else {
            panic!("expected dht-sample")
        };
        assert_eq!(node.port(), 6881);
        assert_eq!(target, Some("ab".repeat(20)));
    }

    #[test]
    fn rss_one_shot_rejects_misses_and_preserves_earlier_failures() {
        let success = RssEntry::default(); // Already selected, no new IDs.
        let failure = RssEntry {
            failed: true,
            ..Default::default()
        };
        assert!(RssReport::default().finish(false).is_ok());
        assert!(RssReport::default().finish(true).is_err());
        assert!(RssReport::default().include(&success).finish(true).is_ok());
        assert!(
            RssReport::default()
                .include(&failure)
                .finish(false)
                .is_err()
        );
        assert!(
            RssReport::default()
                .include(&failure)
                .include(&success)
                .finish(false)
                .is_err()
        );
    }

    #[test]
    fn rss_preview_and_subscription_are_distinct() {
        let url = "https://news.example/latest.xml";
        let preview = Cli::try_parse_from(["btdefrag", "rss", url]).unwrap();
        assert!(matches!(
            preview.command,
            Commands::Rss {
                output: None,
                watch: false,
                only: None,
                ..
            }
        ));
        let item = "fe".repeat(32);
        let active = Cli::try_parse_from([
            "btdefrag", "rss", url, "--watch", "--output", "/tmp", "--only", &item,
        ])
        .unwrap();
        assert!(matches!(
            active.command,
            Commands::Rss {
                output: Some(p),
                watch: true,
                only: Some(id),
                ..
            } if id == item && p == "/tmp"
        ));
    }

    #[test]
    fn scrape_requires_explicit_topics_and_preserves_the_announce_url() {
        let url = "https://tracker.example/announce?passkey=a%2Fb";
        assert!(Cli::try_parse_from(["btdefrag", "scrape", url]).is_err());
        let hashes = ["01".repeat(20), "ff".repeat(32)];
        let command = Cli::try_parse_from(["btdefrag", "scrape", url, &hashes[0], &hashes[1]])
            .unwrap()
            .command;
        let Commands::Scrape {
            tracker_url,
            info_hashes,
        } = command
        else {
            panic!("expected scrape")
        };
        assert_eq!(tracker_url, url);
        assert_eq!(info_hashes, hashes);
    }

    #[test]
    fn version_paths_keep_source_order_without_repeating_primary_or_shared_outputs() {
        let mut download = DownloadInfo {
            target_path: "album.flac".into(),
            ..Default::default()
        };
        // Legacy servers supply only the target.
        assert_eq!(additional_outputs(&download).count(), 0);
        download.output_paths = [
            "album.flac",
            "live.flac",
            "album.flac",
            "live.flac",
            "edit.flac",
        ]
        .map(String::from)
        .into();
        assert_eq!(
            additional_outputs(&download).collect::<Vec<_>>(),
            ["live.flac", "edit.flac"]
        );
    }

    #[test]
    fn partial_match_shows_counts_and_reusable_source() {
        let alt = AlternativeMatch {
            info_hash: "0123456789abcdef0123456789abcdef01234567".into(),
            file_index: Some(0),
            matching_pieces: 12,
            total_pieces: 16,
            mismatching_pieces: 4,
            verification: "PARTIAL".into(),
            ..Default::default()
        };
        let label = format_alternative(&alt);
        assert!(label.contains("[PARTIAL]"));
        assert!(label.contains("12/16 (75.0%), mismatches: 4"));
        let value = label
            .split_once("--source ")
            .unwrap()
            .1
            .split_whitespace()
            .next()
            .unwrap();
        assert_eq!(parse_source(value).unwrap(), (alt.info_hash, 0));
    }

    #[test]
    fn require_unambiguous_targets() {
        for args in [
            &["scan"][..],
            &["attach", "1234"],
            &["detach"],
            &["search"],
            &["unregister"],
            &["unregister", "--id", "0"],
            &["unregister", "--id", "9", "--path", "/data/distro.iso"],
            &[
                "download",
                "--output",
                "/data/distro.iso",
                "--size",
                "4294967296",
            ],
        ] {
            assert!(
                Cli::try_parse_from(std::iter::once("btdefrag").chain(args.iter().copied()))
                    .is_err(),
                "{args:?}"
            );
        }
        Cli::try_parse_from(["btdefrag", "unregister", "--path", "/data/distro.iso"]).unwrap();
        Cli::try_parse_from(["btdefrag", "unregister", "--id", "9"]).unwrap();
        Cli::try_parse_from([
            "btdefrag",
            "search",
            "--file-name",
            "distro.iso",
            "--file-size",
            "4294967296",
        ])
        .unwrap();
    }

    #[test]
    fn download_requires_full_hash_and_zero_based_file_index() {
        let hash = "0123456789abcdef0123456789ABCDEF01234567";
        let parse = |source: &str| {
            Cli::try_parse_from([
                "btdefrag",
                "download",
                "--output",
                "distro.iso",
                "--size",
                "4294967296",
                "--torrent",
                "distro.torrent",
                "--source",
                source,
            ])
        };
        parse(&format!("{hash}:0")).unwrap();
        for invalid in [
            format!("{hash}:-1"),
            format!("{hash}:2147483648"),
            format!("{hash}:1:2"),
            hash.to_string(),
            format!("z{}:0", &hash[1..]),
            format!("{}:0", &hash[..16]),
        ] {
            assert!(parse(&invalid).is_err(), "{invalid}");
        }
    }
}
