extern crate clap;

use std::borrow::Borrow;
use std::error::Error;
use std::fs::{create_dir_all, hard_link, File};
use std::io::{Read, Result as IOResult, Seek, SeekFrom};
use std::iter::Iterator;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use lava_torrent::bencode::BencodeElem;
use lava_torrent::torrent::v1::Torrent;
use log::{debug, info};
use multimap::MultiMap;
use postgres::{Client, NoTls};
use rusqlite::Connection;
use sha1::{Digest, Sha1};
use walkdir::WalkDir;
use clap::{Parser, Subcommand};

use std::collections::HashMap;

#[derive(Parser, Debug)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Find torrent data in search directories and create links
    Find {
        #[arg(long, required = true)]
        torrent: PathBuf,

        #[arg(long, required = true)]
        search: Vec<PathBuf>,

        #[arg(long, default_value = "./")]
        output_dir: PathBuf,

        #[arg(long)]
        create_symlinks: bool,

        #[arg(long)]
        follow_symlinks: bool,

        #[arg(long)]
        filter: Vec<String>,

        #[arg(long, default_value = "1.0")]
        hash_threshold: f32,
    },
    /// Find alternative seeded torrents containing the same files
    FindAlternatives {
        #[arg(long, required = true)]
        torrent: PathBuf,
        /// PostgreSQL connection string (e.g. "host=... user=bitmagnet dbname=bitmagnet")
        #[arg(long, env = "BITMAGNET_DB", required = true)]
        bitmagnet_db: String,
        /// Minimum seeders to consider (default 1)
        #[arg(long, default_value = "1")]
        min_seeders: i32,
        /// Skip files smaller than this (avoids noise from .nfo, .txt, etc.)
        #[arg(long, default_value = "1048576")]
        min_file_size: i64,
        /// Filter to specific files within the torrent (substring match)
        #[arg(long)]
        filter: Vec<String>,
        /// Only show files that have at least one seeded alternative
        #[arg(long)]
        matches_only: bool,
    },
    /// Search for seeded torrents by file name and/or size
    SearchFiles {
        /// Search by file name (substring match against torrent_files paths)
        #[arg(long)]
        file_name: Vec<String>,
        /// Search by exact file size in bytes
        #[arg(long)]
        file_size: Vec<i64>,
        /// PostgreSQL connection string
        #[arg(long, env = "BITMAGNET_DB", required = true)]
        bitmagnet_db: String,
        /// Minimum seeders to consider
        #[arg(long, default_value = "1")]
        min_seeders: i32,
    },
    /// Index torrent files into a SQLite database
    IndexTorrents {
        /// Path to SQLite database (created if not exists)
        #[arg(long)]
        db: PathBuf,
        /// Directories to recursively scan for .torrent files
        paths: Vec<PathBuf>,
    },
}

fn main() {
    env_logger::init();
    let cli = Cli::parse();
    let result = match cli.command {
        Commands::Find {
            torrent,
            search,
            output_dir,
            create_symlinks,
            follow_symlinks,
            filter,
            hash_threshold,
        } => run(FindArgs {
            torrent,
            search,
            output_dir,
            create_symlinks,
            follow_symlinks,
            filter,
            hash_threshold,
        }),
        Commands::FindAlternatives {
            torrent,
            bitmagnet_db,
            min_seeders,
            min_file_size,
            filter,
            matches_only,
        } => run_find_alternatives(torrent, bitmagnet_db, min_seeders, min_file_size, filter, matches_only),
        Commands::SearchFiles {
            file_name,
            file_size,
            bitmagnet_db,
            min_seeders,
        } => run_search_files(file_name, file_size, bitmagnet_db, min_seeders),
        Commands::IndexTorrents { db, paths } => run_index_torrents(db, paths),
    };
    if let Err(e) = result {
        eprintln!("{}", e);
        std::process::exit(1);
    }
}

struct FindArgs {
    torrent: PathBuf,
    search: Vec<PathBuf>,
    output_dir: PathBuf,
    create_symlinks: bool,
    follow_symlinks: bool,
    filter: Vec<String>,
    hash_threshold: f32,
}

macro_rules! unwrap_or_break {
    ($x:expr) => {
        match $x {
            Some(x) => x,
            None => break,
        }
    };
}

#[derive(Clone)]
struct Extent {
    offset: i64,
    size: i64,
    hash: [u8; 20],
}

#[derive(Clone)]
struct Descriptor {
    path: PathBuf,
    size: i64,
    extents: Vec<Extent>,
}

impl Descriptor {
    // Verify the content of a file against the extent hashes in the descriptor.
    // `threshold` is the fraction of correct hashes.
    // For example, if `threshold` is 0.5, the first half must match.
    fn verify_file<T>(&self, file: &mut T, threshold: f32) -> IOResult<bool>
    where
        T: Seek + Read,
    {
        debug_assert!(threshold >= 0.0 && threshold <= 1.0);
        let mut ok_count = 0;
        let mut met_threshold = false;
        for extent in &self.extents {
            // Seek to block
            file.seek(SeekFrom::Start(extent.offset as u64))?;
            // Hash single block
            let mut state = Sha1::new();
            let bytes_hashed = std::io::copy(&mut file.take(extent.size as u64), &mut state)?;
            if bytes_hashed as i64 != extent.size {
                break;
            }
            // Compare hashes
            let hash = state.finalize();
            if hash.as_slice() != &extent.hash[..] {
                continue;
            }
            ok_count += 1;

            if ok_count as f32 / self.extents.len() as f32 >= threshold  {
                met_threshold = true;
                break;
            }
        }
        println!("{:>8} of {:>8} : {}", ok_count, self.extents.len(), self.path.to_string_lossy());

        return Ok(met_threshold);
    }
}

struct Match {
    is_path: PathBuf,
    want_path: PathBuf,
}

impl Match {
    fn link(&self, symlink: bool) -> IOResult<()> {
        if let Some(parent) = self.want_path.parent() {
            create_dir_all(parent)?;
        }
        if symlink {
            soft_link(&self.is_path, &self.want_path)
        } else {
            hard_link(&self.is_path, &self.want_path)
        }
    }
}

fn run(args: FindArgs) -> Result<(), Box<dyn Error>> {
    let descriptors = make_descriptors(&args.torrent, &args.output_dir, args.filter.clone())
        .map_err(|e| format!("Failed to read torrent: {}", e))?
        .iter().filter(|d| {
            args.filter.iter().all(|f| d.path.to_string_lossy().contains(f))
        }).cloned().collect::<Vec<_>>();

    // Lookup descriptors by size
    let by_size: MultiMap<i64, Descriptor> =
        descriptors.iter().map(|d| (d.size, d.clone())).collect();

    // Walk input directories and detect matching file sizes
    let ctx = Rc::new(SearchContext {
        by_size,
        follow_symlinks: args.follow_symlinks,
        create_symlinks: args.create_symlinks,
        hash_threshold: args.hash_threshold,
    });

    for input_dir in args.search {
        for m in search_dir(&input_dir, &ctx) {
            if let Err(_) = m.link(ctx.create_symlinks) {
                // ignore errors
            }
        }
    }

    Ok(())
}

fn init_db(conn: &Connection) -> Result<(), Box<dyn Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS torrents (
            id INTEGER PRIMARY KEY,
            info_hash TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL,
            piece_length INTEGER NOT NULL,
            total_size INTEGER NOT NULL,
            file_count INTEGER NOT NULL,
            source_path TEXT NOT NULL,
            comment TEXT,
            created_by TEXT,
            creation_date INTEGER,
            indexed_at TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS torrent_files (
            id INTEGER PRIMARY KEY,
            torrent_id INTEGER NOT NULL REFERENCES torrents(id) ON DELETE CASCADE,
            path TEXT NOT NULL,
            size INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_torrent_files_torrent_id ON torrent_files(torrent_id);
        CREATE INDEX IF NOT EXISTS idx_torrent_files_size ON torrent_files(size);",
    )?;
    Ok(())
}

fn run_index_torrents(db: PathBuf, paths: Vec<PathBuf>) -> Result<(), Box<dyn Error>> {
    let conn = Connection::open(&db)?;
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;")?;
    init_db(&conn)?;

    let mut torrents_indexed: u64 = 0;
    let mut files_recorded: u64 = 0;

    for dir in &paths {
        for entry in WalkDir::new(dir)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_type().is_file()
                    && e.path()
                        .extension()
                        .map_or(false, |ext| ext.eq_ignore_ascii_case("torrent"))
            })
        {
            let path = entry.path();
            let torrent = match Torrent::read_from_file(path) {
                Ok(t) => t,
                Err(e) => {
                    eprintln!("Failed to parse {}: {}", path.display(), e);
                    continue;
                }
            };

            let info_hash = torrent.info_hash();
            let name = &torrent.name;
            let piece_length = torrent.piece_length;
            let source_path = path.to_string_lossy();

            let (total_size, file_count, files): (i64, i64, Vec<(String, i64)>) =
                if let Some(ref torrent_files) = torrent.files {
                    let total: i64 = torrent_files.iter().map(|f| f.length).sum();
                    let count = torrent_files.len() as i64;
                    let files: Vec<(String, i64)> = torrent_files
                        .iter()
                        .map(|f| (f.path.to_string_lossy().into_owned(), f.length))
                        .collect();
                    (total, count, files)
                } else {
                    (torrent.length, 1, vec![(name.clone(), torrent.length)])
                };

            let extra = torrent.extra_fields.as_ref();
            let comment = extra.and_then(|e| e.get("comment")).and_then(|v| match v {
                BencodeElem::String(s) => Some(s.as_str()),
                _ => None,
            });
            let created_by = extra.and_then(|e| e.get("created by")).and_then(|v| match v {
                BencodeElem::String(s) => Some(s.as_str()),
                _ => None,
            });
            let creation_date: Option<i64> = extra.and_then(|e| e.get("creation date")).and_then(|v| match v {
                BencodeElem::Integer(i) => Some(*i),
                _ => None,
            });

            // Upsert: insert or update source_path on conflict
            conn.execute(
                "INSERT INTO torrents (info_hash, name, piece_length, total_size, file_count, source_path, comment, created_by, creation_date)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(info_hash) DO UPDATE SET source_path = excluded.source_path",
                rusqlite::params![
                    info_hash,
                    name,
                    piece_length,
                    total_size,
                    file_count,
                    source_path,
                    comment,
                    created_by,
                    creation_date,
                ],
            )?;

            let torrent_id: i64 = conn.query_row(
                "SELECT id FROM torrents WHERE info_hash = ?1",
                rusqlite::params![info_hash],
                |row| row.get(0),
            )?;

            // Clear old file entries (handles both insert and update cases)
            conn.execute(
                "DELETE FROM torrent_files WHERE torrent_id = ?1",
                rusqlite::params![torrent_id],
            )?;

            for (file_path, size) in &files {
                conn.execute(
                    "INSERT INTO torrent_files (torrent_id, path, size) VALUES (?1, ?2, ?3)",
                    rusqlite::params![torrent_id, file_path, size],
                )?;
                files_recorded += 1;
            }

            torrents_indexed += 1;
        }
    }

    println!(
        "{} torrents indexed, {} files recorded",
        torrents_indexed, files_recorded
    );
    Ok(())
}

struct FilePieceInfo {
    path: String,
    size: i64,
    piece_length: i64,
    /// SHA-1 hashes of pieces fully interior to this file
    interior_piece_hashes: Vec<[u8; 20]>,
}

/// Compute interior piece info for all files in a torrent.
/// A piece is "interior" when the file fully covers that piece.
fn compute_file_piece_info(torrent: &Torrent) -> Vec<FilePieceInfo> {
    let piece_length = torrent.piece_length;
    let all_pieces: Vec<[u8; 20]> = torrent.pieces.iter().map(|p| unwrap_piece(p)).collect();

    if let Some(ref files) = torrent.files {
        let mut result = Vec::new();
        let mut global_piece_idx = 0usize;
        let mut file_offset = 0i64;

        for file in files {
            let mut interior_hashes = Vec::new();

            if file_offset >= file.length {
                file_offset -= file.length;
                continue;
            }

            // Consume interior pieces
            while file.length - file_offset >= piece_length {
                if global_piece_idx < all_pieces.len() {
                    interior_hashes.push(all_pieces[global_piece_idx]);
                    global_piece_idx += 1;
                }
                file_offset += piece_length;
            }

            result.push(FilePieceInfo {
                path: file.path.to_string_lossy().into_owned(),
                size: file.length,
                piece_length,
                interior_piece_hashes: interior_hashes,
            });

            // Handle cross-file boundary piece
            if file.length - file_offset > 0 {
                file_offset = piece_length - (file.length - file_offset);
                global_piece_idx += 1;
            }
        }
        result
    } else {
        // Single file torrent — all pieces are interior
        vec![FilePieceInfo {
            path: torrent.name.clone(),
            size: torrent.length,
            piece_length,
            interior_piece_hashes: all_pieces,
        }]
    }
}

/// Compute interior piece info for a candidate torrent from database data.
/// `files` is sorted by index, `pieces_blob` is the concatenated SHA-1 hashes.
fn compute_candidate_piece_info(
    piece_length: i64,
    pieces_blob: &[u8],
    files: &[(i32, String, i64)], // (index, path, size)
    target_path: &str,
    target_size: i64,
) -> Option<FilePieceInfo> {
    let total_pieces = pieces_blob.len() / 20;
    let mut global_piece_idx = 0usize;
    let mut file_offset = 0i64;

    for (_, path, size) in files {
        let mut interior_hashes = Vec::new();

        if file_offset >= *size {
            file_offset -= *size;
            continue;
        }

        while *size - file_offset >= piece_length {
            if global_piece_idx < total_pieces {
                let start = global_piece_idx * 20;
                let mut hash = [0u8; 20];
                hash.copy_from_slice(&pieces_blob[start..start + 20]);
                interior_hashes.push(hash);
                global_piece_idx += 1;
            }
            file_offset += piece_length;
        }

        if *size == target_size && path == target_path {
            return Some(FilePieceInfo {
                path: path.clone(),
                size: *size,
                piece_length,
                interior_piece_hashes: interior_hashes,
            });
        }

        // Cross-file boundary
        if *size - file_offset > 0 {
            file_offset = piece_length - (*size - file_offset);
            global_piece_idx += 1;
        }
    }
    None
}

fn fmt_pg_error(e: &postgres::Error) -> String {
    if let Some(db) = e.as_db_error() {
        let mut msg = format!("{}: {}", db.severity(), db.message());
        if let Some(detail) = db.detail() {
            msg.push_str(&format!(" DETAIL: {}", detail));
        }
        if let Some(hint) = db.hint() {
            msg.push_str(&format!(" HINT: {}", hint));
        }
        if let Some(where_) = db.where_() {
            msg.push_str(&format!(" WHERE: {}", where_));
        }
        msg
    } else {
        format!("{}", e)
    }
}

fn run_find_alternatives(
    torrent_path: PathBuf,
    db_url: String,
    min_seeders: i32,
    min_file_size: i64,
    filter: Vec<String>,
    matches_only: bool,
) -> Result<(), Box<dyn Error>> {
    // Step 1: Parse source torrent
    let torrent = Torrent::read_from_file(&torrent_path)
        .map_err(|e| format!("failed to read torrent file {}: {}", torrent_path.display(), e))?;
    let info_hash_hex = torrent.info_hash();
    let source_info_hash = hex::decode(&info_hash_hex)
        .map_err(|e| format!("invalid info_hash hex '{}': {}", info_hash_hex, e))?;

    info!("source torrent: {} (info_hash: {})", torrent.name, info_hash_hex);
    println!("=== Source: {} (info_hash: {}) ===", torrent.name, info_hash_hex);
    println!();

    let file_infos = compute_file_piece_info(&torrent);
    debug!("parsed {} files from torrent", file_infos.len());

    // Apply filters
    let file_infos: Vec<&FilePieceInfo> = file_infos
        .iter()
        .filter(|f| {
            if !filter.is_empty() {
                filter.iter().any(|flt| f.path.contains(flt))
            } else {
                true
            }
        })
        .filter(|f| f.size >= min_file_size)
        .collect();

    info!("{} files after filtering (min_file_size={}, filters={:?})", file_infos.len(), min_file_size, filter);

    if file_infos.is_empty() {
        println!("No files match the criteria.");
        return Ok(());
    }

    // Connect to PostgreSQL
    info!("connecting to PostgreSQL");
    let mut client = Client::connect(&db_url, NoTls)
        .map_err(|e| format!("failed to connect to PostgreSQL: {}", fmt_pg_error(&e)))?;
    info!("connected to PostgreSQL");

    let mut files_with_alternatives = 0u32;
    let total_files = file_infos.len();

    for file_info in &file_infos {
        let file_header = {
            let size_gb = file_info.size as f64 / (1024.0 * 1024.0 * 1024.0);
            if size_gb >= 1.0 {
                format!("--- {} ({:.1} GB) ---", file_info.path, size_gb)
            } else {
                let size_mb = file_info.size as f64 / (1024.0 * 1024.0);
                format!("--- {} ({:.1} MB) ---", file_info.path, size_mb)
            }
        };
        let mut header_printed = false;
        let print_header = |printed: &mut bool| {
            if !*printed {
                println!("{}", file_header);
                *printed = true;
            }
        };

        if !matches_only {
            print_header(&mut header_printed);
        }

        // Step 2: Query for size-matched candidates
        debug!("querying torrent_files for size={} excluding source {}", file_info.size, info_hash_hex);
        let rows = client.query(
            "SELECT DISTINCT tf.info_hash, tf.path, tf.size, tf.index
             FROM torrent_files tf
             WHERE tf.size = $1 AND tf.info_hash != $2",
            &[&file_info.size, &source_info_hash],
        ).map_err(|e| format!("query torrent_files (size={}) failed: {}", file_info.size, fmt_pg_error(&e)))?;

        debug!("found {} size-matched rows", rows.len());

        if rows.is_empty() {
            if !matches_only {
                println!("  (no alternatives found)");
                println!();
            }
            continue;
        }

        // Collect candidate info_hashes
        let mut candidate_info: HashMap<Vec<u8>, (String, i32)> = HashMap::new();
        for row in &rows {
            let ih: Vec<u8> = row.get(0);
            let path: String = row.get(1);
            let idx: i32 = row.get(3);
            candidate_info.insert(ih, (path, idx));
        }
        let candidate_hashes: Vec<Vec<u8>> = candidate_info.keys().cloned().collect();
        debug!("{} unique candidate torrents for file {:?}", candidate_hashes.len(), file_info.path);

        // Step 3: Filter by seeder count
        debug!("querying torrent_contents for seeders (min_seeders={})", min_seeders);
        let seeder_rows = client.query(
            "SELECT tc.info_hash, COALESCE(tc.seeders, 0) as seeders,
                    COALESCE(tc.leechers, 0) as leechers
             FROM torrent_contents tc
             WHERE tc.info_hash = ANY($1) AND COALESCE(tc.seeders, 0) >= $2",
            &[&candidate_hashes, &min_seeders],
        ).map_err(|e| format!("query torrent_contents for seeders failed: {}", fmt_pg_error(&e)))?;

        let mut seeder_map: HashMap<Vec<u8>, (i32, i32)> = HashMap::new();
        for row in &seeder_rows {
            let ih: Vec<u8> = row.get(0);
            let seeders: i32 = row.get(1);
            let leechers: i32 = row.get(2);
            seeder_map.insert(ih, (seeders, leechers));
        }
        debug!("{} candidates have seeders from torrent_contents", seeder_map.len());

        // Fallback: torrents_torrent_sources for any not found
        let missing: Vec<Vec<u8>> = candidate_hashes
            .iter()
            .filter(|h| !seeder_map.contains_key(*h))
            .cloned()
            .collect();

        if !missing.is_empty() {
            debug!("querying torrents_torrent_sources fallback for {} candidates", missing.len());
            let fallback_rows = client.query(
                "SELECT tts.info_hash, MAX(COALESCE(tts.seeders, 0)) as seeders,
                        MAX(COALESCE(tts.leechers, 0)) as leechers
                 FROM torrents_torrent_sources tts
                 WHERE tts.info_hash = ANY($1)
                 GROUP BY tts.info_hash
                 HAVING MAX(COALESCE(tts.seeders, 0)) >= $2",
                &[&missing, &min_seeders],
            ).map_err(|e| format!("query torrents_torrent_sources fallback failed: {}", fmt_pg_error(&e)))?;

            for row in &fallback_rows {
                let ih: Vec<u8> = row.get(0);
                let seeders: i32 = row.get(1);
                let leechers: i32 = row.get(2);
                seeder_map.insert(ih, (seeders, leechers));
            }
            debug!("{} additional candidates from fallback", fallback_rows.len());
        }

        if seeder_map.is_empty() {
            if !matches_only {
                println!("  (no seeded alternatives found)");
                println!();
            }
            continue;
        }

        let seeded_hashes: Vec<Vec<u8>> = seeder_map.keys().cloned().collect();
        info!("{} seeded candidates for {:?}", seeded_hashes.len(), file_info.path);

        // Fetch torrent names
        let name_rows = client.query(
            "SELECT t.info_hash, t.name FROM torrents t WHERE t.info_hash = ANY($1)",
            &[&seeded_hashes],
        ).map_err(|e| format!("query torrents for names failed: {}", fmt_pg_error(&e)))?;
        let mut name_map: HashMap<Vec<u8>, String> = HashMap::new();
        for row in &name_rows {
            let ih: Vec<u8> = row.get(0);
            let name: String = row.get(1);
            name_map.insert(ih, name);
        }

        // Step 4: Piece hash verification
        debug!("querying torrent_pieces for {} candidates", seeded_hashes.len());
        let piece_rows = client.query(
            "SELECT tp.info_hash, tp.piece_length, tp.pieces
             FROM torrent_pieces tp
             WHERE tp.info_hash = ANY($1)",
            &[&seeded_hashes],
        ).map_err(|e| format!("query torrent_pieces failed: {}", fmt_pg_error(&e)))?;
        let mut piece_map: HashMap<Vec<u8>, (i64, Vec<u8>)> = HashMap::new();
        for row in &piece_rows {
            let ih: Vec<u8> = row.get(0);
            let pl: i64 = row.get(1);
            let pieces: Vec<u8> = row.get(2);
            debug!("  piece data for {}: piece_length={}, pieces_blob={} bytes", hex::encode(&ih), pl, pieces.len());
            piece_map.insert(ih, (pl, pieces));
        }
        debug!("{}/{} candidates have piece data", piece_map.len(), seeded_hashes.len());

        // Fetch file lists for candidates that have piece data
        let hashes_with_pieces: Vec<Vec<u8>> = piece_map.keys().cloned().collect();
        let mut candidate_files: HashMap<Vec<u8>, Vec<(i32, String, i64)>> = HashMap::new();
        if !hashes_with_pieces.is_empty() {
            let file_rows = client.query(
                "SELECT tf.info_hash, tf.index, tf.path, tf.size
                 FROM torrent_files tf
                 WHERE tf.info_hash = ANY($1)
                 ORDER BY tf.info_hash, tf.index",
                &[&hashes_with_pieces],
            ).map_err(|e| format!("query torrent_files for candidate file lists failed: {}", fmt_pg_error(&e)))?;
            for row in &file_rows {
                let ih: Vec<u8> = row.get(0);
                let idx: i32 = row.get(1);
                let path: String = row.get(2);
                let size: i64 = row.get(3);
                candidate_files
                    .entry(ih)
                    .or_default()
                    .push((idx, path, size));
            }
        }

        // Print header now if matches_only (we know there are seeded candidates)
        print_header(&mut header_printed);

        let mut found_any = false;
        // Sort by seeders descending
        let mut seeded_entries: Vec<_> = seeder_map.iter().collect();
        seeded_entries.sort_by(|a, b| b.1 .0.cmp(&a.1 .0));

        for (ih, (seeders, _leechers)) in &seeded_entries {
            let ih_hex = hex::encode(ih);
            let name = name_map
                .get(*ih)
                .map(|s| s.as_str())
                .unwrap_or("<unknown>");

            let (cand_path, _) = candidate_info.get(*ih).unwrap();

            if let Some((cand_pl, pieces_blob)) = piece_map.get(*ih) {
                if *cand_pl == file_info.piece_length {
                    // Same piece length — can verify
                    if let Some(cand_files) = candidate_files.get(*ih) {
                        debug!("verifying {} against source (piece_length={}, {} files in candidate)", ih_hex, cand_pl, cand_files.len());
                        if let Some(cand_info) = compute_candidate_piece_info(
                            *cand_pl,
                            pieces_blob,
                            cand_files,
                            cand_path,
                            file_info.size,
                        ) {
                            // Compare interior piece hashes
                            let src_hashes = &file_info.interior_piece_hashes;
                            let cand_hashes = &cand_info.interior_piece_hashes;
                            let comparable = src_hashes.len().min(cand_hashes.len());
                            if comparable == 0 {
                                println!(
                                    "  [SIZE ONLY] {}  {:?} — seeders: {} (no interior pieces)",
                                    &ih_hex[..16], name, seeders
                                );
                            } else {
                                let matching = src_hashes
                                    .iter()
                                    .zip(cand_hashes.iter())
                                    .filter(|(a, b)| a == b)
                                    .count();
                                let pct = matching as f64 / comparable as f64 * 100.0;
                                debug!("  {} pieces match out of {} ({:.1}%)", matching, comparable, pct);
                                println!(
                                    "  [VERIFIED]  {}  {:?} — seeders: {}, pieces: {}/{} ({:.1}%)",
                                    &ih_hex[..16], name, seeders, matching, comparable, pct
                                );
                            }
                        } else {
                            debug!("file layout mismatch for {} — target path {:?} size {} not found in candidate files", ih_hex, cand_path, file_info.size);
                            println!(
                                "  [SIZE ONLY] {}  {:?} — seeders: {} (file layout mismatch)",
                                &ih_hex[..16], name, seeders
                            );
                        }
                    } else {
                        println!(
                            "  [SIZE ONLY] {}  {:?} — seeders: {} (no file list)",
                            &ih_hex[..16], name, seeders
                        );
                    }
                } else {
                    debug!("piece_length mismatch for {}: candidate={} source={}", ih_hex, cand_pl, file_info.piece_length);
                    println!(
                        "  [SIZE ONLY] {}  {:?} — seeders: {} (piece_length: {} vs {})",
                        &ih_hex[..16], name, seeders, cand_pl, file_info.piece_length
                    );
                }
            } else {
                println!(
                    "  [SIZE ONLY] {}  {:?} — seeders: {} (piece data unavailable)",
                    &ih_hex[..16], name, seeders
                );
            }
            found_any = true;
        }

        if found_any {
            files_with_alternatives += 1;
        } else if !matches_only {
            println!("  (no seeded alternatives found)");
        }
        if header_printed {
            println!();
        }
    }

    println!(
        "=== Summary: {}/{} files have seeded alternatives ===",
        files_with_alternatives, total_files
    );

    Ok(())
}

fn run_search_files(
    file_names: Vec<String>,
    file_sizes: Vec<i64>,
    db_url: String,
    min_seeders: i32,
) -> Result<(), Box<dyn Error>> {
    if file_names.is_empty() && file_sizes.is_empty() {
        return Err("At least one of --file-name or --file-size is required".into());
    }

    info!("searching files: names={:?}, sizes={:?}, min_seeders={}", file_names, file_sizes, min_seeders);

    let mut client = Client::connect(&db_url, NoTls)
        .map_err(|e| format!("failed to connect to PostgreSQL: {}", fmt_pg_error(&e)))?;

    let query = if !file_names.is_empty() && !file_sizes.is_empty() {
        format!(
            "SELECT DISTINCT tf.info_hash, tf.path, tf.size
             FROM torrent_files tf
             WHERE ({}) AND tf.size = ANY(${})",
            file_names
                .iter()
                .enumerate()
                .map(|(i, _)| format!("tf.path ILIKE ${}", i + 1))
                .collect::<Vec<_>>()
                .join(" OR "),
            file_names.len() + 1
        )
    } else if !file_names.is_empty() {
        format!(
            "SELECT DISTINCT tf.info_hash, tf.path, tf.size
             FROM torrent_files tf
             WHERE {}",
            file_names
                .iter()
                .enumerate()
                .map(|(i, _)| format!("tf.path ILIKE ${}", i + 1))
                .collect::<Vec<_>>()
                .join(" OR ")
        )
    } else {
        "SELECT DISTINCT tf.info_hash, tf.path, tf.size
         FROM torrent_files tf
         WHERE tf.size = ANY($1)".to_string()
    };

    // Execute the query
    struct FileMatch {
        info_hash: Vec<u8>,
        path: String,
        size: i64,
    }

    let matches: Vec<FileMatch> = if !file_names.is_empty() && !file_sizes.is_empty() {
        let patterns: Vec<String> = file_names.iter().map(|n| format!("%{}%", n)).collect();
        let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = Vec::new();
        for p in &patterns {
            params.push(p);
        }
        params.push(&file_sizes);
        debug!("query: {}", query);
        client
            .query(&query, &params)
            .map_err(|e| format!("search query (name+size) failed: {}", fmt_pg_error(&e)))?
            .iter()
            .map(|row| FileMatch {
                info_hash: row.get(0),
                path: row.get(1),
                size: row.get(2),
            })
            .collect()
    } else if !file_names.is_empty() {
        let patterns: Vec<String> = file_names.iter().map(|n| format!("%{}%", n)).collect();
        let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = Vec::new();
        for p in &patterns {
            params.push(p);
        }
        debug!("query: {}", query);
        client
            .query(&query, &params)
            .map_err(|e| format!("search query (name) failed: {}", fmt_pg_error(&e)))?
            .iter()
            .map(|row| FileMatch {
                info_hash: row.get(0),
                path: row.get(1),
                size: row.get(2),
            })
            .collect()
    } else {
        debug!("query: {}", query);
        client
            .query(&query, &[&file_sizes])
            .map_err(|e| format!("search query (size) failed: {}", fmt_pg_error(&e)))?
            .iter()
            .map(|row| FileMatch {
                info_hash: row.get(0),
                path: row.get(1),
                size: row.get(2),
            })
            .collect()
    };

    if matches.is_empty() {
        println!("No matching files found.");
        return Ok(());
    }

    // Collect unique info_hashes
    let candidate_hashes: Vec<Vec<u8>> = matches
        .iter()
        .map(|m| m.info_hash.clone())
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();

    debug!("{} file matches across {} unique torrents", matches.len(), candidate_hashes.len());

    // Get seeder counts (same logic as find-alternatives)
    let seeder_rows = client.query(
        "SELECT tc.info_hash, COALESCE(tc.seeders, 0) as seeders,
                COALESCE(tc.leechers, 0) as leechers
         FROM torrent_contents tc
         WHERE tc.info_hash = ANY($1) AND COALESCE(tc.seeders, 0) >= $2",
        &[&candidate_hashes, &min_seeders],
    ).map_err(|e| format!("query torrent_contents for seeders failed: {}", fmt_pg_error(&e)))?;

    let mut seeder_map: HashMap<Vec<u8>, (i32, i32)> = HashMap::new();
    for row in &seeder_rows {
        let ih: Vec<u8> = row.get(0);
        let seeders: i32 = row.get(1);
        let leechers: i32 = row.get(2);
        seeder_map.insert(ih, (seeders, leechers));
    }

    // Fallback
    let missing: Vec<Vec<u8>> = candidate_hashes
        .iter()
        .filter(|h| !seeder_map.contains_key(*h))
        .cloned()
        .collect();

    if !missing.is_empty() {
        let fallback_rows = client.query(
            "SELECT tts.info_hash, MAX(COALESCE(tts.seeders, 0)) as seeders,
                    MAX(COALESCE(tts.leechers, 0)) as leechers
             FROM torrents_torrent_sources tts
             WHERE tts.info_hash = ANY($1)
             GROUP BY tts.info_hash
             HAVING MAX(COALESCE(tts.seeders, 0)) >= $2",
            &[&missing, &min_seeders],
        ).map_err(|e| format!("query torrents_torrent_sources fallback failed: {}", fmt_pg_error(&e)))?;
        for row in &fallback_rows {
            let ih: Vec<u8> = row.get(0);
            let seeders: i32 = row.get(1);
            let leechers: i32 = row.get(2);
            seeder_map.insert(ih, (seeders, leechers));
        }
    }

    // Get torrent names
    let seeded_hashes: Vec<Vec<u8>> = seeder_map.keys().cloned().collect();
    info!("{} seeded torrents found", seeded_hashes.len());
    let name_rows = client.query(
        "SELECT t.info_hash, t.name FROM torrents t WHERE t.info_hash = ANY($1)",
        &[&seeded_hashes],
    ).map_err(|e| format!("query torrents for names failed: {}", fmt_pg_error(&e)))?;
    let mut name_map: HashMap<Vec<u8>, String> = HashMap::new();
    for row in &name_rows {
        name_map.insert(row.get(0), row.get(1));
    }

    // Display results grouped by file
    let mut by_file: HashMap<(String, i64), Vec<&FileMatch>> = HashMap::new();
    for m in &matches {
        if seeder_map.contains_key(&m.info_hash) {
            by_file
                .entry((m.path.clone(), m.size))
                .or_default()
                .push(m);
        }
    }

    if by_file.is_empty() {
        println!("No seeded torrents found matching the criteria.");
        return Ok(());
    }

    let mut entries: Vec<_> = by_file.iter().collect();
    entries.sort_by_key(|((path, _), _)| path.clone());

    for ((path, size), file_matches) in &entries {
        let size_gb = *size as f64 / (1024.0 * 1024.0 * 1024.0);
        if size_gb >= 1.0 {
            println!("--- {} ({:.1} GB) ---", path, size_gb);
        } else {
            let size_mb = *size as f64 / (1024.0 * 1024.0);
            println!("--- {} ({:.1} MB) ---", path, size_mb);
        }

        let mut sorted: Vec<_> = file_matches.iter().collect();
        sorted.sort_by(|a, b| {
            let sa = seeder_map.get(&a.info_hash).map(|s| s.0).unwrap_or(0);
            let sb = seeder_map.get(&b.info_hash).map(|s| s.0).unwrap_or(0);
            sb.cmp(&sa)
        });

        for m in sorted {
            let ih_hex = hex::encode(&m.info_hash);
            let (seeders, _) = seeder_map.get(&m.info_hash).unwrap();
            let name = name_map
                .get(&m.info_hash)
                .map(|s| s.as_str())
                .unwrap_or("<unknown>");
            println!(
                "  {}  {:?} — seeders: {}",
                &ih_hex[..16], name, seeders
            );
        }
        println!();
    }

    println!("=== {} file(s) with seeded torrents ===", entries.len());
    Ok(())
}

struct SearchContext {
    by_size: MultiMap<i64, Descriptor>,
    follow_symlinks: bool,
    create_symlinks: bool,
    hash_threshold: f32,
}

// Searches a directory at path for files that match descriptors in `by_size`.
// If `symlinks` is enabled, files behind symbolic links are also considered.
fn search_dir(path: &PathBuf, ctx: &Rc<SearchContext>) -> impl Iterator<Item = Match> {
    let hash_threshold = ctx.hash_threshold;
    let ctx = Rc::clone(ctx);
    WalkDir::new(path)
        .follow_links(ctx.follow_symlinks)
        .into_iter()
        // Print and filter errors
        .filter_map(|entry| entry.map_err(|err| eprintln!("{}", err)).ok())
        // Ignore directories
        .filter(|entry| entry.file_type().is_file())
        // Get metadata
        .filter_map(|entry| {
            entry
                .metadata()
                .map_err(|err| eprintln!("{}", err))
                .ok()
                .map(|meta| (entry, meta))
        })
        // Lookup sizes to get matches
        .filter_map(move |(entry, meta)| {
            let size = meta.len();
            ctx.by_size
                .get(&(size as i64))
                .map(|d| (entry.path().to_path_buf(), d.clone()))
        })
        // Verify hashes
        .filter(move |(path, d)| {
            File::open(path)
                .and_then(|mut file| d.verify_file(&mut file, hash_threshold))
                .unwrap_or_else(|err| {
                    eprintln!("{}", err);
                    false
                })
        })
        // Map to match struct
        .map(|(path, descriptor)| {
            let want_path: &PathBuf = descriptor.path.borrow();
            Match {
                is_path: path,
                want_path: want_path.clone(),
            }
        })
}

fn make_descriptors(
    torrent_path: &PathBuf,
    want_prefix: &PathBuf,
    filter: Vec<String>,
) -> Result<Vec<Descriptor>, Box<dyn Error>> {
    let torrent = Torrent::read_from_file(torrent_path)?;
    if let Some(ref files) = torrent.files {
        // Directory torrent
        if files.is_empty() || torrent.pieces.is_empty() {
            return Ok(vec![]);
        }
        let dir_name = want_prefix.join(&torrent.name);
        let mut descriptors = Vec::<Descriptor>::new();
        let mut pieces = torrent.pieces.iter();
        let mut file_offset = 0i64;
        for file in files {
            // If offset exceeds file, skip to next
            if file_offset >= file.length {
                file_offset -= file.length;
                continue;
            }
            let mut extents = Vec::new();
            // Iterate pieces until end of file reached
            while file.length - file_offset >= torrent.piece_length {
                let piece = unwrap_or_break!(pieces.next());
                extents.push(Extent {
                    offset: file_offset,
                    size: torrent.piece_length,
                    hash: unwrap_piece(&piece),
                });
                file_offset += torrent.piece_length;
            }
            // Finalize descriptor
            if !extents.is_empty() {
                filter.iter().for_each(|f| {
                    if file.path.to_string_lossy().contains(f) {
                        println!("Desired File: {} of size {}", file.path.to_string_lossy(), file.length);
                    }
                });
                descriptors.push(Descriptor {
                    path: dir_name.join(file.path.clone()),
                    extents,
                    size: file.length,
                });
            }
            // Ignore piece that overlaps two files
            if file.length - file_offset > 0 {
                file_offset = torrent.piece_length - (file.length - file_offset);
                unwrap_or_break!(pieces.next());
            }
        }
        Ok(descriptors)
    } else {
        // Single file torrent, collect all pieces and return single descriptor.
        let extents = torrent
            .pieces
            .iter()
            .scan(0i64, |offset, piece| {
                let ext = Extent {
                    offset: *offset,
                    size: torrent.piece_length,
                    hash: unwrap_piece(piece),
                };
                *offset += torrent.piece_length;
                Some(ext)
            })
            .collect();
        let mut path = want_prefix.clone();
        path.push(&torrent.name);
        Ok(vec![Descriptor {
            path,
            size: torrent.length,
            extents,
        }])
    }
}

fn unwrap_piece(piece: &[u8]) -> [u8; 20] {
    let mut array = [0u8; 20];
    let bytes = &piece[..20];
    array.copy_from_slice(bytes);
    array
}

#[cfg(target_family = "windows")]
pub fn soft_link<P: AsRef<Path>, Q: AsRef<Path>>(src: P, dst: Q) -> IOResult<()> {
    std::os::windows::fs::symlink_file(src, dst)
}

#[cfg(target_family = "unix")]
pub fn soft_link<P: AsRef<Path>, Q: AsRef<Path>>(src: P, dst: Q) -> IOResult<()> {
    std::os::unix::fs::symlink(src, dst)
}
