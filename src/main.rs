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
use multimap::MultiMap;
use rusqlite::Connection;
use sha1::{Digest, Sha1};
use walkdir::WalkDir;
use clap::{Parser, Subcommand};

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
