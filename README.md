# btdefrag

A content-addressed BitTorrent server that treats **files** as the primary unit of work, not torrents.

## The Problem

Traditional BitTorrent clients are torrent-centric: you add a torrent, point it at a data directory, and seed that one torrent. If the same file appears in five different torrents (common with Linux ISOs, media collections, software archives), you manage five separate seeding tasks with five separate data directories, even though the underlying bytes are identical.

Worse, if you want to *download* a file that exists across multiple swarms with different piece sizes, a traditional client picks one torrent and ignores the rest. You're limited to the peers in a single swarm.

## How btdefrag Differs

btdefrag inverts the model:

1. **Files are the atoms, torrents are metadata.** You register files by scanning directories. btdefrag computes SHA-256 hashes and tracks every file by content, not by path. A file at `/data/a/movie.mkv` and `/data/b/movie.mkv` with the same content is one logical file.

2. **Torrents are views over files.** When you add a `.torrent`, btdefrag resolves each file entry to an already-registered managed file by matching content hashes. The same managed file can back file entries in many different torrents simultaneously. No data duplication.

3. **Multi-source downloading across swarms.** When downloading a file, btdefrag finds *all* torrents that contain it, joins every swarm at once, and pulls pieces from whichever has availability. Different torrents can have different `piece_length` values; btdefrag translates between them using file-relative byte ranges as the canonical coordinate system.

4. **Partial seeding is first-class.** A torrent with 10 files where you only have 3 is fine. btdefrag verifies the pieces it can, seeds what it has, and tracks what's missing. Attach more paths later as files become available.

## Architecture

```
btdefrag-cli          gRPC client (scan, seed, download, list, attach/detach)
    |
    | gRPC
    v
btdefrag-server       daemon process
    |
    +-- api/           gRPC handlers
    +-- db/            PostgreSQL (own DB for state, optional bitmagnet for discovery)
    +-- storage/       content-addressed file store, piece reader/writer, scanner
    +-- swarm/         per-torrent swarm managers (seeding + leeching), coordinators
    +-- protocol/      BEP 3 handshake, peer wire messages, peer connection state machine
    +-- tracker/       HTTP tracker announces (BEP 3 + BEP 23 compact peers)
    +-- torrent/       metadata parsing, cross-torrent piece index translation
```

### Key Data Flow

**Seeding:**
```
scan /data → register files (SHA-256) → add .torrent →
  resolve torrent files to managed files by content →
    verify pieces (SHA-1) → announce to trackers → serve blocks
```

**Downloading:**
```
download --source hash1:0 --torrent a.torrent --source hash2:3 --torrent b.torrent →
  join both swarms → announce as leecher →
    schedule pieces (rarest-first across swarms) →
      verify each piece (SHA-1) → write file bytes → finalize (SHA-256)
```

### Database Model

- **managed_files** — content-addressed (SHA-256, size). The canonical representation of a file.
- **file_locations** — disk paths pointing to managed files (inode-tracked for dedup detection).
- **torrents** — registered torrent metadata (info_hash, piece_length, tracker URLs, state).
- **torrent_files** — file entries within a torrent, with resolved disk paths.
- **torrent_pieces** — SHA-1 hashes per piece, with a `have` flag for verified pieces.
- **torrent_memberships** — links managed files to torrent file entries (the N:M join).
- **downloads** — file-level download progress tracking.
- **download_sources** — links a download to N torrent swarms.

### Multi-Source Piece Translation

Different torrents containing the same file will have different piece boundaries:

```
File bytes:    [0 ............... 100MB]
Torrent A:    |--256KB--|--256KB--|--256KB--|  ...
Torrent B:    |----1MB----|----1MB----|  ...
```

btdefrag uses `file_byte_range_to_pieces()` to translate file byte ranges into per-torrent piece indices. Verification requires downloading complete torrent pieces (SHA-1 covers the whole piece), but only the bytes overlapping the target file get written to disk.

## Usage

```sh
# Start the server (requires PostgreSQL)
btdefrag-server --db postgres://localhost/btdefrag --bt-listen [::]:6881

# Register local files
btdefrag scan /data/media /data/isos

# Add a torrent (auto-resolves files by content, verifies, starts seeding)
btdefrag seed my-torrent.torrent

# List what's being seeded
btdefrag torrents

# Download a file from multiple sources
btdefrag download \
  --output /data/movie.mkv \
  --size 4294967296 \
  --source abc123...def:0 --torrent source-a.torrent \
  --source 789fed...012:3 --torrent source-b.torrent

# Monitor downloads
btdefrag downloads
```

## Status

btdefrag is under active development.

- **Seeding**: functional. Content-based file resolution, partial piece verification, tracker announces, choking algorithm, multi-torrent concurrent seeding.
- **Downloading**: implemented. Multi-source downloads across swarms with different piece sizes, in-memory block assembly, SHA-1 verification, SHA-256 finalization.
- **Discovery**: planned. Bitmagnet integration for automatic torrent discovery and membership population.
- **DHT/UDP/PEX**: planned. Currently HTTP trackers only.
