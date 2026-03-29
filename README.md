# btdefrag

A **content-addressed storage system** that uses BitTorrent as a transport protocol. Files are the primary entity — torrents are an implementation detail.

> **btdefrag is not a torrent client.** Traditional clients are torrent-centric: one torrent, one data directory, one swarm. btdefrag is file-centric: files are identified by content hash, can live at multiple paths, and can be shared across any number of torrents simultaneously.

## The Problem

Traditional BitTorrent clients are torrent-centric: you add a torrent, point it at a data directory, and seed that one torrent. If the same file appears in five different torrents (common with Linux ISOs, media collections, software archives), you manage five separate seeding tasks with five separate data directories, even though the underlying bytes are identical.

Worse, if you want to _download_ a file that exists across multiple swarms with different piece sizes, a traditional client picks one torrent and ignores the rest. You're limited to the peers in a single swarm.

## How btdefrag Differs

btdefrag inverts the model:

1. **Files are the atoms, torrents are metadata.** You register files by scanning directories. btdefrag computes SHA-256 hashes and tracks every file by content, not by path. A file at `/data/a/movie.mkv` and `/data/b/movie.mkv` with the same content is one logical file.

2. **Torrents are views over files.** When you add a `.torrent`, btdefrag resolves each file entry to an already-registered managed file by matching content hashes. The same managed file can back file entries in many different torrents simultaneously. No data duplication.

3. **Multi-source downloading across swarms.** When downloading a file, btdefrag finds _all_ torrents that contain it, joins every swarm at once, and pulls pieces from whichever has availability. Different torrents can have different `piece_length` values; btdefrag translates between them using file-relative byte ranges as the canonical coordinate system.

4. **Partial seeding is first-class.** A torrent with 10 files where you only have 3 is fine. btdefrag verifies the pieces it can, seeds what it has, and tracks what's missing. Attach more paths later as files become available.

## Architecture

```
btdefrag-cli          gRPC client (scan, seed, download, list, attach/detach)
    |
    | gRPC
    v
btdefrag-server       daemon process
    +-- api/           gRPC handlers
    +-- db/            PostgreSQL (own DB for state, optional bitmagnet for discovery)
    +-- storage/       content-addressed file store, piece reader/writer, scanner
    +-- swarm/         per-torrent swarm managers (seeding + leeching), coordinators
    +-- protocol/      peer wire protocol, peer connection state machine
    +-- tracker/       HTTP + UDP tracker announces
    +-- dht/           Kademlia DHT (routing, lookups, peer/announce store)
    +-- torrent/       metadata parsing, cross-torrent piece index translation
```

### Key Data Flow

**Seeding:**

```
scan /data → register files (SHA-256) → add .torrent →
  resolve torrent files to managed files by content →
    verify pieces (SHA-1 for v1, merkle SHA-256 for v2) → announce to trackers → serve blocks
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
- **torrent_pieces** — SHA-1 hashes per piece (v1), with a `have` flag for verified pieces.
- **torrent_piece_layers** — SHA-256 merkle layer hashes per file (v2), keyed by `pieces_root`.
- **torrent_memberships** — links managed files to torrent file entries (the N:M join).
- **downloads** — file-level download progress tracking.
- **download_sources** — links a download to N torrent swarms.

### Multi-Source Piece Translation

Different torrents containing the same file will have different piece boundaries:

```
File bytes:   [0 ............... 100MB]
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
- **DHT**: implemented. Kademlia routing, iterative lookups, peer/announce store. Not yet wired to swarm managers.
- **Discovery**: planned. Bitmagnet integration for automatic torrent discovery.

## BEP Roadmap

### Implemented

| BEP | Description             | Notes                                                                        |
| --- | ----------------------- | ---------------------------------------------------------------------------- |
| 3   | Core Protocol           | Peer wire, HTTP tracker, SHA-1 verification                                  |
| 5   | DHT Protocol            | KRPC, routing table, iterative lookup, peer store                            |
| 6   | Fast Extension          | HaveAll/None, Reject, AllowedFast, Suggest                                   |
| 9   | Metadata Transfer       | ut_metadata, CQRS download state machine                                     |
| 10  | Extension Protocol      | Handshake, per-peer extension maps, fully wired                              |
| 12  | Multitracker            | Tiered announce, shuffle, success-to-front                                   |
| 15  | UDP Tracker             | Binary connect-announce, transparent dispatch                                |
| 20  | Peer ID Conventions     | Azureus-style `-BD0010-`, client identification                              |
| 21  | Partial Seeds           | upload_only handshake, paused announce event                                 |
| 23  | Compact Peer Lists      | 6-byte format with dictionary fallback                                       |
| 24  | External IP             | Packed IP parsing, majority-vote observer                                    |
| 47  | Padding/File Attributes | Padding detection, attr field parsing                                        |
| 52  | Protocol v2             | V2/hybrid torrent parsing, merkle verification, hash serving, v2 upgrade bit |

### Partially Implemented

| BEP | Description  | Done              | Remaining                      |
| --- | ------------ | ----------------- | ------------------------------ |
| 7   | IPv6 Tracker | Dual-stack socket | IPv6-specific protocol support |

### Phase 4: Swarm Intelligence — all dependencies satisfied

| BEP | Description             | Why it matters for btdefrag                                          |
| --- | ----------------------- | -------------------------------------------------------------------- |
| 11  | Peer Exchange (PEX)     | Reduces tracker dependency                                           |
| 54  | lt_donthave             | **Critical for detach model** — notify peers when files are detached |
| 40  | Canonical Peer Priority | Connection fairness, DDoS resistance                                 |
| 48  | Tracker Scrape          | Monitoring, BEP 21 `downloaders` field                               |

### Phase 5: Private & Secure — BEP 27 needs BEP 11

| BEP | Description                                              |
| --- | -------------------------------------------------------- |
| 27  | Private Torrents — disables DHT/PEX/LSD for private flag |
| 42  | DHT Security Extension — node ID restrictions            |
| 43  | Read-only DHT Nodes                                      |

### Phase 6: Transport & Connectivity

| BEP | Description             | Depends on      |
| --- | ----------------------- | --------------- |
| 29  | uTP/LEDBAT              | Independent     |
| 14  | Local Service Discovery | Independent     |
| 55  | Holepunch               | BEP 10 + BEP 29 |
| 7   | IPv6 (finish)           | —               |

### Phase 7: Content Discovery

| BEP | Description                 | Why it matters for btdefrag                                |
| --- | --------------------------- | ---------------------------------------------------------- |
| 38  | Local Data Hints            | **Natural fit for CAS model** — find local data by content |
| 32  | DHT IPv6                    | Broader peer discovery                                     |
| 51  | DHT Indexing                | Crawl the DHT for content                                  |
| 33  | DHT Scrapes                 | Swarm health without joining                               |
| 17  | HTTP Seeding (Hoffman)      | Web seed support                                           |
| 19  | HTTP/FTP Seeding (GetRight) | Web seed support                                           |
| 53  | Magnet File Select          | Per-file magnet links                                      |

### Phase 8: Advanced DHT

| BEP | Description             | Depends on                    |
| --- | ----------------------- | ----------------------------- |
| 44  | DHT Data Store          | BEP 5 (ED25519 mutable items) |
| 46  | Torrent Updates via DHT | BEP 44                        |
| 50  | Pub/Sub                 | BEP 5 + BEP 44                |

### Deferred / Niche

| BEP | Description                    | Reason                                |
| --- | ------------------------------ | ------------------------------------- |
| 8   | Tracker Peer Obfuscation       | Deferred in spec                      |
| 16  | Superseeding                   | Draft, optimizes initial seeding only |
| 18  | Search Engine Specification    | Deferred in spec                      |
| 22  | Local Tracker Discovery        | Deferred in spec                      |
| 25  | Alt Cache Discovery            | Depends on BEP 22 (deferred)          |
| 26  | Zeroconf Peer Advertising      | Deferred in spec                      |
| 28  | Tracker Exchange               | Deferred in spec                      |
| 30  | Merkle Hash Torrents           | Superseded by BEP 52                  |
| 31  | Tracker Failure Retry          | Low priority, simple inline           |
| 34  | DNS Tracker Preferences        | Rarely used in practice               |
| 35  | Torrent Signing                | No ecosystem adoption                 |
| 36  | Torrent RSS Feeds              | Application-layer concern             |
| 37  | Anonymous BitTorrent           | Informational only                    |
| 39  | Updating Torrents via Feed URL | Depends on BEP 35 + 38                |
| 41  | UDP Tracker Extensions         | Optional fields for BEP 15            |
| 49  | Distributed Torrent Feeds      | Niche, minimal client support         |
