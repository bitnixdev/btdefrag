# Phase 4: On-Demand Discovery via Bitmagnet

## Context

The user wants `btdefrag discover <file-id>` — an on-demand command that queries bitmagnet for alternative torrents containing a specific managed file, verifies matches via interior piece hashes, and registers them. No background polling for now.

The `find_alternatives` API handler already implements the full discovery+verification pipeline (query bitmagnet by file size → filter by seeders → verify via interior piece hashes). Phase 4 extracts this into a reusable discovery engine and wires it to a new CLI command + RPC.

## Implementation Plan

### Step 1: Database migration — discovery tracking

**Create `btdefrag-server/migrations/20260327000001_discovery_state.sql`**

```sql
CREATE TABLE IF NOT EXISTS discovery_candidates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id INTEGER NOT NULL REFERENCES managed_files(id) ON DELETE CASCADE,
    info_hash BLOB NOT NULL,
    file_index INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',  -- pending, verified, rejected, registered
    seeders INTEGER NOT NULL DEFAULT 0,
    checked_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (file_id, info_hash, file_index)
);
CREATE INDEX IF NOT EXISTS idx_discovery_candidates_status ON discovery_candidates (status);
CREATE INDEX IF NOT EXISTS idx_discovery_candidates_file ON discovery_candidates (file_id);
```

### Step 2: DB methods

**Modify `btdefrag-server/src/db/own.rs`** — add:

- `is_candidate_known(file_id, info_hash, file_index) -> bool`
- `upsert_discovery_candidate(file_id, info_hash, file_index, status, seeders)`
- `get_managed_file(file_id) -> Option<(i64, i64, Vec<u8>)>` — returns (id, size, content_sha256), needed to look up the file being discovered

### Step 3: Discovery engine (`discovery/bitmagnet.rs` — replace skeleton)

Extract the discovery+verification logic from `find_alternatives` into reusable functions.

```rust
pub struct DiscoveryEngine {
    bm: Arc<BitmagnetDb>,
    own_db: OwnDb,
}

pub struct VerifiedCandidate {
    pub info_hash: Vec<u8>,
    pub file_index: i32,
    pub torrent_name: String,
    pub seeders: i32,
    pub verification: String,      // "VERIFIED" or "SIZE ONLY"
    pub matching_pieces: u32,
    pub total_pieces: u32,
}

pub struct DiscoveryResult {
    pub candidates_found: u32,
    pub torrents_registered: u32,
    pub errors: Vec<String>,
}
```

**`discover_for_file(file_id) -> Result<DiscoveryResult>`:**
1. Look up managed_file by file_id → get size
2. `bm.find_size_matches(size, &[])` — all torrents with matching file size
3. Filter out info_hashes already in our `torrents` table
4. Filter out info_hashes already in `discovery_candidates` with status = 'rejected' or 'registered'
5. `bm.get_seeders()` → filter by min_seeders
6. `bm.get_piece_data()` + `bm.get_torrent_files()` → build file lists
7. For each candidate: `compute_candidate_piece_info()` + interior hash comparison
8. Insert results into `discovery_candidates` table (verified/rejected)
9. For verified candidates: `register_candidate()` — insert into `torrents`, `torrent_files`, `torrent_pieces`, `torrent_memberships`
10. Return summary

**`register_candidate(info_hash, file_id, file_index, ...) -> Result<()>`:**
1. Fetch torrent name, file list, piece data from bitmagnet
2. `own_db.upsert_torrent(info_hash, name, piece_length, total_size, tracker_urls=[], peer_id, port)` — state defaults to 'discovered'
3. `own_db.insert_torrent_files(info_hash, files)`
4. `own_db.insert_torrent_pieces(info_hash, pieces)`
5. `own_db.insert_torrent_membership(file_id, info_hash, file_index, path_in_torrent)`
6. Update discovery_candidate status → 'registered'

Note: trackers are empty for discovered torrents (bitmagnet doesn't store tracker URLs). The torrent stays in 'discovered' state until the user explicitly seeds it or attaches paths.

### Step 4: Command integration

**Modify `btdefrag-server/src/swarm/commands.rs`:**

```rust
Command::Discover {
    file_id: i64,
    min_seeders: i32,
    reply: oneshot::Sender<Result<DiscoveryResult>>,
}
```

**Modify `btdefrag-server/src/swarm/command_processor.rs`:**
- Add `discovery_engine: Option<DiscoveryEngine>` field
- New constructor: `CommandProcessor::new(coordinator, rx, discovery_engine)`
- Handle `Command::Discover`:
  - Call `engine.discover_for_file(file_id)`
  - After registration, call `coordinator.check_inactive_torrents()` to auto-promote if files are available

### Step 5: Proto + API + CLI

**Modify `btdefrag-proto/proto/btdefrag.proto`:**

```protobuf
rpc Discover(DiscoverRequest) returns (DiscoverResponse);

message DiscoverRequest {
  int64 file_id = 1;
  int32 min_seeders = 2;  // 0 = use default (1)
}

message DiscoverResponse {
  uint32 candidates_found = 1;
  uint32 torrents_registered = 2;
  repeated string errors = 3;
}
```

**Modify `btdefrag-server/src/api/mod.rs`:**
- Implement `discover` handler — sends `Command::Discover` via `command_tx`, awaits reply

**Modify `btdefrag-cli/src/main.rs`:**
```rust
Discover {
    /// File ID to discover alternatives for
    file_id: i64,
    /// Minimum seeders to consider
    #[arg(long, default_value = "1")]
    min_seeders: i32,
}
```

### Step 6: Wiring in main.rs

**Modify `btdefrag-server/src/main.rs`:**
- Create `DiscoveryEngine` if both `own_db` and `bitmagnet` are configured
- Pass to `CommandProcessor::new(coordinator, rx, discovery_engine)`

**Modify `btdefrag-server/src/discovery/mod.rs`:** — no change needed (already has `pub mod bitmagnet`)

## Files Summary

| File | Action |
|------|--------|
| `btdefrag-server/migrations/20260327000001_discovery_state.sql` | Create |
| `btdefrag-server/src/db/own.rs` | Modify (~3 new methods) |
| `btdefrag-server/src/discovery/bitmagnet.rs` | Replace skeleton → DiscoveryEngine |
| `btdefrag-server/src/swarm/commands.rs` | Modify (add Discover variant) |
| `btdefrag-server/src/swarm/command_processor.rs` | Modify (handle Discover, accept DiscoveryEngine) |
| `btdefrag-proto/proto/btdefrag.proto` | Modify (1 new RPC + messages) |
| `btdefrag-server/src/api/mod.rs` | Modify (1 new handler) |
| `btdefrag-server/src/main.rs` | Modify (create DiscoveryEngine, pass to CommandProcessor) |
| `btdefrag-cli/src/main.rs` | Modify (1 new command) |

## Reusable Existing Code

- `db/bitmagnet.rs` — `BitmagnetDb::find_size_matches`, `get_seeders`, `get_piece_data`, `get_torrent_files`, `get_torrent_names`
- `torrent/metadata.rs` — `compute_candidate_piece_info()` for interior piece hash verification
- `api/mod.rs:find_alternatives` (lines 236–415) — reference implementation to extract from
- `swarm/coordinator.rs` — `check_inactive_torrents()` promotes discovered → seeding
- `db/own.rs` — `upsert_torrent`, `insert_torrent_files`, `insert_torrent_pieces`, `insert_torrent_membership`
- `swarm/commands.rs` + `command_processor.rs` — CQRS pattern for all mutations

## Verification

1. Start server with `--bitmagnet-db`
2. Scan files: `btdefrag scan /data/media`
3. `btdefrag files` — note file IDs
4. `btdefrag discover 42 --min-seeders 5` — discover alternatives for file_id=42
5. `btdefrag torrents --all` — shows newly registered torrents in 'discovered' state
6. Run again — previously evaluated candidates are skipped (already in discovery_candidates)

## Deferred

- **Background polling**: Add `DiscoveryPoller` with `--discovery-interval` flag when ready for automatic discovery
- **Phase 5**: DHT, UDP tracker, BEP 10 extensions
- **Phase 6**: PEX, LSD, uTP, private tracker passkeys, web UI
