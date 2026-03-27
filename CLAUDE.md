# CLAUDE.md — btdefrag

## THIS IS NOT A TRADITIONAL BITTORRENT CLIENT

btdefrag is a **file-centric content-addressable storage system** that happens to use BitTorrent as a transport protocol. Do not think about it as a torrent client. The core concepts, in order of importance:

1. **Files are the primary entity.** A file is identified by its content hash (SHA-256). A file may exist at zero, one, or many disk paths. A file may appear in zero, one, or many torrents. The file's identity is its content, not where it lives or which torrent references it.

2. **Disk paths are just locations.** Multiple paths can point to the same content-addressed file (hardlinks, copies, mounts). A path might contain a complete file, a partial file, or even be empty. btdefrag tracks all known locations for a file.

3. **Torrents are views into files, not the other way around.** A torrent is just a metadata structure that describes a set of files and their piece hashes. btdefrag uses torrents to discover which pieces of a file are needed and to advertise available pieces to the network. A torrent does not "own" files — it references them.

4. **Pieces can be sourced across torrents.** If torrent A and torrent B both contain the same file, btdefrag can combine pieces from both to assemble the complete file. The network doesn't know or care that our pieces came from multiple sources.

5. **"Stopping a torrent" means stopping tracker announcements for that torrent's view.** It does NOT mean we stop sharing the underlying files. If a file is referenced by other active torrents, those pieces remain available. A torrent with zero available pieces is still valid — it simply has nothing to announce yet.

6. **The long-term direction is to hide torrents entirely.** The user-facing concept should be "I have these files, share them" — torrents are an implementation detail of the BitTorrent protocol, not something the user should need to manage directly.

### What this means for implementation

- Never gate operations on "does this torrent have pieces." A torrent can exist with zero pieces.
- Never treat a torrent as the unit of start/stop. Files are started/stopped; torrents are a consequence.
- When building UI, center it on files and paths, not torrents. Torrent info is secondary context.
- File resolution works across torrent boundaries — two torrents referencing the same file content should share piece data.
- Do not assume 1:1 relationships anywhere. Files↔paths, files↔torrents, paths↔torrents are all many:many.

## Build & Test

```bash
cargo build --package btdefrag-server
cargo test --package btdefrag-server -- db::own::tests   # detach/lifecycle tests
cargo test --package btdefrag-server                      # all server tests
```

## Data Model

```
disk paths (file_locations) →many:1→ files (managed_files) ←many:many→ torrents (torrent_memberships)
```

- `torrent_files.disk_path` is the authoritative source for "where to read piece data"
- `file_locations` tracks all known disk paths for a managed file
- `torrent_memberships` links a managed_file to a torrent's file entry

## Lifecycle Invariants

- A `file_location` means "this content exists at this disk path." Removing it means btdefrag no longer tracks that path.
- A `managed_file` with 0 `file_locations` is orphaned and must be deleted.
- A `torrent_membership` links a managed_file to a torrent file entry. If the managed_file is deleted, the membership cascades away.
- `torrent_files.disk_path` must be kept in sync: set on attach/resolve, cleared on detach, rerouted when alternative locations exist.
- `get_torrent_layout` must only return disk paths reachable through `torrent_files.disk_path` or live memberships — never via fuzzy/LIKE matching on file_locations.
- After detach: if a file_location has no remaining torrent_memberships across any torrent, it should be removed. If its managed_file has no remaining locations, the managed_file should be removed.
- Torrent state "seeding" requires at least one piece with `have=1`. If all pieces are invalidated, state must transition to "registered".

## Web UI Rules

- **All HTML must be generated via `bluth::Element` derive structs.** Never write raw HTML strings, `format!("<div>...")`, or string-concatenated markup. Every UI element gets its own struct with `#[derive(Element)]`.
- Use `#[attr(...)]` for HTML attributes (classes, ids, data attributes).
- Use `#[element]` fields for child content.
- The web UI is file-centric — torrent info is secondary context. There are no torrent-level start/stop actions.

## Operation Contracts

- **attach**: resolves files → creates memberships → sets disk_path → verifies pieces → seeds
- **detach**: removes memberships → clears disk_path → removes orphaned locations/files → invalidates pieces → updates state

## BEP Reference Specs

The `bittorrent.org/` submodule contains the full BEP specification documents (`.rst` and `.html`). Always read the relevant `bittorrent.org/beps/bep_NNNN.rst` before implementing or testing a BEP — the specs contain edge cases and format details that are easy to miss.

## Protocol Types

Protocol primitives should be proper value types in `protocol/`, not raw byte arrays scattered across the codebase:

- `protocol::peer_id::PeerId` — BEP 20 peer ID (wraps `[u8; 20]`, has `generate()` and `identify_client()`)
- `protocol::handshake::Handshake` — BEP 3 handshake with BEP 10 extension bit and BEP 6 fast extension bit
- `protocol::extensions::ExtensionHandshake` — BEP 10 bencoded handshake (m dict, p, v, yourip, reqq, etc.)
- `protocol::extensions::PeerExtensionMap` — remote peer's name→ID mapping (additive updates, ID 0 disables)
- `protocol::extensions::LocalExtensionMap` — our ID→name mapping (populated when adding ut_metadata, ut_pex, etc.)

When adding a new BEP, create a dedicated type in the appropriate module based on what the BEP describes:

- **Wire-format primitives** (peer messages, handshakes, IDs) → `protocol/` with `From<[u8; N]>` / `Into<[u8; N]>` for interop with raw arrays.
- **Tracker-layer logic** (announce strategies, scrape, UDP protocol) → `tracker/`
- **Torrent metadata logic** (piece mapping, file layout) → `torrent/`

Migration of existing call sites to the new type can be incremental.

### BEP 12 Multitracker (implemented)

`tracker::announce_list::AnnounceList` — tiered announce list with BEP 12 semantics (tier-sequential processing, within-tier shuffling, success-to-front reordering). Uses CQRS pattern: queries (`iter_urls`, `tier_urls`) for reading state, `apply(AnnounceOutcome)` for mutations.

**Fully wired**: `SwarmManager` and `LeechingSwarmManager` accept `AnnounceList` directly. Their `announce_all()` methods iterate URLs in BEP 12 tier order and feed back `AnnounceOutcome::Success`/`Failure` events to update tier ordering. The database stores tiers as `Vec<Vec<String>>` JSON (with backward-compatible parsing of the legacy flat `Vec<String>` format). The coordinator and download coordinator construct `AnnounceList::from_tiers()` when building managers.

## BEP 6 Fast Extension (implemented)

`protocol::fast_extension::AllowedFastSet` — deterministic allowed fast set generation per BEP 6 algorithm (SHA-1 chain, IP /24 masking, mod num_pieces). Uses CQRS pattern: `generate()` command, `contains()`/`pieces()` queries.

Wire messages (`HaveAll`, `HaveNone`, `SuggestPiece`, `RejectRequest`, `AllowedFast`) are in `PeerMessage`. Handshake negotiation via `reserved[7] & 0x04`. `PeerConnection` handles:
- Sending `HaveAll`/`HaveNone` instead of `Bitfield` when appropriate (all/no pieces + fast extension negotiated).
- Rejecting requests with `RejectRequest` instead of silent drop when choking.
- Serving allowed-fast pieces despite choke state.
- Rejecting pending non-allowed-fast requests on choke.

**Integration seam**: `Handshake::supports_fast_extension()` is checked but `peer_supports_fast_extension` must be propagated from the handshake through `IncomingPeer`/connectors into `PeerConnection` — currently defaults to `false` in production constructors. `AllowedFastSet::generate()` needs the peer's IP and torrent infohash, which are available at connection setup but not yet wired to automatically send `AllowedFast` messages on connect.

## BEP 10 Extension Framework (implemented)

BEP 10 is fully wired end-to-end. When adding a new extension (ut_metadata, ut_pex, etc.):

1. **Register the extension in `LocalExtensionMap`**: add an entry to `id_to_name` in `Default` impl (pick a stable u8 ID). This automatically advertises it in the outgoing handshake `m` dict.
2. **Handle incoming messages in `PeerConnection::handle_extended()`**: the `ext_id > 0` branch already looks up `local_extensions.name_for(ext_id)` — add a match arm for the new name.
3. **Send outgoing extension messages**: use `peer_extensions.id_for("ut_metadata")` to get the remote peer's assigned ID, then send `PeerMessage::Extended { ext_id, payload }`.
4. **Add a `PeerEvent` variant** if the swarm layer needs to react (e.g., metadata pieces, PEX updates).
5. **Tests**: extension encode/decode goes in `protocol/extensions.rs`; state machine behavior goes in `protocol/peer.rs` using `new_test_*_with_extensions()` constructors.

Key invariants:
- Extension IDs are per-peer and per-direction. Use `PeerExtensionMap` for IDs *to send*, `LocalExtensionMap` for IDs *we receive*.
- Subsequent handshakes are additive (per BEP 10 spec). `PeerExtensionMap::update()` handles this.
- Unknown ext_ids are logged and ignored — never disconnect.

## BEP 47 Padding Files and Extended File Attributes (implemented)

`torrent::file_attributes::FileAttributes` — parses the `attr` field from torrent file entries. Attribute characters: `p` (padding), `h` (hidden), `x` (executable), `l` (symlink).

Uses a two-layer parsing pattern for `lava_torrent` extension data:
1. `from_attr_elem(Option<&BencodeElem>)` — parses raw bencode, handles both `String` and `Bytes` variants, returns defaults on missing/wrong type.
2. `from_lava_file(&lava_torrent::torrent::v1::File)` — extracts `extra_fields["attr"]` and delegates to `from_attr_elem`.

This pattern (raw bencode parser + lava_torrent convenience wrapper) should be reused for any future BEP that adds fields to torrent file entries via `extra_fields`.

Padding files produce zeros in `PieceReader::read_range_sync` — no disk file is opened. The `is_padding` flag flows from `FileAttributes` through `TorrentFileMeta` into `LayoutFile` and the `torrent_files` DB table.

## Adding New Enum Variants (PeerMessage, PeerEvent, ManagerCommand)

Adding a variant to any of the core enums causes match exhaustiveness errors across multiple files. The full ripple:

- **`PeerMessage`**: `protocol/messages.rs` (encode + decode), `protocol/peer.rs` (`handle_message`).
- **`PeerEvent`**: `protocol/peer.rs` (emit site), `swarm/manager.rs` (event match), `swarm/leeching_manager.rs` (event match).
- **`ManagerCommand`**: `protocol/peer.rs` (`run()` command match). Swarm managers construct commands but don't match on them, so no update needed there.

When adding variants for a negotiated feature (BEP 6 fast extension, future DHT/encryption BEPs), the `handle_message` arm should `bail!` if the feature wasn't negotiated — per spec, receiving a feature-gated message without negotiation means the peer MUST close the connection. For swarm manager match arms on new events, log-and-ignore is fine initially; wire up real behavior as a follow-up.

## Adding New Fields to SwarmManager / LeechingSwarmManager

These constructors are called from multiple sites and changes ripple widely:

**`SwarmManager::new()`** is called from `SeedingCoordinator::start_swarm()`, which is called from:
- `resume_all()` (startup resume of seeding torrents)
- `check_inactive_torrents()` → `try_resolve_and_seed()` (promote registered → seeding)
- `add_torrent_load()` (new torrent added)
- `attach_paths()` (files attached to existing torrent)
- `detach_paths()` (bitfield changed, swarm restarted)

**`LeechingSwarmManager::new()`** is called from `MultiSourceDownload::new()`, which is called from:
- `DownloadCoordinator::start_download()` (new download from torrent file)
- `DownloadCoordinator::start_download_from_db()` (new download from DB torrent)
- `DownloadCoordinator::resume_downloads()` (restart in-progress downloads)

When adding a field: update the struct, constructor, and all call sites above. The data typically flows from `TorrentRow` (DB) through the coordinator into the manager constructor. Use raw/serializable types in `TorrentRow` and `DownloadSource`, construct domain types at the manager boundary.

## Adding New Fields to PeerConnection

`PeerConnection` constructors propagate through the swarm layer. When adding a field:

1. Add to the struct and both `TcpStream` constructors (`new`, `new_leeching`).
2. Add to all `#[cfg(test)]` constructors (`new_test_seeding`, `new_test_leeching`, and any `_with_extensions` variants). Use sensible defaults (false/None) for backward compat in existing test helpers.
3. Update `SwarmManager::handle_incoming_peer` and `LeechingSwarmManager::handle_incoming_peer` + the spawned outbound connect in `connect_to_new_peers`.
4. If the field comes from the handshake, update `IncomingPeer` struct, `listener.rs` (incoming), and `connector.rs` return type (outbound).

## Protocol Testing Patterns

Protocol code that touches the network is generified over `AsyncRead + AsyncWrite` so tests use `tokio::io::duplex()` instead of real TCP. When adding new BEP implementations:

- **Wire-level codecs** (like `PeerCodec`): test encode/decode directly on `BytesMut` — no async, no network.
- **Handshake / framed connections**: use `tokio::io::duplex()` with the generic read/write methods.
- **`PeerConnection`**: generic over stream type (`PeerConnection<S = TcpStream>`). Use `new_test_seeding()` / `new_test_leeching()` constructors with `DuplexStream` + `mpsc` channels to test state machine behavior without a real peer. Use `_with_extensions` variants when testing BEP 10+ features.
- **Outbound connectors / listeners**: use `TcpListener::bind("127.0.0.1:0")` as a mock peer for integration tests that need real TCP (handshake verification, self-connection rejection, etc.).
- **Tracker pure functions** (`build_announce_url`, `parse_compact_peers`, `parse_announce_response`): test in-module since they're private. `serde_bencode::value::Value::Dict` takes `HashMap<Vec<u8>, Value>`, not `BTreeMap`.
- **BEP 10 extension handshake/messages**: test encode/decode in `protocol/extensions.rs` with `#[test]`. Test state machine behavior (handshake sent/received, events emitted, unknown IDs tolerated) in `protocol/peer.rs` with `#[tokio::test]`.
- **Pure logic / value types** (like `PeerId`): test with `#[test]` (not `#[tokio::test]`) since they don't need async. Split tests into command-side (generation/encoding) and query-side (parsing/decoding) sections.
- **Multi-format specs**: when a BEP defines overlapping formats (e.g., BEP 20 Azureus vs Shadow vs Opera), test each format explicitly and verify that more-specific formats are tried before more-general ones.
- **Bencode construction in tests**: use `serde_bencode::value::Value::Dict(HashMap<Vec<u8>, Value>)` to build test payloads, then `serde_bencode::to_bytes()` to serialize. Keys are `b"key".to_vec()`, strings are `Value::Bytes(b"str".to_vec())`, ints are `Value::Int(n)`.
- **Deterministic test constructors**: when a type randomizes on construction (e.g., shuffling), provide a `#[cfg(test)]` constructor that skips randomization (e.g., `from_tiers_unshuffled`). This keeps tests deterministic while production code shuffles per spec.
- **Feature-flag test helpers**: rather than creating constructor variants for every feature combination (`_with_extensions_and_fast`, etc.), create a base peer with `make_seeding_peer()` / `make_leeching_peer()` then mutate the feature flag fields directly (e.g., `peer.peer_supports_fast_extension = true`). Keep dedicated `make_*_with_fast_extension()` helpers in the test module for readability when a feature needs more than one field set.
- **Storage / disk-IO tests**: use `tempfile::tempdir()` (already a dev-dep) for real files. Build `LayoutFile` values directly — use `is_padding: true` with an empty `disk_path` for padding files, or write content with `std::fs::File::create` + `write_all` for real files. Test `read_range_sync` (private, in-module) directly for piece reader logic.
- **lava_torrent test file construction**: `lava_torrent::torrent::v1::File { length, path: PathBuf::from("..."), extra_fields: Some(HashMap) }`. Extension fields use `HashMap<String, BencodeElem>` (note: `String` keys, not `Vec<u8>` — unlike `serde_bencode::Value::Dict`).

## Torrent Metadata Extraction Pattern

Torrent metadata fields (from `lava_torrent::torrent::v1::Torrent`) are extracted in **two independent locations** that must stay in sync:

1. `swarm/coordinator.rs` — `add_torrent_load()` for seeding
2. `swarm/download_coordinator.rs` — `start_download()` for downloading

When a BEP adds or changes how a torrent metadata field is interpreted (e.g., BEP 12 changed `announce_list` from flat-dedup to tier-preserving, BEP 47 added `attr` parsing), **both extraction sites must be updated**. Search for the field name across both coordinators to find all sites.

Fields extracted today: `announce`, `announce_list` (BEP 12 tiers), `pieces`, `piece_length`, `files`/`length`/`name`, `extra_fields["attr"]` (BEP 47).

## Data Flow: Torrent Metadata → DB → Swarm Managers

New BEP data that needs to survive across restarts follows this path:

1. **Extract** from `lava_torrent` in coordinator (raw data)
2. **Store** in SQLite via `db/own.rs` (JSON or typed column in `torrents` table)
3. **Load** via `TorrentRow` fields in `get_torrent_info()` / `get_seeding_torrents()` / `get_inactive_torrents()`
4. **Construct** domain type at the manager boundary (e.g., `AnnounceList::from_tiers()`)
5. **Pass** to `SwarmManager::new()` or `LeechingSwarmManager::new()`

When changing a DB column's JSON format, provide backward-compatible parsing in the deserializer (see `parse_tracker_urls` handling both `Vec<Vec<String>>` and legacy `Vec<String>`). The API layer (`api/mod.rs`) and web UI (`web/pages/`) may need to flatten or adapt the new structure for display — they consume `TorrentRow` directly.

The `DownloadSource` struct in `multi_source.rs` carries per-source metadata to `LeechingSwarmManager`. When adding a new field that differs per-torrent (like tracker tiers), add it to `DownloadSource` and construct the domain type in `MultiSourceDownload::new()`.

## CQRS Pattern for Stateful BEP Types

When a BEP type accumulates state from protocol events (tracker responses, peer messages, DHT replies), prefer a command/query split:

- **Queries** return current state without mutation (`iter_urls()`, `tier_urls()`, `is_empty()`).
- **Commands** accept domain events and update internal state (`apply(AnnounceOutcome)`).

This keeps mutation explicit and testable — tests construct the type, apply a sequence of events, then assert on query results. See `AnnounceList` (BEP 12) as the reference implementation.

## Dependency Notes

- **rand 0.9**: use `rand::rng()` (not the deprecated `thread_rng()`). `SliceRandom::shuffle(&mut rng)` for in-place shuffle.
- **lava_torrent 0.11**: used directly, no wrapper types. Piece hashes require manual unwrap: `h.copy_from_slice(&p[..20])`. Fields: `announce`, `announce_list`, `pieces`, `piece_length`, `files`, `length`, `name`. Extension data lives in `File::extra_fields: Option<HashMap<String, BencodeElem>>` — note `String` keys (not `Vec<u8>`).
- **serde_bencode 0.2**: `Value::Dict` takes `HashMap<Vec<u8>, Value>` (not `BTreeMap`).
