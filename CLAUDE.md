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
- `protocol::handshake::Handshake` — BEP 3 handshake with BEP 10 extension bit

When adding a new BEP, create a dedicated type in `protocol/` if the BEP introduces a wire-format primitive. Implement `From<[u8; N]>` / `Into<[u8; N]>` for interop with code that still uses raw arrays. Migration of existing call sites to the new type can be incremental.

## Protocol Testing Patterns

Protocol code that touches the network is generified over `AsyncRead + AsyncWrite` so tests use `tokio::io::duplex()` instead of real TCP. When adding new BEP implementations:

- **Wire-level codecs** (like `PeerCodec`): test encode/decode directly on `BytesMut` — no async, no network.
- **Handshake / framed connections**: use `tokio::io::duplex()` with the generic read/write methods.
- **`PeerConnection`**: generic over stream type (`PeerConnection<S = TcpStream>`). Use `new_test_seeding()` / `new_test_leeching()` constructors with `DuplexStream` + `mpsc` channels to test state machine behavior without a real peer.
- **Outbound connectors / listeners**: use `TcpListener::bind("127.0.0.1:0")` as a mock peer for integration tests that need real TCP (handshake verification, self-connection rejection, etc.).
- **Tracker pure functions** (`build_announce_url`, `parse_compact_peers`, `parse_announce_response`): test in-module since they're private. `serde_bencode::value::Value::Dict` takes `HashMap<Vec<u8>, Value>`, not `BTreeMap`.
- **BEP 10 extensions**: the handshake extension bit is set and `supports_extensions()` exists, but no extension messages are implemented yet. Extension message tests will go in `protocol/extensions.rs`.
- **Pure logic / value types** (like `PeerId`): test with `#[test]` (not `#[tokio::test]`) since they don't need async. Split tests into command-side (generation/encoding) and query-side (parsing/decoding) sections.
- **Multi-format specs**: when a BEP defines overlapping formats (e.g., BEP 20 Azureus vs Shadow vs Opera), test each format explicitly and verify that more-specific formats are tried before more-general ones.
