# AGENTS.md — btdefrag

## Core Model (Not a Traditional BitTorrent Client)

btdefrag is a **file-centric, content-addressable storage system** using BitTorrent as a transport:

1. **Files are primary.** Identity is content SHA-256, not path or torrent.
2. **Disk paths are locations.** Many paths (complete, partial, or empty) can point to one managed file.
3. **Torrents are views.** A torrent references files and piece hashes; it does not own them.
4. **Pieces cross torrent boundaries.** Identical files in different torrents share piece data.
5. **Stopping a torrent stops its view.** Other active torrents referencing the same files keep sharing. Zero-piece torrents are valid.
6. **Long-term direction:** hide torrents behind file-level UX.

Implementation rules:
- Never gate operations on "torrent has pieces" or treat torrents as the unit of start/stop.
- Center UI on files and paths; torrent details are secondary context.
- Never assume 1:1 relationships (files↔paths, files↔torrents, paths↔torrents are many:many).

Before designing, editing or reviewing Rust code and tests, read [Design Principle: Elegant Objects in Rust](docs/rust-design.md).

## Build & Test

```sh
cargo build --package btdefrag-server
cargo test --package btdefrag-server -- db::own::tests
cargo test --workspace
nix develop -c check-beps   # Spock fmt/lint/exact checks, trace replays, coverage
```

## Data Model & Lifecycle Invariants

```
file_locations (paths) →many:1→ managed_files ←many:many→ torrents (via torrent_memberships)
```

- `torrent_files.disk_path` is authoritative for piece reads; keep it synced on attach/resolve, cleared on detach, rerouted when alternative locations exist.
- `get_torrent_layout` must only return paths reachable via `torrent_files.disk_path` or live memberships — never fuzzy/LIKE matching on `file_locations`.
- Removing a `file_location` untracks that path. A `managed_file` with 0 locations is orphaned and must be deleted (cascading its `torrent_memberships`).
- On detach: delete any `file_location` with no remaining memberships across any torrent, then delete any orphaned `managed_file`.
- Torrent state `"seeding"` requires at least one piece with `have=1`; if all pieces are invalidated, transition to `"registered"`.

Operation contracts:
- **attach**: resolve files → create memberships → set `disk_path` → verify pieces → seed
- **detach**: remove memberships → clear `disk_path` → prune orphaned locations/files → invalidate pieces → update state

## Web UI Rules

- Rune WASM app (`btdefrag-ui`) using shared JSON DTOs (`btdefrag-web-types`) over HTTP + SSE.
- `btdefrag-server` serves JSON reads (`GET /api/dashboard`, `GET /api/torrents/{hash}`), invalidation SSE (`GET /api/events` emitting `event: data_changed`), and JSON mutations returning shared outcome DTOs (usually `ActionOutcome`, plus `AddMagnetOutcome` and `UploadTorrentOutcome`).
- Asset lookup order: `--ui-dir` / `BTDEFRAG_UI_DIR` → embedded `BTDEFRAG_UI_DIST` (`build.rs`) → `503 Service Unavailable`. Serve all UI assets with `Cache-Control: no-cache` and `ETag`.
- File-centric UI with one narrow seed-only exception: torrent-level `Start seeding` / `Stop seeding` manage a torrent's seeding view independently of downloads, alongside file-level `Pause` / `Resume` and download `Cancel`.

## Protocol changes

Before protocol, peer, discovery, tracker, swarm, storage verification or registration work, read [Protocol & BEPs](docs/protocol.md).

Model protocol interactions in `spec/*.spock` before editing Rust. Read the relevant BEP first and run `nix develop -c check-beps` afterward.

Before changing handshake, extension, peer, announce or swarm types, or the torrents schema, read [Ripple Patterns](docs/ripple.md).

## Architecture & Testing Patterns

- **Stateful protocols**: split pure state machine (`apply(Event) -> Vec<Action>`, CQRS queries/commands) from async I/O host (see `MetadataDownload`, `IterativeLookup` + `DhtNode`).
- **Background actors**: `FooNode` (owns resource, `!Clone`) + `FooHandle { tx }` (`Clone + Send`) + `FooCommand` (with `oneshot` reply). `run()` uses `select!` over cancel, socket, commands, timers.
- **Wire & peer tests**: test codecs sync on `BytesMut`; peer state with `test_peer` (`DuplexStream` + `mpsc`); extension tests follow 4-step handshake (read ours → send theirs → consume `PeerEvent::ExtensionHandshake` → exchange messages).
- **Async/UDP tests**: `#[tokio::test(start_paused = true)]` with `tokio::time::Instant` (never `std::time::Instant`); `UdpSocket::bind("127.0.0.1:0")` with `timeout()` and `>=128`-byte buffers; `start_with_socket()` + `CancellationToken`; `#[cfg(test)]` deterministic constructors.
- **Shared types**: place cross-variant types in parent modules (e.g., `tracker/mod.rs`), not inside a single BEP module.

## Dependency Notes

- **rand 0.9**: `rand::rng()` (not `thread_rng()`); `SliceRandom::shuffle(&mut rng)`.
- **sha-1 / sha2**: `sha1` for BitTorrent (pieces, DHT tokens, BEP 6); `sha2` for content identity (SHA-256).
- **serde_bencode 0.2**: `Value::Dict` takes `HashMap<Vec<u8>, Value>` (not `BTreeMap`).
