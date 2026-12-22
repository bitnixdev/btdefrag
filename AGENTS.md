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

## Design Principle: Elegant Objects in Rust

Apply [Elegant Objects](https://www.elegantobjects.org/) (EO) strictly to the domain core (files, locations, torrents, pieces, swarms). Stay idiomatic and data-oriented at the edges (CLI parsing, serde wire/config types, FFI, hot loops).

| EO rule | Rust application |
|---|---|
| No `null` | `Option<T>` / `Result<T, E>`. No sentinels (`-1`, `""`, `0` for missing). |
| Immutable objects | Take `&self` and return new values (`fn with_x(self, x) -> Self`). Avoid `&mut self` in public domain APIs. |
| Constructors only assign | `new()` only stores inputs — no I/O, parsing, or fallible work. Do work lazily in methods. Secondary constructors (`From`, `TryFrom`, `from_*`) delegate to `new`. |
| No getters/setters | Private fields. Expose behaviour (`torrent.verify(&disk)`), not data (`torrent.pieces()`). |
| No "-er" names | Name what a type *is*, not what it does: `ParsedTorrent`, `FragmentedFile` (not `TorrentParser`, `DefragManager`, `PieceHandler`). |
| Interfaces for public types | Public domain types implement a trait; callers depend on `impl Trait` / `&dyn Trait`. |
| Decorators over inheritance | Wrap `T: Trait` and implement the same trait (`BufReader<R>`, iterator adapters, `tower` layers). |
| Small objects | Aim for ≤4 fields and one job. Prefer newtypes (`PieceIndex(u32)`, `InfoHash([u8; 20])`). |
| No utility modules | No `utils::compute_x` grab-bags; model the concept as a type (`Checksum::new(bytes).value()`). |
| Declarative and lazy | Compose an object tree, evaluate at the edge. |
| Fail fast | Propagate typed errors with `?` and wrap context (`thiserror`/`anyhow`); never silently swallow errors. |
| Fakes, not mocks | Hand-written fakes (`FakeDisk: Disk`) next to the trait. No mocking frameworks. |
| No ORM / DTO layers | Domain objects talk to storage directly (`SqlTorrent { id, pool }`) rather than passing plain records through repository/service layers. |

```rust
trait Bytes {
    fn read(&self) -> io::Result<Vec<u8>>;
}

struct FileBytes { path: PathBuf }                       // primary object
struct Cached<B> { origin: B, cell: OnceCell<Vec<u8>> }  // decorator
struct Verified<B> { origin: B, hash: Sha1 }             // decorator

let bytes = Verified::new(Cached::new(FileBytes::new(path)), hash);
bytes.read()?;
```

Rust adaptations:
- **Enums & `match`**: use enums for closed data sets (messages, events) and traits for open behaviour. Never downcast with `Any`.
- **Caching**: interior mutability (`OnceCell` / `OnceLock`) is allowed when invisible externally.
- **Decorator cost**: use generics on hot paths, `dyn` at boundaries, and `impl Trait` returns to hide nesting.
- **Edge data**: serde config/wire structs may have `pub` fields; convert them to behavioural objects at the boundary.
- **Async traits**: keep async layers thin to avoid object-safety / `Send` friction.
- **Builders**: consume `self` and return `Self` — never mutate behind `&mut`.
- **Free functions**: small, pure, private module helpers are fine; enforce EO on public APIs and domain types.

Priorities when rules conflict: **(1)** naming, **(2)** decorators over traits, **(3)** fakes over mocks.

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

## Protocol & BEPs

Always read `bittorrent.org/bep_NNNN.rst` before implementing or changing a BEP. Put spec logic and tests in `btdefrag-server/src/bep/bep_NNNN.rs` (or directory) and index it in `btdefrag-server/src/bep/mod.rs` (all 47 non-deferred BEPs are indexed there).

Model protocol interactions in `spec/*.spock` before editing Rust, and verify with `nix develop -c check-beps` (driver tests live in `btdefrag-server/tests/spock`).

Module ownership:
- `protocol/peer.rs` — connection I/O and negotiated message dispatch
- `tracker/` — tracker transport dispatch (HTTP/UDP) and tiered announces
- `torrent/` — version/identity selection and cross-torrent file comparison
- `swarm/` — coordination with storage, persistence, and peer lifecycles

Key protocol invariants (full list in `.agents/invariants.json`, `INV-001`–`INV-008`):
- **Identity & hybrids (`INV-001`)**: preserve raw `info` dict bytes; authenticate hybrids against both supplied digests and abort on disagreement; preserve the negotiated wire topic across discovery, PEX, cache, and restart. Pure v2 aligns each nonempty file to a piece boundary (`TorrentLayout::from_resolved` excludes gaps); hybrids use v1 wire identity, explicit BEP 47 padding, and SHA-1 pieces while retaining v2 hash exchange; `pieces_root` is stable across piece lengths. Parse file attributes via `FileProperties` and rely on piece verification for integrity.
- **Private isolation & retry state (`INV-002`, `INV-007`)**: `Discovery` (`bep_0027`) gates all public discovery; once authenticated as private, keep one active tracker at a time and complete revocation of prior peer sockets, pending handshakes, and queued work before announcing to its replacement; never leak passkeys in logs, errors, or API/UI output. Keep progress, transport permissions, and retry deadlines with their live swarm and source, and honor requested backoff.
- **Live reads & withdrawals (`INV-003`, `INV-004`)**: authenticate complete pieces before crediting reused bytes; recheck live seed view and file boundaries when serving peer blocks or HTTP seeds; withdraw/retire obsolete offers and settle each accepted FAST/v2 request once.
- **DHT & signed feeds (`INV-005`, `INV-006`)**: bind each DHT transaction, token, reply, and advertised port to its originating socket; bind feed revisions to the authorized publisher and explicit `so` file selection, refusing stale/invalid updates without advancing cursors or widening selections, and promote local publications only after storage acknowledgement.
- **Atomic registration (`INV-008`)**: register torrent identity, listener, local hints, webseeds, and pending files in one transaction (`OwnDb::register_torrent` or a download transaction; `upsert_torrent` is test-only), preserving prior state on failure.
- **Guardrails**: never infer capabilities or trust from BEP 20 peer-ID prefixes; never migrate private, tokenized, or authenticated trackers via BEP 34 DNS; never fetch BEP 38 hinted swarms merely because referenced; direct discovery survives PEX referral withdrawal; keep stored torrent JSON backward compatible.

### Handshake Reserved Bits

| Byte          | Mask   | BEP    | Feature                         |
| ------------- | ------ | ------ | ------------------------------- |
| `reserved[5]` | `0x10` | BEP 10 | Extension protocol              |
| `reserved[7]` | `0x10` | BEP 52 | V2 upgrade on validated hybrids |
| `reserved[7]` | `0x08` | BEP 4  | NAT traversal                   |
| `reserved[7]` | `0x04` | BEP 6  | Fast extension                  |
| `reserved[7]` | `0x02` | BEP 4  | XBT peer exchange               |
| `reserved[7]` | `0x01` | BEP 5  | DHT                             |

## Ripple Patterns

- **`ExtensionHandshake` fields** (~20 sites): `bep_0010.rs` struct + `encode()`/`updated()` (via `PeerExtensionMap::negotiated()`)/`ours()`, test literals (`None`), `PeerEvent::ExtensionHandshake` + `handle_extended()`, and outbound binding on `NegotiatedPeer`/swarm.
- **`AnnounceEvent` variants**: `as_str()`, `From<AnnounceEvent> for u32` in `bep_0015/transaction.rs` (`0` if undefined in BEP 15), and event selection in `tracker/mod.rs`.
- **Peer enums**: `PeerMessage` (`bep_0003/messages.rs` + `protocol/peer.rs::handle_message`), `PeerEvent` (`peer.rs` + `swarm/seeding.rs` + `swarm/leeching.rs`), `PeerCommand` (`peer.rs::run()`). Gate handlers on negotiated capabilities, ignore unknown extension IDs, and add both a wire test and a host-level behavior test for new messages.
- **New BEP 10 extension**: implement `ExtensionMessage`, register nonzero local ID via `LocalExtensionMap::with` (restrict offers to permitted swarms), handle in `PeerConnection::handle_extended()`, send via `PeerExtensionMap::frame()`, add `PeerEvent` if needed. IDs are per-peer, per-direction (`PeerExtensionMap` = send, `LocalExtensionMap` = receive); incremental handshakes preserve omitted assignments and ID `0` disables/removes an extension.
- **Swarm fields**: `TorrentRow`/`DownloadSource` (raw DB types) → catalog (`SeedCatalog::start_swarm` / `SwarmPool::join`) → domain types at swarm boundary.
- **`torrents` table column**: migration → `TorrentRow` → `torrent_row_from_db()` → **every `torrent_row_from_db` caller** in `db/own.rs` (including `get_torrent_info_by_wire_hash`; missing one fails at runtime) → `db/own/registration.rs` seed/download statements + `Registration::persist` (production code uses `OwnDb::register_torrent` or a download transaction) → test-only `upsert_torrent`. Nullable columns use `COALESCE(EXCLUDED.col, torrents.col)` in `ON CONFLICT`.
- **`PeerConnection` fields**: `NegotiatedPeer::new(...).on(...)`, `SwarmPeer::seeding`/`leeching`, and `test_peer` helper. Keep inbound/outbound negotiation consistent.
- **`AnnounceResponse` fields**: `bep_0003/http.rs::from_http()` (`#[serde(rename = "...")]` for spaced keys; `Option<Value>` for binary fields), `Transaction::receive()` in `bep_0015/transaction.rs`, `tracker/mod.rs` / swarm loops, HTTP + UDP tests.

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
