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

- The web UI is a **Rune WASM app** (`btdefrag-ui`) consuming shared JSON DTOs from `btdefrag-web-types` over HTTP + SSE.
- `btdefrag-server` exposes JSON read endpoints (`GET /api/dashboard`, `GET /api/torrents/{hash}`), an invalidation SSE stream (`GET /api/events` emitting `event: data_changed`), and JSON mutation endpoints returning `ActionOutcome`.
- UI assets are served from `--ui-dir` / `BTDEFRAG_UI_DIR` first, then embedded `BTDEFRAG_UI_DIST` assets built by `build.rs`, with a `503 Service Unavailable` stub when neither is present. All UI assets use `Cache-Control: no-cache` with `ETag` revalidation so JS glue and WASM stay in sync.
- The web UI is file-centric — torrent info is secondary context. Storage and sharing remain modeled around files, while the UI exposes a narrow seed-only exception: torrent-level `Start seeding` / `Stop seeding` manage a torrent's tracker/swarm seeding view independently from the download lifecycle, alongside file-level `Pause` / `Resume` and download `Cancel`.

## Operation Contracts

- **attach**: resolves files → creates memberships → sets disk_path → verifies pieces → seeds
- **detach**: removes memberships → clears disk_path → removes orphaned locations/files → invalidates pieces → updates state

## BEP Reference Specs

The `bittorrent.org/` submodule contains the full BEP specification documents (`.rst` and `.html`). Always read the relevant `bittorrent.org/bep_NNNN.rst` before implementing or testing a BEP — the specs contain edge cases and format details that are easy to miss.

## Protocol Types

Put specification behavior and its tests in `btdefrag-server/src/bep/bep_NNNN.rs` or a directory of that name. Register it in `bep/mod.rs`. Keep wire rules, parsing and state transitions on the domain objects that own them. Prefer specific names such as `SeedingSwarm` and `AnnounceTokens`. Use private state, enums and checked construction for invariants.

- `protocol/peer.rs` owns connection I/O and delegates negotiated messages.
- `tracker/` composes tracker transports and tiered announces.
- `torrent/` selects the torrent identity and compares file content across torrents.
- `swarm/` coordinates these objects with storage and persistence.

### Handshake Reserved Bits Registry

| Byte          | Bit mask | BEP    | Feature                                      |
| ------------- | -------- | ------ | -------------------------------------------- |
| `reserved[5]` | `0x10`   | BEP 10 | Extension protocol                           |
| `reserved[7]` | `0x10`   | BEP 52 | V2 upgrade on validated hybrids              |
| `reserved[7]` | `0x08`   | BEP 4  | NAT traversal                               |
| `reserved[7]` | `0x04`   | BEP 6  | Fast extension                               |
| `reserved[7]` | `0x02`   | BEP 4  | XBT peer exchange                           |
| `reserved[7]` | `0x01`   | BEP 5  | DHT                                          |

BEP 29 defines uTP over UDP. Check `bittorrent.org/bep_0004.rst` for the wire allocations.

Run `nix develop -c check-beps` for model formatting, linting, exact Spock searches, Rust tests, trace replays and model-driven tests. The server library is shared by the daemon and the test driver in `btdefrag-server/tests/spock`. Model protocol interactions before editing Rust, reproduce existing failures, and cover cross-BEP boundaries. Each search has a finite scope.

## Implemented BEP Reference

- **BEP 3** — `bep/bep_0003`
  - Types: `Handshake`, `PeerCodec`, `PeerConnection<S>`
  - Fully wired
- **BEP 4** — `bep/bep_0004`
  - `Capabilities` preserves received bits and negotiates the intersection of implemented features.
- **BEP 5** — `bep/bep_0005`
  - Types: `NodeId`, `RoutingTable`, `IterativeLookup`, `DhtNode`/`DhtHandle`
  - Enable with `--dht-listen`. `SwarmRoutes` gives public swarms the DHT handle. Routing contacts are saved and probed again after restart.
- **BEP 6** — `bep/bep_0006`
  - `Capabilities::BASE` advertises FAST. `PeerConnection` sends availability, grants the IPv4 `AllowedFastSet` and tracks replies across choke and cancel.
- **BEP 7** — `bep/bep_0007`
  - `AnnounceSources` limits HTTP and UDP to addresses covered by the peer listener. Keep the same tracker key across address families.
- **BEP 9** — `bep/bep_0009`
  - `MagnetLookup` drives `MetadataDownload` over the negotiated connection. Check every exact topic against the original dictionary. Preserve the successful wire topic across tracker requests, dials and restarts. Treat peer hints as untrusted and stop direct discovery on learning a private flag.
- **BEP 10** — `bep/bep_0010`
  - `PeerExtensionMap` merges incremental remote handshakes. Use the local receive ID to decode and the negotiated remote ID to send. Disabling an extension must invalidate its use.
- **BEP 11** — `bep/bep_0011`
  - `PexState` retains referrals per source. `PexSession` computes timed changes for one connection. A referral retains its source’s wire topic. Direct discovery survives referral withdrawal.
- **BEP 12** — `bep/bep_0012`
  - `TrackerSchedule` owns announce timing. Preserve tier order across successful rounds. A new public tracker can join a live selection without resetting its active round.
- **BEP 14** — `bep/bep_0014`
  - Keep `LocalDiscovery` limited to authenticated public identities on active listener interfaces. Rate-limit each interface and address family independently.
- **BEP 15** — `bep/bep_0015`
  - `UdpTrackerClient` negotiates connection IDs by source and destination and validates transaction IDs on announce and scrape.
- **BEP 16** — `bep/bep_0016`
  - `SuperSeed` tracks redistribution. `Offers` limits each recipient's visible inventory, requests and FAST grants. Skip this policy for incomplete or empty seeds.
- **BEP 17** — `bep/bep_0017`
  - `HttpSeeds` reads outer script URLs. Each `HttpSeed` shares its retry deadline across files. `HttpSeedOrigin` serves public pieces on a separate opt-in listener and rechecks the live seed view after disk reads.
- **BEP 19** — `bep/bep_0019`
  - `WebSeeds` retains outer URL hints independently from the hash-bearing info dictionary. Enabled downloads rotate mirrors and BEP 17 scripts, request contiguous gaps and authenticate complete pieces. Discard a corrupt mirror. Suppress both kinds for private and BEP 30 torrents. Keep HTTP routing under the same anonymous proxy as the trackers.
- **BEP 20** — `bep/bep_0020`
  - Generate an opaque 20-byte `PeerId` using rand. Its Display output is only a client hint. Never infer capabilities or trust from the prefix.
- **BEP 21** — `bep/bep_0021`
  - `SeedStatus` distinguishes partial seeds from downloaders. It owns the `upload_only` handshake and `paused` tracker event. `IncompletePeers` validates optional scrape counts.
- **BEP 23** — `bep/bep_0023`
  - Preserve an expanded tracker's expected peer ID through DNS and `PeerEndpoint` until handshake verification.
- **BEP 24** — `bep/bep_0024`
  - HTTP tracker and BEP 10 observations vote in `ExternalIpConsensus`. Require independent reporters and a majority of unexpired votes per address family.
- **BEP 25** — `bep/bep_0025`
  - Public cache discovery needs explicit consent and external address consensus. Keep its schedule and requests separate from ordinary trackers.
- **BEP 27** — `bep/bep_0027`
  - `Discovery` gates public discovery. `TrackerRegistry` keeps a private swarm on one tracker. `PeerScope` ends old peer I/O at failover.
- **BEP 29** — `bep/bep_0029`
  - `UtpPort` owns the shared UDP listener. Each session routes by source endpoint and receive ID, with a separate LEDBAT window. Swarm handshakes run once over the winning `PeerStream`. Graceful shutdown drains data. Cancellation drops the send queue so a revoked private handshake cannot retry.
- **BEP 30** — `bep/bep_0030`
  - Negotiate `Tr_hashpiece` independently of BEP 52. Check the root before retaining a leaf. Persist validated proofs for local reuse and resumed transfers.
- **BEP 31** — `bep/bep_0031`
  - `RetryPolicy` applies per target and hash set. Persist permanent refusal keys without recording tracker URLs.
- **BEP 32** — `bep/bep_0032`
  - `DhtBindings` opens one actor per configured address. `Want` selects verified referrals. Reply values, tokens, PORT and announcements stay on their own address. BEP 45 requires distinct local IDs even when a remote shares one across families.
- **BEP 33** — `bep/bep_0033`
  - Verify public metainfo before sending a DHT scrape. Merge filters for estimates and distinguish seed announcements from leechers.
- **BEP 34** — `bep/bep_0034`
  - `TrackerPreferences` may repair an eligible public endpoint. Never migrate private, tokenized or authenticated requests.
- **BEP 35** — `bep/bep_0035`
  - Offline `Sign` and `Verify` preserve the raw torrent and signature info. `Trust` allows configured certificates and their direct children. `PinnedOriginator` requires the exact prior certificate before exposing signed update fields. Regular imports still accept unsigned torrents.
- **BEP 36** — `bep/bep_0036`
  - `Subscription` previews a feed or queues public files with explicit output. Keep refresh ownership in the RPC stream. `FeedClient` shares the tracker’s SOCKS policy.
- **BEP 37** — `bep/bep_0037`
  - Route peer, metadata and HTTP(S) tracker traffic through `AnonymousProxy`. Keep UDP, listening sockets for peers and discovery services off. Control services are independently configured.
- **BEP 38** — `bep/bep_0038`
  - Treat `similar` and `collections` as candidate hints. Verify the bytes in the requested layout before linking or copying. Never fetch a hinted swarm merely because it is referenced.
- **BEP 39** — `bep/bep_0039`
  - `Updates` checks explicit local subscriptions through BEP 36 HTTP. Keep the original BEP 35 pin across revisions and persist retirement only after file registration. Reject private torrents before contacting a feed or adding downloads. Keep untrusted outer tracker and web seed URLs out of the queue.
- **BEP 40** — `bep/bep_0040`
  - `PeerPriority` uses confirmed external addresses. Keep direct retries rotating and preserve PEX referral budgets.
- **BEP 41** — `bep/bep_0041`
  - `AnnounceOptions` retains the UDP tracker path and query on announce.
- **BEP 42** — `bep/bep_0042`
  - Use `NodeId::valid_for` for lookup convergence and accepting storage tokens. Each UDP socket learns its own external address from correlated KRPC replies and errors.
- **BEP 43** — `bep/bep_0043`
  - Use `DhtBindings::open_with_mode` on every socket. Mark outgoing queries at the top level and process their replies. Incoming read-only requesters receive service without a routing entry.
- **BEP 44** — `bep/bep_0044`
  - `DhtHandle` handles retrieval, storage and refresh. Sign standard data locally with `Signable` and verify before accepting updates. Respect the value limit as well as the datagram budget.
- **BEP 45** — `bep/bep_0045`
  - `ListenerSet` excludes overlapping DHT sockets. Each address owns its ID, table, transactions and tokens. Stagger matching lookups across addresses. Keep the negotiated local interface for PORT.
- **BEP 46** — `bep/bep_0046`
  - `UpdateSource` authenticates the signed BEP 44 item before advancing the stored sequence for a key and salt. `Updates` owns polling, BEP 50 notifications and hourly refreshes for the lifetime of the RPC. Only public revisions enter the normal magnet selection path. The CLI keeps the Ed25519 seed local.
- **BEP 47** — `bep/bep_0047`
  - `FileProperties` parses file flags, relative symlink targets and SHA-1 hints. Padded ranges contribute known zeros to the v1 digest.
- **BEP 48** — `bep/bep_0048`
  - `Scrape` queries explicit hash sets without announcing. Validate optional BEP 21 counts before reporting partial seeds.
- **BEP 49** — `bep/bep_0049`
  - `CreateFeed` writes the BEP 39 originator and endpoint into the immutable info dictionary. BEP 35 signs that exact dictionary later. RSS registration remains explicit and only adds missing files.
  - `Edition` checks root hints, links and roles. The lookup key takes precedence over embedded update hints. Keep feed items opaque, verify the containing pieces and isolate editions by digest.
- **BEP 50** — `bep/bep_0050`
  - Keep tagged packets in their own routing table and transaction space. Subscribe to the signed key and salt. Poll BEP 44 for missed updates.
- **BEP 51** — `bep/bep_0051`
  - `NodeSample` draws live announcement keys. Preserve complete hashes under the packet limit. `Sampling` enforces endpoint retry deadlines even if callers disconnect.
- **BEP 52** — `bep/bep_0052`
  - Types: `MerkleVerification`, `V2TorrentInfo`, `TorrentVersion`, `VerificationPlan`, `HashRequest`/`Hashes`/`HashReject`
  - Hybrids can upgrade the handshake and verify both digests. A disagreement aborts the download. V2 requires correlated replies even without FAST. Pure v2 downloads restore verified layers and aligned piece grids. DHT lookups use 20-byte wire hashes.
- **BEP 53** — `bep/bep_0053`
  - `FileSelection` coalesces ranges before expansion. `MagnetDownload` registers pending regular files in one transaction. Preserve original indices when filtering synthetic entries. `Resumption` authenticates and shares one layout per torrent on restart. `SwarmPool` shares a peer session per route. Each output reserves every participating session in a stable order. `Pieces` processes the final block and any later withdrawal in order.
- **BEP 54** — `bep/bep_0054`
  - Each connection watches the current `SeedView`. On detach, revoke availability or retire the connection. Reject reads crossing revisions before returning data from an old path.
- **BEP 55** — `bep/bep_0055`
  - Introduce only public endpoints in the same swarm. Use the observed uTP endpoint for referrals and keep simultaneous dials deterministic.

Use `FileProperties` with the original bencoded fields for both v1 and v2 files. Preserve raw info bytes for identity. Treat attributes as metadata and use piece verification for integrity.

BEP 52 assigns each nonempty file its own pieces. For v2-only torrents, `TorrentLayout::from_resolved` aligns the next file and excludes the gap from reads, hashes and tracker byte counts. Hybrids use the explicit BEP 47 padding in their v1 file list. A file’s `pieces_root` stays the same across torrents even when their piece lengths differ.

## Ripple Patterns

These are the most common change patterns when implementing BEPs. They save significant debugging time.

### Adding Fields to `ExtensionHandshake`

~20 sites to touch. The full ripple:

1. `bep/bep_0010.rs` struct — add `pub field_name: Option<Type>`
2. `encode()` / `decode()` — add serialization
3. `ours()` — add parameter if outgoing. Boolean toggles: `bool` → `Some(true)` / `None`
4. All struct literals in tests (~15 across `bep_0010.rs` and `peer.rs`) — use `None` for unrelated tests
5. `PeerEvent::ExtensionHandshake` — add field, map from `hs.field_name` in `handle_extended()`
6. Bind outbound features on `NegotiatedPeer` and the swarm network. Exercise the negotiated map for seeding and leeching.

### Adding Variants to `AnnounceEvent`

1. `as_str()` — HTTP query string value, or `None` if omitted
2. `to_udp_event_id()` — BEP 15 integer code (use `0` if BEP doesn't define one)
3. Swarm announce loops — conditional override logic in `announce_all()`

### Adding Enum Variants (PeerMessage, PeerEvent, PeerCommand)

- **`PeerMessage`**: `bep/bep_0003/messages.rs` (encode + decode), `protocol/peer.rs` (`handle_message`)
- **`PeerEvent`**: `protocol/peer.rs` (emit), `swarm/seeding.rs` + `swarm/leeching.rs` (match)
- **`PeerCommand`**: `protocol/peer.rs` (`run()` match only)

Check the negotiated capabilities before handling gated messages, including PORT. Unknown extension IDs are ignored. A new message needs both a wire test and a host-level behavior test.

### Adding Fields to SeedingSwarm / LeechingSwarm

`SeedCatalog::start_swarm()` accepts a `SeedSource` from an import or a stored torrent. `VerifiedSeed::start()` publishes a checked view for peer and HTTP reads. `ActiveSwarm` propagates file withdrawals and cancels its route.

**`LeechingSwarm::new()`** runs in `SwarmPool::join()` when no live session matches the source and its discovery policy.

Data flows: `TorrentRow` (DB) → catalog → swarm constructor. Raw types in `TorrentRow`/`DownloadSource`, domain types at the swarm boundary.

### Adding a Column to the `torrents` Table

Keep the schema, reads and both registration paths in sync.

1. Migration file in `migrations/`
2. `TorrentRow` struct
3. `torrent_row_from_db()` — extend tuple type
4. All 4 SELECT queries (`get_seeding_torrents`, `get_inactive_torrents`, `get_all_torrents`, `get_torrent_info`) — missing one = runtime error, not compile error
5. Add the column to the seed and download statements in `db/own/registration.rs`, including conflict handling. Bind values from the parsed `Metainfo` in `Registration::persist`.
6. Keep the synthetic legacy rows in the test-only `upsert_torrent` fixture aligned. Production code uses `OwnDb::register_torrent` or a download transaction.

Nullable columns: use `COALESCE(EXCLUDED.col, torrents.col)` in ON CONFLICT (see `info_dict`).

### Adding Fields to PeerConnection

1. `NegotiatedPeer::new` binds the stream, address, peer ID and handshake. `on` selects the local network and listening port.
2. `SwarmPeer::seeding` and `SwarmPeer::leeching` bind file availability and channels to the connection.
3. Keep inbound and outbound negotiations consistent. Use `test_peer` for in-memory connections.

### Adding Fields to `AnnounceResponse`

1. `bep/bep_0003/http.rs` `AnnounceResponse::from_http()` — serde struct + mapping. Bencode keys with spaces: `#[serde(rename = "key name")]`. Binary fields: deserialize as `Option<Value>`, match on `Value::Bytes`
2. `bep/bep_0015.rs` `UdpAnnounce::apply()` — usually `None`
3. Swarm announce loops — wire up consumption as follow-up
4. Tests — HTTP (present + absent), UDP (assert `None`)

## Adding a New BEP 10 Extension

1. Implement `ExtensionMessage` and register a nonzero local ID with `LocalExtensionMap::with`. Restrict offers to permitted swarms.
2. Handle incoming in `PeerConnection::handle_extended()` — add match arm for the name
3. Send outgoing via `PeerExtensionMap::frame()` for remote's assigned ID
4. Add `PeerEvent` variant if swarm layer needs to react
5. Tests: encode/decode in `bep/bep_0010.rs`; state machine in `protocol/peer.rs`

Key: extension IDs are per-peer, per-direction. `PeerExtensionMap` = IDs to send, `LocalExtensionMap` = IDs we receive. Subsequent handshakes are additive. Unknown ext_ids: log and ignore.

## Architecture Patterns

### CQRS for Stateful BEP Types

Queries return state without mutation. Commands accept events and update state. See `MetadataDownload` in BEP 9.

For multi-step protocols (iterative lookup, metadata download): split into pure state machine (`apply(Event) → Vec<Action>`) + async host that routes I/O. Reference: `IterativeLookup` + `DhtNode` (BEP 5).

### Transparent Protocol Dispatch

Choose tracker transport from the endpoint scheme. Preserve listener source selection for HTTP and UDP.

### Background Task Pattern

```
FooNode { ... }           // owns resource, not Clone
FooHandle { tx }          // Clone + Send, command channel
FooCommand { ... }        // commands with oneshot reply channels
```

`start()` → spawn `run()` → return handle. `run()` uses `select!` over: cancellation, socket, commands, timers. Reference: `DhtNode` (BEP 5).

## Torrent Metadata Extraction

The seeding and download paths share `V1Metainfo` from BEP 3. BEP 9 preserves the raw info dictionary. BEP 12 owns tier selection. BEP 52 validates v2 piece layers. `torrent::Metainfo` uses the v1 wire identity, explicit padding and SHA-1 pieces for hybrids while retaining v2 hash exchange. Only pure v2 layouts add implicit alignment. Keep stored JSON backward compatible.

## Protocol Testing Patterns

- **Wire codecs**: test encode/decode on `BytesMut` — no async
- Peer tests use `test_peer` with `DuplexStream` and `mpsc` channels. Integration drivers use `NegotiatedPeer` on the real swarm network.
- **Extension wire tests**: 4-step setup: (1) read our ext handshake, (2) send remote ext handshake, (3) consume `PeerEvent::ExtensionHandshake`, (4) send/receive extension messages. Reference: `make_seeding_peer_with_metadata()` in `protocol/peer.rs`
- **UDP protocols**: `UdpSocket::bind("127.0.0.1:0")`, `timeout()` on recv, `[0u8; 128]`+ buffers (small buffers silently truncate)
- **Background tasks**: `start_with_socket()` test constructor, `CancellationToken` cleanup
- **Tokio time**: use `#[tokio::test(start_paused = true)]`. Use `tokio::time::Instant` (not `std::time::Instant`) for paused-clock compatibility
- **Bencode in tests**: `Value::Dict(HashMap<Vec<u8>, Value>)`, keys are `b"key".to_vec()`
- **Deterministic constructors**: provide `#[cfg(test)]` variants that skip randomization
- **Feature flags in tests**: mutate fields directly on base peer rather than combinatorial constructors
- **Shared types**: put cross-variant types in parent module (e.g., `tracker/mod.rs` not `bep/bep_0003/http.rs`)

## Dependency Notes

- **rand 0.9**: `rand::rng()` (not `thread_rng()`). `SliceRandom::shuffle(&mut rng)`.
- **sha-1 / sha2**: `sha1` for BitTorrent hashing (pieces, DHT tokens, BEP 6). `sha2` for content-addressable identity (SHA-256).
- **serde_bencode 0.2**: `Value::Dict` takes `HashMap<Vec<u8>, Value>` (not `BTreeMap`).
