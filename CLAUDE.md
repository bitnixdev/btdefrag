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

### Handshake Reserved Bits Registry

The 8-byte `reserved` field in `Handshake::new()` has allocated bits for feature negotiation. Check here before adding new bits to avoid collisions:

| Byte | Bit mask | BEP | Feature |
|------|----------|-----|---------|
| `reserved[5]` | `0x10` | BEP 10 | Extension protocol |
| `reserved[7]` | `0x10` | BEP 52 | V2 upgrade (hybrid torrents only, set via `set_v2_upgrade()`) |
| `reserved[7]` | `0x04` | BEP 6 | Fast extension |
| `reserved[7]` | `0x01` | BEP 5 | DHT |

Future candidates: `reserved[7] & 0x02` is unused, BEP 29 (uTP) uses `reserved[7] & 0x08`. Always check the BEP spec for the canonical bit assignment.

When adding a new BEP, create a dedicated type in the appropriate module based on what the BEP describes:

- **Wire-format primitives** (peer messages, handshakes, IDs) → `protocol/` with `From<[u8; N]>` / `Into<[u8; N]>` for interop with raw arrays.
- **Tracker-layer logic** (announce strategies, scrape, UDP protocol) → `tracker/`
- **Torrent metadata logic** (piece mapping, file layout) → `torrent/`

Migration of existing call sites to the new type can be incremental.

### BEP 12 Multitracker (implemented)

`tracker::announce_list::AnnounceList` — tiered announce list with BEP 12 semantics (tier-sequential processing, within-tier shuffling, success-to-front reordering). Uses CQRS pattern: queries (`iter_urls`, `tier_urls`) for reading state, `apply(AnnounceOutcome)` for mutations.

**Fully wired**: `SwarmManager` and `LeechingSwarmManager` accept `AnnounceList` directly. Their `announce_all()` methods iterate URLs in BEP 12 tier order and feed back `AnnounceOutcome::Success`/`Failure` events to update tier ordering. The database stores tiers as `Vec<Vec<String>>` JSON (with backward-compatible parsing of the legacy flat `Vec<String>` format). The coordinator and download coordinator construct `AnnounceList::from_tiers()` when building managers.

## BEP 15 UDP Tracker Protocol (implemented)

`tracker::udp` — BEP 15 binary UDP connect-announce protocol. Three layers:

1. **Wire codec** (pure, no I/O): `encode_connect_request()`, `encode_announce_request()`, `encode_scrape_request()`, `decode_response()`. `UdpResponse` enum with `Connect`/`Announce`/`Scrape`/`Error` variants. IPv4 peers are 6-byte stride, IPv6 peers are 18-byte stride (determined by address family). `parse_udp_tracker_url()` handles `udp://host:port/announce` and `udp://[::1]:port` formats.

2. **CQRS state machine** (`UdpAnnounce`): states `NeedConnect` → `WaitingConnect` → `NeedAnnounce` → `WaitingAnnounce` → `Done`/`Failed`. `apply(UdpAnnounceEvent) → Vec<UdpAnnounceAction>`. Handles connect/announce phases, timeout retries with exponential backoff (15 × 2^n seconds, max n=8), and error responses. Skips connect phase when a cached connection ID is provided.

3. **Async client** (`UdpTrackerClient`): owns a `UdpSocket` bound to `0.0.0.0:0`, caches connection IDs per tracker address with 60-second TTL (uses `tokio::time::Instant` for testability with paused time). Filters incoming packets by source IP and transaction ID. Random `key` field consistent across announces per BEP 15.

**Shared types**: `AnnounceEvent`, `AnnounceRequest`, `AnnounceResponse` live in `tracker/mod.rs` (not `http.rs`) since they're used by both HTTP and UDP clients. `AnnounceEvent::to_udp_event_id()` maps to BEP 15 event codes (0=none, 1=completed, 2=started, 3=stopped).

**Transparent dispatch**: `TrackerClient` in `tracker/http.rs` checks `tracker_url.starts_with("udp://")` and delegates to a lazily-initialized `UdpTrackerClient` (via `tokio::sync::OnceCell`). Swarm managers gain UDP tracker support with zero constructor changes.

## BEP 5 DHT (implemented)

`protocol::node_id::NodeId` — 160-bit Kademlia node ID (wraps `[u8; 20]`, has `generate()`, `distance()` XOR metric, `leading_zeros()` for bucket indexing).

`dht::rpc` — KRPC encode/decode over UDP. `KrpcMessage` enum with `Query`/`Response`/`Error`, `QueryKind` (ping/find_node/get_peers/announce_peer/unknown), `ResponseKind`, `CompactNodeInfo` (26-byte), `CompactPeerInfo` (6-byte), `TransactionId`. All messages include a "v" key with client version `BD01`. Unknown query methods are parsed as `QueryKind::Unknown` and replied to with `ERR_METHOD_UNKNOWN` (204).

`dht::routing::RoutingTable` — 160 k-buckets with k=8, each with a replacement cache. CQRS pattern: `apply(RoutingEvent::NodeResponded|NodeFailed)` → `Vec<RoutingAction::PingNode>`. Queries: `closest_nodes()`, `buckets_needing_refresh()`, `random_id_in_bucket()`. Node status per BEP 5: Good (recent activity, no failures), Questionable (stale or 1 failure), Bad (≥2 failures). Nodes removed after 3 failures; replacement cache candidates auto-promote on removal.

`dht::lookup::IterativeLookup` — Kademlia convergent lookup state machine. CQRS pattern: `apply(LookupEvent::Response|Timeout)` → `Vec<LookupAction::SendQuery>`. Queries: `is_converged()`, `collected_peers()`, `closest_responded()`, `tokens()`. Maintains sorted shortlist by XOR distance, deduplicates seen nodes, queries alpha=3 at a time from K closest, converges when all K closest are queried with nothing in-flight.

`dht::node::DhtNode` — async task with `DhtHandle` command channel. Handles incoming KRPC queries (ping/find_node/get_peers/announce_peer), token management (SHA-1, 5-min rotation), peer store with TTL, transaction tracking with `NodeFailed` on timeout. Commands: `GetPeers` (iterative lookup → peer list), `Announce` (iterative get_peers for tokens → announce_peer to K closest), `Ping`, `AddBootstrapNode` (find_node for own ID). Active lookups tracked as state machines fed by response events. Bucket refresh uses `random_id_in_bucket()` for proper Kademlia range targeting.

Wire integration: `PeerMessage::Port { port }` (0x09), `PeerEvent::DhtPort`, `Handshake` sets `reserved[7] |= 0x01` and has `supports_dht()`. Swarm managers log-and-ignore DhtPort events.

**Integration seams (not yet wired)**:
- `DhtHandle` is not passed to swarm managers yet (avoids constructor ripple). Future: managers forward `DhtPort` events to DHT node, DHT node feeds discovered peers back to managers.
- No DB persistence of routing table or node ID. Future: save/restore on startup for faster bootstrap.
- `peer_supports_dht` field not added to `PeerConnection` — PORT messages are not feature-gated (any peer can send them), unlike BEP 6 messages which require negotiation.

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

## BEP 9 Metadata Transfer (implemented)

`protocol::metadata::UtMetadataMessage` — BEP 9 message types (`Request`, `Data`, `Reject`) with encode/decode. Data messages have metadata bytes appended after the bencoded dictionary (not inside it). `find_bencode_dict_end()` parses the boundary.

`protocol::metadata::MetadataDownload` — CQRS state machine for downloading metadata from peers. `apply(MetadataEvent) → Vec<MetadataAction>`. Events: `PeerHasMetadata`, `PieceReceived`, `PieceRejected`, `RequestTimedOut`, `PeerDisconnected`. Actions: `SendRequest`, `MetadataComplete`, `VerificationFailed`. Assembles 16 KiB pieces, verifies SHA-1 against info_hash, retries on failure.

Helper functions: `metadata_num_pieces()`, `metadata_piece_data()` — for serving metadata from complete info dictionaries.

Wire integration:
- `ExtensionHandshake` has `metadata_size: Option<u64>` field (top-level, not in `m` dict).
- `LocalExtensionMap::default()` registers `ut_metadata` at ID 1 (`UT_METADATA_ID`).
- `PeerConnection` has `info_metadata: Option<Arc<Vec<u8>>>` for serving metadata requests.
- `handle_ut_metadata()` handles incoming messages: serves Data from `info_metadata` or sends Reject.
- `PeerEvent::MetadataRequest`, `MetadataData`, `MetadataRejected` propagate to swarm managers.
- `ManagerCommand::SendMetadataRequest`, `SendMetadataData`, `SendMetadataReject` for outbound messages.

**Metadata serving (fully wired)**:
- `torrent::info_dict::extract_raw_info_dict()` extracts the raw bencoded info dictionary from `.torrent` file bytes.
- Both `SeedingCoordinator::add_torrent()` and `DownloadCoordinator::start_download()` extract the info dict at torrent-add time and persist it via `upsert_torrent(info_dict: Option<&[u8]>)`.
- DB migration `20260327000001_add_info_dict.sql` adds nullable `info_dict BLOB` column. The `COALESCE` in upsert preserves existing values when re-upserting with `None`.
- `TorrentRow.info_dict` flows from DB through `start_swarm()` → `SwarmManager::new(info_metadata)` → `PeerConnection::new(info_metadata)`.
- Seeding peers advertise `metadata_size` in their extension handshake and serve metadata pieces to requesting peers.

**Integration seams (not yet wired)**:
- `MetadataDownload` state machine is not yet hosted by any async task — future: leeching manager or a dedicated metadata download coordinator feeds events to it. btdefrag currently always starts from `.torrent` files (metadata always available locally).
- Magnet link URI parsing not implemented.

## BEP 47 Padding Files and Extended File Attributes (implemented)

`torrent::file_attributes::FileAttributes` — parses the `attr` field from torrent file entries. Attribute characters: `p` (padding), `h` (hidden), `x` (executable), `l` (symlink).

Uses a two-layer parsing pattern for `lava_torrent` extension data:
1. `from_attr_elem(Option<&BencodeElem>)` — parses raw bencode, handles both `String` and `Bytes` variants, returns defaults on missing/wrong type.
2. `from_lava_file(&lava_torrent::torrent::v1::File)` — extracts `extra_fields["attr"]` and delegates to `from_attr_elem`.

This pattern (raw bencode parser + lava_torrent convenience wrapper) should be reused for any future BEP that adds fields to torrent file entries via `extra_fields`.

Padding files produce zeros in `PieceReader::read_range_sync` — no disk file is opened. The `is_padding` flag flows from `FileAttributes` through `TorrentFileMeta` into `LayoutFile` and the `torrent_files` DB table.

## Adding Fields to `ExtensionHandshake`

BEPs frequently add top-level keys to the BEP 10 extension handshake dict (BEP 9 added `metadata_size`, BEP 21 added `upload_only`). The full ripple:

1. **`protocol/extensions.rs` struct** — add `pub field_name: Option<Type>` to `ExtensionHandshake`
2. **`encode()`** — add `if let Some(val) = self.field_name { dict.insert(...) }` block
3. **`decode()`** — add `let field_name = dict.get(...).and_then(...)` and include in the `Ok(Self { ... })` return
4. **`ours()`** — add parameter if we need to control the value (not all fields are outgoing; some are receive-only like `yourip`). If it's a boolean toggle, prefer a `bool` param that maps to `Some(true)` / `None` rather than `Option<bool>`, since callers shouldn't need to think about the None-vs-false distinction.
5. **All struct literals in tests** — every `ExtensionHandshake { ... }` in `extensions.rs` tests AND `peer.rs` tests needs the new field. Use `None` for tests unrelated to the new field. There are ~15 struct literals across both files.
6. **`PeerEvent::ExtensionHandshake`** — add the field to the variant in `protocol/peer.rs`, map it from `hs.field_name` in `handle_extended()`. Both swarm managers use `..` in their match destructuring so they don't need updating unless they consume the new field.
7. **`PeerConnection` struct** — if we advertise this field outbound, add a field to `PeerConnection` and thread it through `new()`, `new_leeching()`, all 4 test constructors, and both swarm managers' `handle_incoming_peer()` + `connect_to_new_peers()`.

This is the most common ripple pattern for BEP work — expect ~20 sites to touch for a single new handshake field.

## Adding Variants to `AnnounceEvent`

`AnnounceEvent` in `tracker/mod.rs` is matched in two methods (`as_str()`, `to_udp_event_id()`) plus any external match sites. When adding a variant:

1. **`as_str()`** — return the HTTP query string value (e.g., `Some("paused")`), or `None` if omitted from the URL
2. **`to_udp_event_id()`** — return the BEP 15 UDP integer code. If the BEP doesn't define a UDP code, use `0` (no-event)
3. **Swarm manager announce loops** — `SwarmManager::announce_all()` and `LeechingSwarmManager::announce_all()` pass `AnnounceEvent` through to `AnnounceRequest`. If the new event should be sent conditionally (like BEP 21's `Paused` overriding the normal event for partial seeds), add logic in `announce_all()` before the request is built

## Adding New Enum Variants (PeerMessage, PeerEvent, ManagerCommand)

Adding a variant to any of the core enums causes match exhaustiveness errors across multiple files. The full ripple:

- **`PeerMessage`**: `protocol/messages.rs` (encode + decode), `protocol/peer.rs` (`handle_message`).
- **`PeerEvent`**: `protocol/peer.rs` (emit site), `swarm/manager.rs` (event match), `swarm/leeching_manager.rs` (event match).
- **`ManagerCommand`**: `protocol/peer.rs` (`run()` command match). Swarm managers construct commands but don't match on them, so no update needed there.

When adding variants for a negotiated feature (BEP 6 fast extension, future encryption BEPs), the `handle_message` arm should `bail!` if the feature wasn't negotiated — per spec, receiving a feature-gated message without negotiation means the peer MUST close the connection. **Exception**: some messages like PORT (BEP 5) are not feature-gated — any peer may send them regardless of reserved bits. Check the specific BEP to determine whether a message requires prior negotiation before adding a bail guard. For swarm manager match arms on new events, log-and-ignore is fine initially; wire up real behavior as a follow-up.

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

Note: `start_swarm()` itself has parameters that must match the data it threads to `SwarmManager::new()`. Adding a param to `SwarmManager::new()` usually means adding one to `start_swarm()` too, which ripples to all 5 call sites above.

## Adding a Column to the `torrents` Table

Adding a column requires touching 6 places in `db/own.rs` plus a migration:

1. **Migration file** in `migrations/` — `ALTER TABLE torrents ADD COLUMN ...`
2. **`TorrentRow` struct** — add the new field
3. **`torrent_row_from_db()`** — extend the tuple type (e.g., 8-element → 9-element) and map the new element
4. **All 4 SELECT queries** — `get_seeding_torrents`, `get_inactive_torrents`, `get_all_torrents`, `get_torrent_info` must include the new column. Missing one causes a runtime row-decode error, not a compile error.
5. **`upsert_torrent()`** — add param, update INSERT column list, add `.bind()`, and update the ON CONFLICT clause
6. **All `upsert_torrent` call sites** — currently in:
   - `coordinator.rs` `add_torrent()` (~line 752)
   - `download_coordinator.rs` `start_download()` (~line 188)
   - `db/own.rs` tests (~5 call sites)
   - `coordinator.rs` tests (~2 call sites)

For **nullable optional columns** that shouldn't be overwritten when re-upserting with `None`, use `COALESCE(EXCLUDED.col, torrents.col)` in the ON CONFLICT clause. See `info_dict` as the reference.

## Adding New Fields to PeerConnection

`PeerConnection` constructors propagate through the swarm layer. When adding a field:

1. Add to the struct and both `TcpStream` constructors (`new`, `new_leeching`).
2. Add to all `#[cfg(test)]` constructors (`new_test_seeding`, `new_test_leeching`, and any `_with_extensions` variants). Use sensible defaults (false/None) for backward compat in existing test helpers.
3. Update `SwarmManager::handle_incoming_peer` and `LeechingSwarmManager::handle_incoming_peer` + the spawned outbound connect in `connect_to_new_peers`.
4. If the field comes from the handshake, update `IncomingPeer` struct, `listener.rs` (incoming), and `connector.rs` return type (outbound).

## Adding Fields to `AnnounceResponse`

`AnnounceResponse` in `tracker/mod.rs` is the unified return type for both HTTP and UDP tracker announces. Adding a field ripples to:

1. **`tracker/http.rs` `parse_announce_response()`** — add the field to the inner `TrackerResponse` serde struct and map it into the `AnnounceResponse` construction. For bencode keys with spaces, use `#[serde(default, rename = "key name")]`. For fields needing custom parsing (e.g., packed binary IPs), deserialize as `Option<serde_bencode::value::Value>` and match on `Value::Bytes` post-deserialization.
2. **`tracker/udp.rs` `UdpAnnounce::apply()`** — set the new field (usually `None` — BEP 15 UDP responses have a fixed binary format with no extensibility).
3. **Swarm manager announce loops** — `SwarmManager::announce_all()` (~line 326 in `swarm/manager.rs`) and `LeechingSwarmManager::announce_all()` (~line 648 in `swarm/leeching_manager.rs`) consume `AnnounceResponse`. Currently only `interval` and `peers` are used; other fields (`warning_message`, `tracker_id`, `external_ip`) are parsed but not acted upon. Wire up consumption as a follow-up.
4. **Tests** — HTTP tracker tests in `tracker/http.rs` (add test with field present + test with field absent), UDP state machine tests in `tracker/udp.rs` (assert new field is `None` in existing `Complete` action tests).

## BEP 24 Tracker Returns External IP (implemented)

`protocol::external_ip::parse_packed_ip(bytes)` — pure function, 4 bytes → IPv4, 16 bytes → IPv6, anything else → None.

`protocol::external_ip::ExternalIpObserver` — CQRS accumulator for external IP observations from multiple sources (trackers via BEP 24, peers via BEP 10 `yourip`). `apply(ExternalIpEvent)` records observations, `external_ip()` returns majority-vote consensus.

Wire integration: `AnnounceResponse.external_ip: Option<IpAddr>` is populated by HTTP tracker responses (parsed from `external ip` bencode key) and set to `None` for UDP tracker responses (BEP 15 has no external IP field).

**Integration seams (not yet wired)**:
- `ExternalIpObserver` is not hosted by any manager yet. Future: swarm managers feed tracker `external_ip` and BEP 10 `yourip` events into a shared observer.
- BEP 10 `yourip` is parsed in `PeerEvent::ExtensionHandshake` but only logged — not yet fed to the observer.

## BEP 21 Extension for Partial Seeds (implemented)

Three components:

1. **Extension handshake**: `ExtensionHandshake.upload_only: Option<bool>` — set to `Some(true)` when a peer is a partial seed (has some files but isn't downloading more). Encoded as `upload_only` integer key (1/0) in the BEP 10 extension handshake dict. `ExtensionHandshake::ours()` accepts `upload_only: bool` parameter; `false` omits the key entirely.

2. **Tracker announce**: `AnnounceEvent::Paused` — partial seeds send `event=paused` on every announce per BEP 21. `SwarmManager::announce_all()` overrides the event to `Paused` when `is_partial_seed()` returns true (some pieces have, not all) and the event is not `Stopped`. `to_udp_event_id()` maps `Paused` to 0 (BEP 21 doesn't define a UDP event ID).

3. **Wire integration**: `PeerConnection.upload_only: bool` field controls whether `upload_only: 1` is advertised in our extension handshake. `PeerEvent::ExtensionHandshake.upload_only: Option<bool>` propagates the remote peer's upload_only status to swarm managers (currently logged, not acted upon).

`SwarmManager::is_partial_seed()` is computed from the bitfield — returns true when some bits are set but not all. `PeerConnection::new()` accepts `upload_only: bool`; leeching connections hardcode `false`.

**Deferred to BEP 48 (scrape)**:
- BEP 21 also defines a `downloaders` field in tracker scrape responses (number of active downloaders, excluding partial seeds). This should be parsed when implementing BEP 48's scrape response format — `incomplete - downloaders` gives the partial seed count.

## BEP 52 BitTorrent Protocol v2 (partially implemented)

Three layers implemented: merkle computation, v2 metainfo parsing, and wire protocol messages. Coordinator integration (actually loading/serving v2 torrents) is deferred.

**Why v2 is a great fit for btdefrag**: Per-file piece addressing eliminates cross-file piece boundary calculations. `pieces_root` (SHA-256 merkle root) is a deterministic content identifier per file — two v2 torrents with the same file always share the same `pieces_root`. No more padding files for alignment.

1. **Merkle tree module** (`torrent/merkle.rs`): SHA-256 merkle trees with 16 KiB leaf blocks. `build_merkle_tree()`, `merkle_root()`, `extract_piece_layer()`, `generate_proof()`/`verify_proof()`. `MerkleVerifier` CQRS state machine for incremental piece verification against a known `pieces_root`.

2. **V2 metainfo parsing** (`torrent/v2.rs`): `detect_version()` → `TorrentVersion::{V1Only, V2Only, Hybrid}`. `parse_v2_torrent()` returns `V2TorrentInfo` with file tree, piece layers, v2 info hash (SHA-256), and optional v1 data for hybrid torrents. Uses `serde_bencode` directly (not `lava_torrent`, which doesn't support v2). `walk_file_tree()` recursively parses the nested dict structure. `validate_piece_layers()` verifies piece layer merkle roots match `pieces_root` values.

3. **Wire messages**: `PeerMessage::HashRequest` (ID 21), `Hashes` (ID 22), `HashReject` (ID 23). 48-byte header: `[32 pieces_root][4 base_layer][4 index][4 length][4 proof_layers]` + variable hash data for `Hashes`. Not feature-gated (any peer may send). `PeerEvent::HashRequestReceived`/`HashesReceived`/`HashRejectReceived` and corresponding `ManagerCommand::SendHash*` variants. Both swarm managers log-and-ignore.

4. **Handshake**: `Handshake::set_v2_upgrade()` sets `reserved[7] |= 0x10`. NOT set by default — only set when connecting for a hybrid torrent.

5. **Database**: `torrents.info_hash_v2 BLOB` (nullable), `torrents.meta_version INTEGER` (1=v1, 2=v2, 3=hybrid). `torrent_files.pieces_root BLOB`. `torrent_piece_layers` table (per-file piece layer hashes). `upsert_torrent()` accepts `info_hash_v2` and `meta_version`. New methods: `insert_piece_layers()`, `get_piece_layers()`, `update_torrent_file_pieces_root()`.

**Integration seams (not yet wired)**:
- Coordinators don't detect or parse v2 torrents yet — `add_torrent()` and `start_download()` still use `lava_torrent` for v1 only. Future: detect version, branch to v2 parsing path.
- `MerkleVerifier` is not hosted by any async task. Future: leeching manager feeds hash events to it.
- V2 piece verification (per-file, no cross-file spans) not wired to `PieceReader`. Future: add `read_v2_piece()`.
- `managed_files.pieces_root` column not yet added for cross-torrent file matching by merkle root.
- Magnet link v2 URI parsing, v2 DHT announces, and full v2 upgrade handshake are deferred.

## Protocol Testing Patterns

Protocol code that touches the network is generified over `AsyncRead + AsyncWrite` so tests use `tokio::io::duplex()` instead of real TCP. When adding new BEP implementations:

- **Wire-level codecs** (like `PeerCodec`): test encode/decode directly on `BytesMut` — no async, no network.
- **Handshake / framed connections**: use `tokio::io::duplex()` with the generic read/write methods.
- **`PeerConnection`**: generic over stream type (`PeerConnection<S = TcpStream>`). Use `new_test_seeding()` / `new_test_leeching()` constructors with `DuplexStream` + `mpsc` channels to test state machine behavior without a real peer. Use `_with_extensions` variants when testing BEP 10+ features.
- **Outbound connectors / listeners**: use `TcpListener::bind("127.0.0.1:0")` as a mock peer for integration tests that need real TCP (handshake verification, self-connection rejection, etc.).
- **Tracker pure functions** (`build_announce_url`, `parse_compact_peers`, `parse_announce_response`): test in-module since they're private. `serde_bencode::value::Value::Dict` takes `HashMap<Vec<u8>, Value>`, not `BTreeMap`.
- **BEP 10 extension handshake/messages**: test encode/decode in `protocol/extensions.rs` with `#[test]`. Test state machine behavior (handshake sent/received, events emitted, unknown IDs tolerated) in `protocol/peer.rs` with `#[tokio::test]`.
- **Extension wire test boilerplate** (ut_metadata, ut_pex, etc.): every extension test over `PeerConnection` needs a 4-step setup: (1) read our extension handshake from the stream, (2) send a remote extension handshake that advertises the extension with a chosen ID, (3) consume the `PeerEvent::ExtensionHandshake` event, (4) now send/receive extension messages. The remote's chosen ID is what the peer uses for *outbound* messages to us; our `LocalExtensionMap` ID is what the remote uses for *inbound* messages to us. See `make_seeding_peer_with_metadata()` and `send_remote_extension_handshake()` in `protocol/peer.rs` tests as the reference pattern.
- **Pure logic / value types** (like `PeerId`): test with `#[test]` (not `#[tokio::test]`) since they don't need async. Split tests into command-side (generation/encoding) and query-side (parsing/decoding) sections.
- **Multi-format specs**: when a BEP defines overlapping formats (e.g., BEP 20 Azureus vs Shadow vs Opera), test each format explicitly and verify that more-specific formats are tried before more-general ones.
- **Bencode construction in tests**: use `serde_bencode::value::Value::Dict(HashMap<Vec<u8>, Value>)` to build test payloads, then `serde_bencode::to_bytes()` to serialize. Keys are `b"key".to_vec()`, strings are `Value::Bytes(b"str".to_vec())`, ints are `Value::Int(n)`.
- **Deterministic test constructors**: when a type randomizes on construction (e.g., shuffling), provide a `#[cfg(test)]` constructor that skips randomization (e.g., `from_tiers_unshuffled`). This keeps tests deterministic while production code shuffles per spec.
- **Feature-flag test helpers**: rather than creating constructor variants for every feature combination (`_with_extensions_and_fast`, etc.), create a base peer with `make_seeding_peer()` / `make_leeching_peer()` then mutate the feature flag fields directly (e.g., `peer.peer_supports_fast_extension = true`). Keep dedicated `make_*_with_fast_extension()` helpers in the test module for readability when a feature needs more than one field set.
- **Storage / disk-IO tests**: use `tempfile::tempdir()` (already a dev-dep) for real files. Build `LayoutFile` values directly — use `is_padding: true` with an empty `disk_path` for padding files, or write content with `std::fs::File::create` + `write_all` for real files. Test `read_range_sync` (private, in-module) directly for piece reader logic.
- **UDP-based protocols** (like DHT KRPC, BEP 15 UDP tracker): use `UdpSocket::bind("127.0.0.1:0")` for both the node under test and mock peers. Send/receive real datagrams over loopback. Wrap `recv_from` in `tokio::time::timeout()` to avoid hanging on missed responses. Use `local_addr().unwrap().port()` for dynamic port assignment. Unlike TCP tests, UDP tests must handle message ordering — use transaction IDs to correlate request/response pairs. **Mock buffer sizes**: always use `[0u8; 128]` or larger for mock recv buffers — a buffer too small (e.g., 64) silently truncates the datagram and causes confusing assertion failures downstream.
- **Async background tasks** (like `DhtNode`): provide a `start_with_socket()` `#[cfg(test)]` constructor that accepts a pre-bound socket, avoiding port conflicts. Return both the handle and any generated IDs (e.g., `NodeId`) so tests can verify responses. Use `CancellationToken` for clean shutdown — call `cancel()` at end of each test to avoid leaked tasks. Test through the public command channel (`DhtHandle`) for black-box tests, and through the raw UDP socket for protocol-level tests.
- **KRPC/bencode roundtrip tests**: test encode→decode roundtrip for every message type. Be aware that some response types are ambiguous on the wire (e.g., `announce_peer` response is identical to `ping` response — just `{"id": ...}`). Test the disambiguated forms and document which types collapse together.
- **Routing table tests**: use deterministic node IDs constructed at known XOR distances from the own_id. Provide `new_with_time(own_id, now)` constructors to control `Instant`-based staleness checks. Use `apply_at(event, now)` to test time-dependent behavior without sleeping.
- **lava_torrent test file construction**: `lava_torrent::torrent::v1::File { length, path: PathBuf::from("..."), extra_fields: Some(HashMap) }`. Extension fields use `HashMap<String, BencodeElem>` (note: `String` keys, not `Vec<u8>` — unlike `serde_bencode::Value::Dict`).
- **Tokio time manipulation in tests**: `tokio::time::pause()`/`advance()` require the `test-util` feature on tokio (added as a dev-dependency in `btdefrag-server/Cargo.toml`; the workspace `features = ["full"]` does **not** include `test-util`). Prefer `#[tokio::test(start_paused = true)]` over calling `tokio::time::pause()` mid-test — the latter is fragile when tests run in parallel. **Critical**: `std::time::Instant` is NOT affected by tokio's paused clock — any code that needs to interact correctly with `tokio::time::advance()` must use `tokio::time::Instant` instead. If testing cache expiry is impractical with paused time (real I/O + auto-advance conflicts), manipulate the cache directly (remove entries or backdate timestamps) rather than fighting the time system.
- **Shared types across protocol variants**: when HTTP and UDP (or v1 and v2) variants of a protocol share request/response types, put them in the parent module (`tracker/mod.rs`) rather than in one variant's file. This avoids awkward re-exports and makes import paths cleaner (`use crate::tracker::AnnounceRequest` vs `use crate::tracker::http::AnnounceRequest`).

## Torrent Metadata Extraction Pattern

Torrent metadata fields (from `lava_torrent::torrent::v1::Torrent`) are extracted in **two independent locations** that must stay in sync:

1. `swarm/coordinator.rs` — `add_torrent_load()` for seeding
2. `swarm/download_coordinator.rs` — `start_download()` for downloading

When a BEP adds or changes how a torrent metadata field is interpreted (e.g., BEP 12 changed `announce_list` from flat-dedup to tier-preserving, BEP 47 added `attr` parsing), **both extraction sites must be updated**. Search for the field name across both coordinators to find all sites.

Fields extracted today: `announce`, `announce_list` (BEP 12 tiers), `pieces`, `piece_length`, `files`/`length`/`name`, `extra_fields["attr"]` (BEP 47), raw info dict bytes (BEP 9, via `torrent::info_dict::extract_raw_info_dict()` on the raw `.torrent` file bytes — not from `lava_torrent`).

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

### Multi-Step Protocol State Machines

When a protocol operation requires multiple network round-trips (iterative lookup, metadata download, multi-peer exchange), split it into two layers:

1. **Pure state machine** (CQRS type): `apply(Event) → Vec<Action>`, query methods, no async, no I/O. Fully unit-testable. See `IterativeLookup` (BEP 5).
2. **Async host** that owns the state machine instance, routes network responses to it, and executes its actions. Uses a `HashMap<TransactionId, StateMachineId>` to correlate responses to the right instance when multiple are active concurrently. See `DhtNode::active_lookups` + `tid_to_lookup` (BEP 5).

This pattern will recur for BEP 9 (metadata piece requests across peers), BEP 11 (PEX message accumulation), and BEP 15 (UDP tracker with concurrent announces).

### Transparent Protocol Dispatch

When a BEP adds an alternative transport for an existing protocol (UDP tracker vs HTTP tracker, uTP vs TCP), integrate via lazy dispatch in the existing client rather than adding constructor parameters to all call sites:

```rust
pub struct FooClient {
    http: HttpImpl,
    udp: tokio::sync::OnceCell<UdpImpl>,  // lazy, initialized on first use
}
```

`announce()` checks the URL scheme and delegates. `OnceCell` avoids binding sockets when no UDP trackers are configured. This pattern lets all existing call sites (`SwarmManager`, `LeechingSwarmManager`, coordinators) gain new transport support with zero changes.

## Background Task Pattern (DhtNode, future PEX manager, etc.)

Long-running async tasks that own a resource (UDP socket, connection pool) and accept commands follow this pattern:

```
pub struct FooNode { ... }        // owns the resource, not Clone
pub struct FooHandle { tx }       // Clone, Send — command channel sender
enum FooCommand { ... }           // commands with oneshot reply channels for request/response
```

- `FooNode::start()` binds the resource, spawns `tokio::spawn(node.run())`, returns `FooHandle`.
- `run()` uses `tokio::select!` over: cancellation token, socket recv, command channel, periodic timers.
- `FooHandle` methods are async and return `Result` (channel send can fail if task died).
- For testing: provide `start_with_socket()` accepting a pre-bound resource to avoid port conflicts and return internal state (like generated IDs) for assertions.

See `dht::node::DhtNode` as the reference implementation.

## Dependency Notes

- **rand 0.9**: use `rand::rng()` (not the deprecated `thread_rng()`). `SliceRandom::shuffle(&mut rng)` for in-place shuffle.
- **lava_torrent 0.11**: used directly, no wrapper types. Piece hashes require manual unwrap: `h.copy_from_slice(&p[..20])`. Fields: `announce`, `announce_list`, `pieces`, `piece_length`, `files`, `length`, `name`. Extension data lives in `File::extra_fields: Option<HashMap<String, BencodeElem>>` — note `String` keys (not `Vec<u8>`).
- **sha-1 / sha2**: `sha-1` (crate `sha1`) is used for BitTorrent-specific hashing (piece verification, DHT tokens, BEP 6 allowed fast sets). `sha2` is used for content-addressable file identity (SHA-256). Import as `use sha1::{Digest, Sha1}` and `use sha2::{Digest, Sha256}` respectively — both use the `Digest` trait from the `digest` crate.
- **serde_bencode 0.2**: `Value::Dict` takes `HashMap<Vec<u8>, Value>` (not `BTreeMap`).
