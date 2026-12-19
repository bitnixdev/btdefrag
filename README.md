# btdefrag

btdefrag tracks files by SHA-256 and uses BitTorrent to transfer them. A single file can back multiple torrents, even when their directory layouts and piece sizes differ.

## The Problem

Traditional BitTorrent clients are torrent-centric: you add a torrent, point it at a data directory, and seed that one torrent. If the same file appears in five different torrents (common with Linux ISOs, media collections, software archives), you manage five separate seeding tasks with five separate data directories, even though the underlying bytes are identical.

Worse, if you want to _download_ a file that exists across multiple swarms with different piece sizes, a traditional client picks one torrent and ignores the rest. You're limited to the peers in a single swarm.

## How btdefrag Differs

btdefrag inverts the model:

1. **Files are the atoms, torrents are metadata.** You register files by scanning directories. btdefrag computes SHA-256 hashes and tracks every file by content, not by path. A file at `/data/a/movie.mkv` and `/data/b/movie.mkv` with the same content is one logical file.

2. **Torrents are views over files.** When you add a `.torrent`, btdefrag resolves each file entry to an already-registered managed file by matching content hashes. The same managed file can back file entries in many different torrents simultaneously. No data duplication.

3. **Multi-source downloading across swarms.** Supply one or more torrent sources for a file. btdefrag joins those swarms and requests pieces from available peers. Different torrents can have different `piece_length` values; btdefrag translates between them using file-relative byte ranges as the canonical coordinate system.

4. **Partial seeding is first-class.** A torrent with 10 files where you only have 3 is fine. btdefrag verifies the pieces it can, seeds what it has, and tracks what's missing. Attach more paths later as files become available.

## Architecture

```
btdefrag-cli          gRPC client (scan, seed, download, list, attach/detach)
    |
    | gRPC
    v
btdefrag-server       daemon process
    +-- api/           gRPC service
    +-- db/            SQLite for state, optional PostgreSQL for Bitmagnet
    +-- web/           web UI and live updates
    +-- storage/       content-addressed file store, torrent layouts, disk I/O
    +-- bep/           one module per implemented BitTorrent specification
    +-- swarm/         seeding, leeching, and cross-swarm scheduling
    +-- protocol/      peer connection state machine and asynchronous I/O
    +-- tracker/       announce sessions and transport dispatch
    +-- torrent/       version selection and cross-torrent file comparison
```

[The BEP index](btdefrag-server/src/bep/mod.rs) follows the numbers in [bittorrent.org](bittorrent.org). For example, BEP 3 owns wire framing, BEP 10 negotiates extension IDs, and BEP 11 owns PEX messages. A peer connection asks its negotiated extension map to frame a PEX message for that peer. Swarms decide when to send it.

For Rust callers, `Metainfo::identity()` supplies the authenticated topics. Pass the parsed object to `OwnDb::register_torrent` to store a seed and its metadata in one transaction. Use `NegotiatedPeer::new(...).on(...)` to open a seeding or leeching connection. These APIs replace direct field access, raw torrent registration and the old peer constructors.

Run `cargo test -p btdefrag-server -- bep::bep_0011` to exercise a single specification. Run `cargo test --workspace` for the interactions between them.

A [torrent layout](btdefrag-server/src/storage/layout.rs) gives imports and restored swarms the same piece boundaries. In v2-only torrents, each file starts on a piece boundary and its final piece can be short. Hybrid torrents use the v1 file order, including explicit padding, for SHA-1 verification and retain the v2 piece layers for hash exchange.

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
    request blocks from each swarm →
      verify each piece against the torrent → write file bytes → finalize (SHA-256)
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

The [BEP 3 piece map](btdefrag-server/src/bep/bep_0003/piece_map.rs) translates file byte ranges into per-torrent piece indices. Verification requires downloading complete torrent pieces (SHA-1 covers the whole piece), but only the bytes overlapping the target file get written to disk. Each source has separate verified ranges. The server reuses a range when it can verify the receiving piece, even across different piece sizes. Boundary pieces that include neighboring files may need their own swarm. Already verified pieces skip queued requests. In-flight requests can still overlap. After restart, the server checks published files against their stored SHA-256 digests and reuses their verified ranges. Unfinished files restart from the available verified data.

## Quick start

From the repository root, enter the development shell and build both binaries. The shell provides Rust, `protoc`, OpenSSL and pkg-config.

```sh
nix develop
cargo build --workspace --locked
./target/debug/btdefrag-server
```

The server creates a SQLite database in the platform data directory under `btdefrag/btdefrag.db`. Use `--db /path/to/btdefrag.db` or `BTDEFRAG_DB` to choose another file. For Bitmagnet search and alternative lookup, set `BITMAGNET_DB` to a PostgreSQL connection string before starting the server.

Open the [local web UI](http://[::1]:3000/) or use the CLI in a second terminal from the repository root. The CLI connects to `http://[::1]:50051` by default. Use `BTDEFRAG_SERVER` to override it. Both processes need access to the same file paths.

```sh
export PATH="$PWD/target/debug:$PATH"
btdefrag health

# Register local files
btdefrag scan /data/media /data/isos

# Add a torrent (auto-resolves files by content, verifies, starts seeding)
btdefrag seed my-torrent.torrent

# List what's being seeded
btdefrag torrents

btdefrag files
```

### Peer connections over UDP

Use `--utp` or `BTDEFRAG_UTP=true` to accept uTP peers on the UDP port matching `--bt-listen`. TCP remains available. Outgoing connections try uTP first, then also try TCP after 350 ms if needed. Only the first working transport sends the BitTorrent handshake.

A DHT listener on the same address and port shares the UDP socket. For example, use `--bt-listen 0.0.0.0:6881 --utp --dht-listen 0.0.0.0:6881`. Without `--dht-listen`, uTP does not enable DHT discovery.

Peers in public swarms can use uTP holepunching when both sides negotiate it. A connected peer can introduce two public endpoints in the same swarm. Announcing an endpoint to the other peer reveals its address. Success depends on both networks.

### Local peer discovery

Use `--local-discovery` or `BTDEFRAG_LOCAL_DISCOVERY=true` to share authenticated public torrent hashes with nearby peers on multicast UDP port 6771. Hybrid torrents announce both hashes. Private torrents and unresolved magnets stay off multicast. A specific `--bt-listen` address limits discovery to its interface. Wildcard listeners use active interfaces except loopback and point-to-point adapters. Restart after changing interfaces.

Each interface and address family sends up to 24 hashes once per minute with a two-hop limit. Each hash comes due every five minutes. Earlier deadlines take priority when more than 120 hashes compete for space.

### Proxying BitTorrent traffic

Use `btdefrag-server --anonymous-proxy 127.0.0.1:9050` or set `BTDEFRAG_ANONYMOUS_PROXY` to a trusted SOCKS5 proxy's numeric IP and port. The server uses unauthenticated outbound CONNECT for peers, metadata, HTTP(S) trackers, scrape requests, webseeds and feed retrieval. The proxy resolves names. No direct fallback is available. Incoming peer connections, UDP trackers, uTP, DHT, multicast, peer exchange, direct magnet peer hints and cache discovery are disabled. The server announces port zero, which some trackers reject. It cannot accept incoming seeding connections in this mode.

A proxy can see destinations. Tracker passkeys and application content can still identify you. Configure PostgreSQL, Bitmagnet, the web UI and gRPC separately. This option does not proxy those services.

### Public DHT discovery

For multiple DHT addresses, repeat `--dht-listen` or set `BTDEFRAG_DHT_LISTEN` to a comma-separated list. You can use several addresses in the same family. Choose one port per IP. A wildcard reserves its whole family. Prefer explicit, globally routable addresses, ideally one IPv6 address per /64 across distinct routes. A standalone IPv6 wildcard prefers a native global address over Teredo when available.

Each address has its own DHT identity and routing table. It probes saved contacts after restart and announces only if the peer listener accepts connections there. UDP traffic grows with the number of addresses and with uptime. Check firewall and NAT capacity before enabling many listeners.

Use `--dht-read-only` or `BTDEFRAG_DHT_READ_ONLY=true` with DHT listeners if your server cannot accept DHT queries. This applies to every configured socket. The server still performs lookups and announces public peers. Omit DHT listeners to disable DHT traffic.

### DHT data and updates

A serving DHT socket also accepts immutable data and signed updates. It keeps at most 2,048 items in memory, with a limit of 64 per source IP. Entries expire after two hours without renewal. Each encoded value must fit in 1,000 bytes and the complete datagram must fit in 1,024 bytes. Longer transaction IDs and signatures reduce the space available for content.

Publishers and subscribers exchange signed updates over the same UDP sockets. Each topic has separate routing and transaction state. Notifications are best effort. A subscriber can still retrieve the current value by polling.

### Tracker discovery and statistics

The server announces through local addresses covered by `--bt-listen`. To choose specific addresses, repeat `--bt-announce-source` or set `BTDEFRAG_BT_ANNOUNCE_SOURCE` to a comma-separated list. Port zero uses the port assigned by the OS. A second public magnet selection can add trackers to a running swarm. Successful announcements keep their existing interval. Temporary refusals expire in memory and permanent refusals survive restart.

HTTP announce URLs can carry credentials, including a single explicit `key`. This preserves the tracker's key across address families. Otherwise the server generates a per-session key. URLs that try to supply a peer identity, announce counters or a source address are skipped. UDP tracker path and query data remain opaque.

Announces count received payload bytes even when a piece needs another attempt. Bytes left exclude padding and fall as data verifies. The server reports completion only after publishing the remaining files. Opening an already complete selection does not report a new completion.

Enable `--cache-discovery` or `BTDEFRAG_CACHE_DISCOVERY=true` only if you want to share public torrent hashes with an additional ISP tracker. Discovery requires a confirmed external address. It looks up cache hosts through DNS and uses HTTP port 80 with `/announce`. Private torrents and unresolved metadata skip cache discovery.

To query tracker statistics without joining a swarm, supply a trusted HTTP(S) announce URL or UDP tracker URL followed by 1 to 1024 hexadecimal hashes.

```sh
btdefrag scrape 'https://tracker.example/announce' 0123456789abcdef0123456789abcdef01234567
```

The command uses the first 20 bytes of full v2 digests. Each distinct wire hash produces one row in request order. Complete and incomplete count active peers. Downloaded counts past completions. Partial seeds equal incomplete minus downloaders when both counts are available. Dashes mark unavailable data.

With `--dht-listen` enabled, `btdefrag dht-sample <public-IP:port> [40-hex-target]` requests one sample over UDP. Bracket IPv6 addresses. The optional target selects nearby contacts. A sample is a subset of the node’s live announcements. The node sets the interval before a repeat request.

For a registered public torrent, use `btdefrag dht-scrape <full-v1-or-v2-hash>` with `--dht-listen` enabled on the server. The last three columns show past completions, active downloaders and partial seeds, with a dash for each count the tracker or DHT cannot supply. The server verifies the stored info dictionary before sending the hash. It tries up to eight registered tracker URLs in tier order for up to ten seconds total. If none supplies statistics, the server queries DHT nodes. DHT counts estimate unique seed and non-seed IP addresses. They can undercount clients behind NAT. The server runs one DHT scrape at a time and reuses estimates for about five minutes.

### Reuse files from related torrents

The server uses `similar` and `collections` hints to look for files already in the local catalog. It checks candidate bytes against the requested torrent, then reuses verified pieces. A fully reusable file may become a hard link. Editing any of its names changes all of them.

Hints do not trigger network discovery or access to arbitrary paths. The server checks direct neighbors and known file boundaries. Re-register older torrents to include hints from the outer metadata that earlier versions did not store.

### Download from webseeds

Start the server with `--webseeds` or `BTDEFRAG_WEBSEEDS=true` to use public torrents' HTTP and HTTPS mirrors (BEP 19) and seed scripts (BEP 17). This defaults off. Mirrors see the requested paths and byte ranges. Scripts also receive the torrent's info hash. Webseeds can complete a transfer without peers. The server verifies every piece against the same hashes used for peer downloads.

Keep the outer `url-list` or `httpseeds` entries in the original torrent. The catalog retains URLs, including query parameters, across restarts. Unsupported protocols such as FTP stay inactive. Private torrents and BEP 30 Merkle torrents never use webseeds. Each list supports up to 1,024 distinct URLs of up to 8,192 bytes. Pieces over 64 MiB use peers.

The client rejects embedded credentials, redirects, local hostnames and non-public IP addresses, including loopback. With `--anonymous-proxy`, the proxy handles DNS and must enforce its own destination restrictions. An unreachable proxy stops the request.

### Serve public pieces over HTTP

Start the daemon with `--http-seed-listen 127.0.0.1:8080` to serve BEP 17 requests on a separate HTTP socket. The listener defaults off. Anyone who can reach it and knows a public torrent's info hash can request its available pieces. Use `http://127.0.0.1:8080/seed` in the outer `httpseeds` list for local clients. Use an address reachable by the intended clients for remote access.

The socket serves active, verified public pieces. Private torrents, BEP 30 Merkle torrents and unknown metadata stay unavailable. The listener conflicts with `--anonymous-proxy` and `--super-seed`. The default average upload budget is 4 MiB/s, with a burst of one request. Set `--http-seed-rate` in bytes per second to change it. A request may include up to 256 ranges totaling at most 64 MiB. A busy server sends HTTP 503 with a retry delay in seconds.

### Sign or verify a torrent offline

```bash
btdefrag-server sign source.torrent published.torrent \
  --certificate publisher.pem --key private.pem --passphrase-file secret.txt
btdefrag-server verify published.torrent --trust publisher.pem --by org.example
```

Use a local RSA key and an X.509 certificate with your reverse-DNS name as its common name. The key stays on the signing machine. Omit `--passphrase-file` for an unencrypted PEM key. Signing preserves other publishers' signatures and writes to a new file. Supply a canonical bencoded dictionary with `--signature-info FILE` to sign extra fields. Use `--exclude-cert` when recipients already have the signing certificate.

Each `--trust` takes one PEM or DER certificate that you obtained independently. Repeat it to trust more publishers or their direct issuers. Verification checks certificate dates offline, without revocation checks. It succeeds for any trusted signature unless `--by` selects a specific common name. Ordinary torrent imports still allow unsigned files.

[BEP 35](https://www.bittorrent.org/beps/bep_0035.html) authenticates the original torrent `info` and any signature `info`. Trackers and other outer fields remain unauthenticated. Compatibility with [ut-signing-tool](https://github.com/bittorrent/ut-signing-tool/blob/master/src/main.cpp) requires legacy RSA PKCS#1 v1.5 with SHA-1. [NIST deprecated SHA-1 for new signatures](https://csrc.nist.gov/news/2022/nist-transitioning-away-from-sha-1-for-all-apps) because of collision weaknesses. Use an independent modern integrity check for sensitive publications.

### Initial distribution

When seeding a new torrent to several peers, start the server with `--super-seed` or `BTDEFRAG_SUPER_SEED=true`. A complete seed reveals pieces individually. It waits for evidence that other peers received each piece before offering more to the recipient. A lone downloader can stall, so this mode defaults off. Partial seeds continue to advertise only the pieces they hold.

If a file is detached during seeding, the server switches to another registered location when available. Peers that negotiated `lt_donthave` receive withdrawals for lost pieces. Other peers reconnect to refresh their inventory.

### Preview or subscribe to a torrent RSS feed

Preview the feed on the server. By default, the command lists entry IDs, titles, descriptions and sizes without following links.

```sh
btdefrag rss 'https://news.example/feed.xml'
btdefrag rss 'https://news.example/feed.xml' --only ENTRY_ID --output /data/downloads
btdefrag rss 'https://news.example/feed.xml' --watch --output /data/downloads
```

Use `--output` only when you trust the feed, its links and their trackers. Replace `ENTRY_ID` with an ID from the preview. Without `--only`, all matching entries are eligible. Use an existing output directory accessible to the server. The server places regular files under each torrent digest, honors magnet file selection and skips private torrents. As with any magnet, metadata discovery can reveal a requested hash before its private flag is known.

With `--watch`, keep the command connected to refresh at the feed’s positive `ttl` in seconds. Missing or unusable values default to 30 minutes. A watch remembers up to 8192 recent successful GUIDs or links and retries failed entries on the next refresh. Explicit `so` terms distinguish selections that share a GUID. A malformed selection never falls back to an unrestricted link. Disconnecting stops refreshes and leaves scheduled files in the normal download queue.

After the first successful refresh, temporary network failures and HTTP 408, 429 or 5xx responses retry at one-minute intervals. An initial failure, malformed feed or permanent HTTP error ends the command. One-shot reads print every result and exit unsuccessfully if any requested download fails to start or an explicit `--only` ID is missing. A matching item already in the queue counts as a success.

Feed and enclosure requests require public HTTP(S) endpoints without redirects or embedded credentials. Anonymous sessions delegate DNS to the SOCKS proxy.

### Follow updates from a trusted torrent

Use `btdefrag-server --fetch-update current.torrent next.torrent` to save a public successor for inspection. This accepts unsigned torrents. It never overwrites a file or starts peers.

Run `btdefrag-server --follow-updates current.torrent` to trust the local torrent’s BEP 35 originator certificate. Repeat the flag or set `BTDEFRAG_FOLLOW_UPDATES` to a comma-separated list of up to 64 files. Each subscription checks on startup and hourly. Only signed public successors enter the regular download queue, in a hash directory under the configured download directory. Only trackers also listed by the trusted local torrent carry over.

A successful registration retires the old URL. SQLite stores the next URL, including its query, and visited hashes across restarts. A missing or invalid continuation, a changed originator or 4,096 visited hashes ends the chain. Remove the flag or environment entry to stop polling. HTTP(S) requests follow the configured anonymous proxy when enabled and reject redirects. Prefer HTTPS to protect the feed query.

### Download selected files from a magnet

Use an existing output directory. Quote the URI to keep query parameters together. This example selects files 0, 2 and 3. Replace the example hash and peer address with your own.

```sh
btdefrag magnet 'magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&x.pe=127.0.0.1:6881&so=0,2-3' --output /data/downloads
```

A v1 topic accepts hex or Base32. For v2, supply `xt=urn:btmh:1220` followed by the 64 hexadecimal SHA-256 digits. Hybrid links can supply both topics. Repeat `tr` for trackers, `x.pe` for peer addresses or `so` for additional zero-based ranges. An omitted selection requests every regular file. Padding and symlinks keep their indices and never become outputs. Each filename starts with its index, for example `2-movie.mkv`. Nested torrent directories are discarded. Adding the link again schedules missing files.

The server checks the original metadata against every supplied digest before accepting the file list. For v2 and hybrid files larger than a piece, it also needs a peer that can provide proofs over a v2 connection. Use trusted links. A peer or tracker named by the link may learn the requested hash before the private flag is known. Once authenticated as private, a torrent uses only its trackers. For public trackerless links without an explicit peer, enable DHT.

Files selected from the same swarm share peers and piece requests. Each swarm processes up to 16 outputs at a time. Empty files complete without peer requests once their metadata is authenticated.

### Legacy Merkle torrents

BEP 30 torrents carry a SHA-1 tree root in place of a flat piece list. A compatible peer supplies proofs in the negotiated `Tr_hashpiece` extension. The server checks each proof against the root and retains authenticated leaves for restart. BEP 30 uses its own wire format, separate from BEP 52’s SHA-256 tree.

The server accepts up to 1,048,576 pieces, 64 MiB per piece, 1 KiB per proof and 16 KiB per block. The HTTP seed endpoint does not serve BEP 30 data. For supported versions the HTTP budget charges the larger of verified piece bytes and transmitted bytes, up to 64 MiB per request. Peer uploads reject changed content. The catalog refreshes stored availability during verification.

### Follow a signed torrent source

Enable `--dht-listen` on the server. Use a publisher's trusted BEP 46 magnet. Its `xs=urn:btpk:` value is the publisher's 64-digit hex public key. An optional `s` selects one of the publisher's feeds by hex salt. The examples use the public test key, so substitute a live source and an existing output directory.

```sh
source_uri='magnet:?xs=urn:btpk:8543d3e6115f0f98c944077a4493dcd543e49c739fd998550a1f614ab36ed63e&s=6e'
btdefrag magnet "$source_uri" --output /data/downloads
btdefrag follow-update "$source_uri&so=0,2-3" --output /data/downloads
```

`magnet` resolves once. `follow-update` checks immediately and every 15 minutes, and listens for BEP 50 notifications when available. Every accepted version uses its torrent digest as an output directory. File selection applies separately to each version. Existing downloads continue when you disconnect. The server remembers each key and salt's latest signed revision across restarts, rejects conflicting revisions at the same sequence, and skips private torrents. Discovering metadata can reveal the requested hash before the private flag is known.

To publish, first register the public torrent on your server. Use its v1 info hash and a local Ed25519 seed file containing 32 raw bytes or 64 hex digits. Keep this file secret. The CLI signs locally and prints the shareable magnet after DHT storage succeeds.

```sh
btdefrag publish-update 0123456789abcdef0123456789abcdef01234567 --seed-file /secure/publisher.seed --sequence 1 --salt 6e
```

Increase `--sequence` for every new revision of that key and salt. Keep the command connected to maintain the publication. Both publishing and following check hourly whether active items need renewed DHT storage. Stopping a command ends its refreshes and leaves already published copies on the network.

### Distributed torrent feeds

A BEP 49 feed contains files such as complete .torrents. Give the offline publisher distinct local filenames in oldest-first order. It creates a new v1 .torrent and prints its magnet. Register and seed the original files separately.

```sh
btdefrag-server create-feed --name issues --output issues.torrent issue-1.torrent issue-2.torrent
btdefrag feed issues.torrent
btdefrag feed issues.torrent --item 0,1 --output /data/downloads
```

Local paths must be visible to the server. A feed source can also be an exact topic magnet or a BEP 46 publisher magnet. The latter needs DHT and checks the latest signed revision. Its lookup key takes precedence over any embedded update hint. Inspect again to check for updates.

Use `--previous N` to follow earlier HEAD revisions, then `--archives N` for older archives. Both default to zero, with a combined limit of 32. Resolving an explicitly supplied magnet can contact its peers and trackers even during inspection. Printed `PREVIOUS` and `ARCHIVE_NEXT` links preserve exact topics and `so` file selections. They omit tracker URLs, credentials and peer addresses.

Embedded archive and previous links cannot supply direct peers. During inspection their tracker hints must use public IP addresses. Passing `--output` also trusts the publisher's tracker hostnames and their DNS results. Only download from trusted publishers. Private address literals, local names and credentials in embedded links are filtered in both modes.

Without `--output` the command only lists items. Select original zero-based indices in the destination edition with `--item` or omit it for all eligible root items. Magnet selections still apply. Each edition has a digest directory with index-prefixed filenames. SHA-1 hints never replace piece verification. Entries stay intact, including unknown file types and nested feeds. Older editions stay on disk.

Publish a HEAD for signed HTTP updates by including the BEP 39 endpoint and originator when creating it. Use the same publisher certificate on each revision. The endpoint receives an `info_hash` query parameter from the client and returns the next signed .torrent with HTTP 200.

```sh
btdefrag-server create-feed --name issues --output draft.torrent \
  --update-url https://updates.example/next --originator publisher.pem issue-1.torrent
btdefrag-server sign draft.torrent issues.torrent --certificate publisher.pem \
  --key private.pem --passphrase-file secret.txt
```

`--originator` accepts a PEM or DER certificate. The publisher embeds its DER bytes in `info` before hashing. Signing preserves this identity. A signed `update-url` in the originator's signature info takes precedence. Only share the published torrent after checking the legacy signing limitations above.

Publishers can supply a previous HEAD magnet with `--previous`, an older archive magnet with `--archive-next` or an update magnet with `--bep46-source`. Use `--archive` for an archive edition, which permits only the older archive link.

### Download from multiple swarms

Pair each `--source` with a `--torrent` in the same order. Use a 40-digit wire hash or a full 64-digit v2 hash in hexadecimal and a zero-based file index. Each `--torrent` accepts a path or a magnet URI. Use one source per torrent. All selected files must have the same byte size and can contain different versions. Replace the example hashes and paths below.

```sh
btdefrag download \
  --output /data/movie.mkv \
  --size 4294967296 \
  --source 0123456789abcdef0123456789abcdef01234567:0 --torrent source-a.torrent \
  --source fedcba9876543210fedcba9876543210fedcba98:3 --torrent source-b.torrent

# Monitor downloads
btdefrag downloads
```

The first source owns `--output`. Additional versions get a sibling path such as `movie.mkv.<full-info-hash>`. The server stages each source in the output directory, so allow up to one file’s worth of space per source. Each version becomes available as soon as it verifies. The other swarms keep running. Identical versions share an output. If a sibling finishes before an identical primary, the server hard-links the primary name to that sibling. Existing files with different content are never overwritten. The CLI lists distinct paths and reports verified bytes across sources, including shared bytes.

For example, two 4 GiB versions that differ in one piece count as 8 GiB of verified data. Each version needs its own differing piece. If a piece has no available peer, only the version that needs it waits. Cancelling leaves published versions intact.

## Status

btdefrag is under active development.

- **Seeding**: functional. Content-based file resolution, partial piece verification, tracker announces, choking algorithm, multi-torrent concurrent seeding.
- **Downloading**: implemented. Multi-source downloads across swarms with different piece sizes, in-memory block assembly, v1 and v2 piece verification, SHA-256 finalization.
- **DHT**: implemented. Use `--dht-listen 0.0.0.0:6881` for public swarm discovery. Private swarms stay tracker-only.
- **Discovery**: `search` and `find-alternatives` query Bitmagnet. A `VERIFIED` alternative matches the compared interior pieces. Boundary bytes can still differ. A `PARTIAL` result includes matching and mismatching piece counts. Files with zero matches among comparable pieces are omitted. A `SIZE ONLY` result has no comparable pieces.

## Protocol support

The table covers the 47 non-deferred protocol specifications in [bittorrent.org](bittorrent.org), including drafts. Follow the BEP number for the specification, the feature for its implementation and the Spock links for its models. The sections above describe opt-in features and interoperability limits.

Run `nix develop -c check-beps` to format-check and lint the [Spock](https://github.com/leostera/spock) models, run exact searches without cached results and replay Rust observations. The Nix server package also runs these checks. The workspace command includes the Spock tests that ordinary `cargo test` skips. It combines Spock’s JSON coverage reports across scenarios. An untested model, an unexercised action or an unchecked property fails the suite. The drivers check the actions they expose. Replays check observed fields, leaving private model state unobserved.

The models explore bounded state spaces. The BEP 5 progress property checks all continuations of the lookup model. The lookup replay exercises the same transitions against the Rust implementation. Driver tests choose actions against real Rust code using local transports, files and SQLite. Other tests record how the implementation responds to inputs and use `spock trace` to compare the observations with the model. These checks do not establish live routing, NAT traversal or interoperability with every client.

Metainfo can have unsorted outer dictionary keys. The hashed info dictionary must be canonical. Duplicate keys and invalid private flags are rejected.

| BEP | Implementation | Behavior | Spock models |
| --- | --- | --- | --- |
| [3](bittorrent.org/bep_0003.rst) | [Core Protocol](btdefrag-server/src/bep/bep_0003/mod.rs) | Peer wire, HTTP tracker, SHA-1 verification | [main](spec/bep_0003.spock), [announce](spec/bep_0003_announce.spock), [progress](spec/bep_0003_progress.spock), [upload](spec/bep_0003_upload.spock), [web progress](spec/bep_0003_web_progress.spock) |
| [4](bittorrent.org/bep_0004.rst) | [Wire allocations](btdefrag-server/src/bep/bep_0004.rs) | Capability negotiation and reserved bits | [main](spec/bep_0004.spock) |
| [5](bittorrent.org/bep_0005.rst) | [DHT Protocol](btdefrag-server/src/bep/bep_0005/mod.rs) | Opt-in `--dht-listen`, PORT, bootstrap contacts and bounded peer store | [main](spec/bep_0005.spock), [fallback](spec/bep_0005_fallback.spock) |
| [6](bittorrent.org/bep_0006.rst) | [Fast Extension](btdefrag-server/src/bep/bep_0006.rs) | HaveAll/None, Reject, AllowedFast, Suggest | [main](spec/bep_0006.spock) |
| [7](bittorrent.org/bep_0007.rst) | [IPv6 Tracker](btdefrag-server/src/bep/bep_0007.rs) | `key` param, `peers6`, dual-stack announce orchestration, per-AF HTTP/UDP | [main](spec/bep_0007.spock), [receipt](spec/bep_0007_receipt.spock) |
| [9](bittorrent.org/bep_0009.rst) | [Metadata Transfer](btdefrag-server/src/bep/bep_0009.rs) | Authenticated magnets, metadata exchange and v2 layer retrieval | [main](spec/bep_0009.spock), [budget](spec/bep_0009_budget.spock), [discovery](spec/bep_0009_discovery.spock), [route](spec/bep_0009_route.spock) |
| [10](bittorrent.org/bep_0010.rst) | [Extension Protocol](btdefrag-server/src/bep/bep_0010.rs) | Directional IDs, additive updates, request limits | [main](spec/bep_0010.spock), [allocations](spec/bep_0010_allocations.spock) |
| [11](bittorrent.org/bep_0011.rst) | [Peer Exchange (PEX)](btdefrag-server/src/bep/bep_0011.rs) | Batched differences, per-source limits and peer withdrawal | [main](spec/bep_0011.spock), [route](spec/bep_0011_route.spock) |
| [12](bittorrent.org/bep_0012.rst) | [Multitracker](btdefrag-server/src/bep/bep_0012.rs) | Tiered announce, shuffle, success-to-front | [main](spec/bep_0012.spock), [selection](spec/bep_0012_selection.spock) |
| [14](bittorrent.org/bep_0014.rst) | [Local service discovery](btdefrag-server/src/bep/bep_0014.rs) | Opt-in public swarm announcements over IPv4 and IPv6 multicast | [main](spec/bep_0014.spock) |
| [15](bittorrent.org/bep_0015.rst) | [UDP Tracker](btdefrag-server/src/bep/bep_0015.rs) | Binary connect-announce, transparent dispatch | [main](spec/bep_0015.spock), [registration](spec/bep_0015_registration.spock) |
| [16](bittorrent.org/bep_0016.rst) | [Super-seeding](btdefrag-server/src/bep/bep_0016.rs) | Selective announcements for initial distribution | [main](spec/bep_0016.spock), [inventory](spec/bep_0016_inventory.spock), [reassign](spec/bep_0016_reassign.spock) |
| [17](bittorrent.org/bep_0017.rst) | [HTTP seeding](btdefrag-server/src/bep/bep_0017.rs) | Opt-in piece requests and public seed endpoint | [main](spec/bep_0017.spock), [publication](spec/bep_0017_publication.spock) |
| [19](bittorrent.org/bep_0019.rst) | [Webseeds](btdefrag-server/src/bep/bep_0019/mod.rs) | HTTP(S) file ranges and mirror fallback | [main](spec/bep_0019.spock), [leases](spec/bep_0019_leases.spock) |
| [20](bittorrent.org/bep_0020.rst) | [Peer ID Conventions](btdefrag-server/src/bep/bep_0020.rs) | Azureus-style `-BD0010-`, client identification | [main](spec/bep_0020.spock) |
| [21](bittorrent.org/bep_0021.rst) | [Partial Seeds](btdefrag-server/src/bep/bep_0021.rs) | upload_only handshake, paused announce event | [main](spec/bep_0021.spock) |
| [23](bittorrent.org/bep_0023.rst) | [Tracker peer lists](btdefrag-server/src/bep/bep_0023.rs) | Compact IPv4 and IPv6, expanded peers and handshake identity checks | [main](spec/bep_0023.spock), [refresh](spec/bep_0023_refresh.spock) |
| [24](bittorrent.org/bep_0024.rst) | [External address](btdefrag-server/src/bep/bep_0024.rs) | Tracker and peer consensus per address family | [main](spec/bep_0024.spock), [priority](spec/bep_0024_priority.spock) |
| [25](bittorrent.org/bep_0025.rst) | [Cache discovery](btdefrag-server/src/bep/bep_0025.rs) | Optional ISP tracker for confirmed public swarms | [main](spec/bep_0025.spock) |
| [27](bittorrent.org/bep_0027.rst) | [Private torrents](btdefrag-server/src/bep/bep_0027.rs) | Tracker-only discovery, per-swarm tracker selection and peer revocation | [main](spec/bep_0027.spock), [queue](spec/bep_0027_queue.spock) |
| [29](bittorrent.org/bep_0029.rst) | [uTP](btdefrag-server/src/bep/bep_0029/mod.rs) | Optional UDP transport, delay-based congestion control and TCP fallback | [main](spec/bep_0029.spock), [handoff](spec/bep_0029_handoff.spock), [loss](spec/bep_0029_loss.spock), [magnet](spec/bep_0029_magnet.spock), [open](spec/bep_0029_open.spock) |
| [30](bittorrent.org/bep_0030.rst) | [Merkle hash torrents](btdefrag-server/src/bep/bep_0030.rs) | Root-only v1 metadata, hashpiece exchange and proof persistence | [main](spec/bep_0030.spock) |
| [31](bittorrent.org/bep_0031.rst) | [Failure retry](btdefrag-server/src/bep/bep_0031.rs) | Timed backoff and persisted tracker refusals | [main](spec/bep_0031.spock) |
| [32](bittorrent.org/bep_0032.rst) | [IPv6 DHT](btdefrag-server/src/bep/bep_0032.rs) | Separate tables, dual-family bootstrap, compact contacts and address-specific PORT | [main](spec/bep_0032.spock), [envelope](spec/bep_0032_envelope.spock) |
| [33](bittorrent.org/bep_0033.rst) | [DHT scrape](btdefrag-server/src/bep/bep_0033.rs) | Estimate public swarm sizes when tracker data is unavailable | [main](spec/bep_0033.spock) |
| [34](bittorrent.org/bep_0034.rst) | [DNS tracker preferences](btdefrag-server/src/bep/bep_0034.rs) | TXT endpoint selection for eligible public trackers | [main](spec/bep_0034.spock) |
| [35](bittorrent.org/bep_0035.rst) | [Torrent signing](btdefrag-server/src/bep/bep_0035.rs) | Offline RSA signing, multiple publishers and explicit X.509 trust | [main](spec/bep_0035.spock) |
| [36](bittorrent.org/bep_0036.rst) | [Torrent RSS feeds](btdefrag-server/src/bep/bep_0036/mod.rs) | Preview, selected downloads and subscription refresh | [main](spec/bep_0036.spock), [media](spec/bep_0036_media.spock), [refresh](spec/bep_0036_refresh.spock), [trackers](spec/bep_0036_trackers.spock) |
| [37](bittorrent.org/bep_0037.rst) | [Anonymous BitTorrent](btdefrag-server/src/bep/bep_0037/mod.rs) | Outbound SOCKS5, proxy-side DNS and restricted discovery | [main](spec/bep_0037.spock), [targets](spec/bep_0037_targets.spock), [web](spec/bep_0037_web.spock) |
| [38](bittorrent.org/bep_0038.rst) | [Local data hints](btdefrag-server/src/bep/bep_0038.rs) | Find verified copies in the local file catalog | [main](spec/bep_0038.spock), [feeds](spec/bep_0038_feeds.spock), [progress](spec/bep_0038_progress.spock), [registration](spec/bep_0038_registration.spock) |
| [39](bittorrent.org/bep_0039.rst) | [Torrent updates](btdefrag-server/src/bep/bep_0039/mod.rs) | Manual fetch and automatic subscriptions pinned to a BEP 35 publisher | [main](spec/bep_0039.spock), [admission](spec/bep_0039_admission.spock), [publication](spec/bep_0039_publication.spock) |
| [40](bittorrent.org/bep_0040.rst) | [Canonical peer priority](btdefrag-server/src/bep/bep_0040.rs) | Address consensus, dial order and peer replacement | [main](spec/bep_0040.spock) |
| [41](bittorrent.org/bep_0041.rst) | [UDP tracker options](btdefrag-server/src/bep/bep_0041.rs) | Announce URL path and query | [main](spec/bep_0041.spock) |
| [42](bittorrent.org/bep_0042.rst) | [DHT security extension](btdefrag-server/src/bep/bep_0042/mod.rs) | Address-bound node IDs and storage token checks | [main](spec/bep_0042.spock) |
| [43](bittorrent.org/bep_0043.rst) | [Read-only DHT](btdefrag-server/src/bep/bep_0043.rs) | Query without offering routing service | [main](spec/bep_0043.spock), [extensions](spec/bep_0043_extensions.spock) |
| [44](bittorrent.org/bep_0044.rst) | [DHT data store](btdefrag-server/src/bep/bep_0044/mod.rs) | Immutable and signed mutable items, conditional reads and compare-and-swap | [main](spec/bep_0044.spock), [listeners](spec/bep_0044_listeners.spock) |
| [45](bittorrent.org/bep_0045.rst) | [Multiple DHT addresses](btdefrag-server/src/bep/bep_0045.rs) | Independent IDs, source-specific replies and tokens, staggered lookups | [main](spec/bep_0045.spock), [restart](spec/bep_0045_restart.spock) |
| [46](bittorrent.org/bep_0046.rst) | [Signed torrent updates](btdefrag-server/src/bep/bep_0046.rs) | Publish, poll and select public revisions with durable sequence checks | [main](spec/bep_0046.spock) |
| [47](bittorrent.org/bep_0047.rst) | [Padding/File Attributes](btdefrag-server/src/bep/bep_0047.rs) | Padding detection, attr field parsing | [main](spec/bep_0047.spock) |
| [48](bittorrent.org/bep_0048.rst) | [Tracker scrape](btdefrag-server/src/bep/bep_0048.rs) | HTTP and UDP statistics for selected hashes | [main](spec/bep_0048.spock) |
| [49](bittorrent.org/bep_0049.rst) | [Distributed torrent feeds](btdefrag-server/src/bep/bep_0049.rs) | Create, inspect and retrieve HEAD and archive items | [main](spec/bep_0049.spock) |
| [50](bittorrent.org/bep_0050.rst) | [DHT publish/subscribe](btdefrag-server/src/bep/bep_0050/mod.rs) | Best-effort signed updates on a separate topic network | [main](spec/bep_0050.spock), [port](spec/bep_0050_port.spock), [publication](spec/bep_0050_publication.spock) |
| [51](bittorrent.org/bep_0051.rst) | [DHT sampling](btdefrag-server/src/bep/bep_0051.rs) | Live peer-store sampling and explicit requests | [main](spec/bep_0051.spock) |
| [52](bittorrent.org/bep_0052.rst) | [Protocol v2](btdefrag-server/src/bep/bep_0052/mod.rs) | V2 and hybrid downloads, Merkle proofs and hybrid handshake upgrade | [main](spec/bep_0052.spock), [expansion](spec/bep_0052_expansion.spock) |
| [53](bittorrent.org/bep_0053.rst) | [Magnet file selection](btdefrag-server/src/bep/bep_0053.rs) | Combined ranges, zero-length files and repeated links | [main](spec/bep_0053.spock), [catalog](spec/bep_0053_catalog.spock), [feeds](spec/bep_0053_feeds.spock), [resume](spec/bep_0053_resume.spock), [windows](spec/bep_0053_windows.spock) |
| [54](bittorrent.org/bep_0054.rst) | [Piece withdrawal](btdefrag-server/src/bep/bep_0054.rs) | Negotiated lt_donthave, FAST rejection and live detach | [main](spec/bep_0054.spock), [detach](spec/bep_0054_detach.spock), [reroute](spec/bep_0054_reroute.spock), [window](spec/bep_0054_window.spock) |
| [55](bittorrent.org/bep_0055.rst) | [Holepunch](btdefrag-server/src/bep/bep_0055.rs) | Negotiated uTP introductions between public peers | [main](spec/bep_0055.spock), [identity](spec/bep_0055_identity.spock), [reservations](spec/bep_0055_reservations.spock), [shared](spec/bep_0055_shared.spock) |

### Deferred by the specification

| BEP | Description                    | Reason                                |
| --- | ------------------------------ | ------------------------------------- |
| [8](bittorrent.org/bep_0008.rst) | Tracker Peer Obfuscation       | Deferred in spec                      |
| [18](bittorrent.org/bep_0018.rst) | Search Engine Specification    | Deferred in spec                      |
| [22](bittorrent.org/bep_0022.rst) | Local Tracker Discovery        | Deferred in spec                      |
| [26](bittorrent.org/bep_0026.rst) | Zeroconf Peer Advertising      | Deferred in spec                      |
| [28](bittorrent.org/bep_0028.rst) | Tracker Exchange               | Deferred in spec                      |
