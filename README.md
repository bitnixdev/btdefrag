# btdefrag

File-centric, content-addressed BitTorrent daemon and CLI. Tracks files by SHA-256 so a single file on disk can back multiple torrents across different directory layouts and piece sizes.

## Philosophy

- **Files are the atoms; torrents are views.** Content (SHA-256) is identity, not path or torrent. Adding a `.torrent` resolves entries to existing managed files with no data duplication.
- **Multi-source across swarms.** Download a file from multiple torrents with different piece lengths by translating through file-relative byte ranges.
- **Partial seeding is first-class.** Verify and seed whatever pieces you already have, and attach more paths later.
- **Torrents are an implementation detail.** The goal is file-level sharing and retrieval rather than per-torrent management.

## Quick start

Enter the Nix dev shell, build, and start the daemon:

```sh
nix develop
cargo build --workspace --locked --release
./target/release/btdefrag-server
```

Resuming a paused file checks its content and rechecks the verified copy before restoring piece credit. For pieces that span files, the server also rechecks the neighboring files that supplied bytes. If a contributing file changes, a selected location is removed, or torrent memberships change during resume, the server rejects the outdated result. Resuming a file does not restart a torrent you explicitly stopped.

### Choosing a scan mode

Both modes register files by content and verify pieces before sharing. **Exhaustive** is the default. It searches for overlap even in truncated files, files with appended data and downloads with holes. A single matching nonzero piece can make a partial copy useful. Searching for that piece at every eligible torrent alignment can require hashing the same bytes many times.

Choose **Fast scan** in Activity, run `btdefrag scan --fast /data/media`, or send `{"path":"/data/media","fast":true}` to `POST /api/scan`. Fast scans check known bindings and look for new copies of the exact expected size. Use an exhaustive scan to recover unfamiliar partial copies, including exact-size copies with a damaged sample. A fast miss never suppresses that later search.

If an edit breaks a binding, the scan withdraws the old piece credit. When no alternate copy can take over, a fast scan remembers the former path for that file entry until the scan finishes. It checks that copy even if its size changed or its sample was damaged. Only pieces that pass verification become available again.

Upgrade the server before using a newer CLI. An older server can ignore the new option and run an exhaustive scan. During reconciliation, check `pipeline.matching.fast` in `GET /api/scans/status`.

Fast scans use file sizes, known file identities and bound paths to narrow the search before loading piece hashes. For v1, a file can start inside a piece. With 16 MiB pieces and a file starting 3 MiB into a piece, the first independent sample starts 13 MiB into the file. The server groups matching sizes and byte ranges so one read can screen multiple entries. It skips known zero pieces when possible. A v2 file can use its stored Merkle root. A hit still requires verification, including both proofs for hybrids. A file entirely inside a shared piece needs other evidence to be identified independently.

An unchanged v1 binding needs no comparison against itself. Fast scans verify missing coverage in the background when the layout has more than 64 MiB of bound files and supports bounded verification. A completed scan can therefore have checks pending. Activity and Browse show the remaining work. `GET /api/scans/status` reports `background.pending`, `background.pieces_remaining` and `background.retrying` across scans. The remaining count includes positions with missing data. Only verified pieces become available.

The background verifier saves progress after each 4 GiB window. Restarting resumes from the last published window, and a second fast scan keeps that progress. The verifier can keep a previously verified piece without reading it again when all contributing paths still match their registered device, inode, size and modification time. Missing credit always requires a piece hash check before sharing.

For a new, unbound v1 file over 64 MiB, a fast scan can locate the file when exactly one same-size candidate passes the nonzero piece check. Only that piece becomes available immediately. The remaining bytes, including shared boundaries, go into the durable background queue. A crash before that handoff leaves the whole file due for verification. If two or more candidates pass, the server compares all of those copies in full to select the best one.

For other new bindings and replacements in a large existing v1 layout, fast scans can verify just the pieces touching those files, including shared boundaries. Unrelated pieces keep their existing credit or pending checks. Moves and previously required full checks still verify the whole layout. Exhaustive scans retain their full search.

Fast scans refresh unchanged registered paths in batches, including when resuming a completed directory walk. Each path still gets a fresh filesystem check. Edits, withdrawals, retries and unresolved registrations go through the usual registration queue.

Once a fast scan has finished its required checks and retired its checkpoint, the server can delete temporary discovery records in the background. This applies to scans with more than 1,024 observations and no staged registrations. A subsequent scan finishes any interrupted cleanup before opening its checkpoint.

Checkpoints remember the mode across pauses and restarts. To switch one interrupted scan to fast matching on startup, pass `--fast-scan-recovery RUN_ID` to `btdefrag-server` or set `BTDEFRAG_FAST_SCAN_RECOVERY` to its numeric ID. This applies only to that unpaused checkpoint. Get the current ID from `pipeline.run_id` in `GET /api/scans/status`.

To compare both modes locally, run `nix develop -c cargo test --release --locked -p btdefrag-server --lib compare_reconciliation_at_scale -- --nocapture`. The benchmark times reconciliation after registration, including SQLite and final verification. All 64 synthetic files have a matching size among 2,250 v1 entries. Both modes must credit the same four pieces.

Use `nix develop -c cargo test --release --locked -p btdefrag-server --lib compare_known_binding_reconciliation -- --nocapture` to measure a 512 MiB existing binding. Substitute `compare_new_large_matches` to measure a first match or `compare_equal_size_miss` to add a same-size file that fails the sample. Each reports foreground latency and total time through piece verification separately.

Use `compare_many_registered_torrents` to time metadata loading with 2,500 unrelated torrents. Run `compare_large_fast_inventory` to measure two consecutive fast reconciliations over 567,585 synthetic catalog paths, 5,907 file entries and 103,242 pieces. Only 1,069 candidate files exist on disk. The test uses 4 KiB pieces to keep total payload near 200 MiB. These timings exclude discovery and registration.

Use `compare_scan_retirement` to measure completion and cleanup separately with 567,585 observations in an on-disk SQLite database.

### Scan progress and recovery
**Pause scan** stops discovery, hashing and registration at a committed boundary. It does not pause file sharing or undo completed changes. An in-flight read may finish, but the old scan cannot publish more work after pause. Paused scans stay paused across restart; use **Resume scan**, not a new request for the same roots. Pause is available during registration, not final torrent reconciliation. The HTTP equivalent is `POST /api/scans/{id}/pause?lease={lease}` with the active pipeline lease.

**Cancel scan** → **Discard checkpoint** permanently stops a registering scan or removes a saved checkpoint. It keeps files on disk and registrations already committed. It does not restart automatically. To scan those roots again, start a new scan. The HTTP equivalent is `POST /api/scans/{id}/cancel?lease={lease}`. Like pause, cancellation is unavailable during final reconciliation. A stale lease or pending evidence needed to protect a bound file or verify a committed binding returns HTTP 409 rather than dropping that protection. Hash workers stop between buffers; an OS read already in progress can still block.

**Browse** and **Activity** list unfinished checkpoints four at a time, excluding the active scan. In Browse, open the scan indicator or **Unfinished scans**. Use **Next scans** and **First scans** without changing your file search. Both APIs accept an independent `scan_after` cursor. A checkpoint means work has not retired, not that a worker is currently running. The last failed recovery root check stays visible even if another scan succeeds. Restore the original mount before selecting **Resume scan**. This queues the saved run, not a new walk. The server checks all original root identities again, including for multi-root requests. If you explicitly removed **every** root from the library, recovery only settles pending catalog work. It does not walk, hash or register anything from a replacement mount. Removing a path from just one torrent does not count. Paused scans still require an explicit resume. It preserves completed directories, staged digests and retry limits. If an unfinished checkpoint has exhausted transient reads, **Resume and retry reads** (`&retry_reads=true`) gives just those observations a new retry budget after root validation. Ordinary resume and restart preserve exhausted reads. Neither option resets pending backoff timers. For a completed scan, start a new scan to revisit failed paths. A stale or retired checkpoint cannot start another scan. The HTTP equivalent is `POST /api/scans/{id}/resume?lease={lease}` using the current checkpoint's lease. `GET /api/scans` includes all unretired runs in ID order; use the returned `next` value as `?after=` for the next page. Checkpoint flags use indexed lookups, not directory walks.

Scan failures are grouped by discovery, exhausted reads, other preparation, registration and reconciliation. Scheduled retries are not failures. During a scan the UI shows up to five examples; reconciliation errors are counted on completion. The UI uses `GET /api/scans/status` for scan timers and opts into `scan_progress` invalidations via `/api/events?scan_progress=true`. Older subscribers still receive `data_changed`. Registration changes, other mutations and lagged events still refresh the whole page.

Activity tracks scans started by the CLI, web UI or startup recovery, with one scan admitted at a time. Disconnecting the CLI does not cancel the scan. A slow gRPC reader may miss intermediate counters; the final response still includes all paths and errors. The dashboard shows discovery, hashing, registration and torrent matching separately. Final matching reports the current operation, match attempt, membership batches and completed verification checks. Checks include failed attempts and retries, not a count of successfully shared torrents. The last update can be older than the current HTTP sample during long comparisons. A scan can register files and check early matches before discovery finishes. The optional `scan.pipeline` object in dashboard JSON reports the durable run ID and counters for this attempt (not previous boots). Active jobs include identity lookups and cache hits. Unfinished files include active jobs and delayed retries. Stage timers measure time since observed output. Discovery reports its current directory or database operation and counts each committed batch, including empty directories, as progress. Unfinished bytes use file sizes at discovery, including whole files still being prepared, not predicted disk reads. The oldest hash job age runs from dispatch to collection, including preparation and waits. Jobs waiting for shared hash capacity are a subset of active jobs, not extra work. Registration shows additions and edits independently. Writer admission includes pool checkout; opening the transaction is separate. Edits waiting for catalog pickup are distinct from edits already being applied. The oldest registration age measures the first outstanding receipt in this attempt, not time spent on that file or across restarts. It is omitted if unavailable. A quiet counter does not prove a worker has stopped. During a quiet scan, SSE requests a dashboard refresh every two seconds.

Directory scans start hashing as paths are discovered. When new paths arrive during a backlog, the scheduler alternates up to eight recent paths with the oldest waiting work. It does not interrupt reads already in progress. The server defaults to one concurrent hash per available CPU (up to 32; four if CPU availability is unknown). Use `--scan-workers N` or `BTDEFRAG_SCAN_WORKERS=N` (1–32) to override it. Scans and explicit attachment imports share that hash limit. Managed-file probes for exact sizes, v2 roots and partial matches share the same queue, yielding between candidates and leaving at least one slot for hashing. Scan index searches use that queue in turns of up to 64 candidates or 16 MiB of declared file sizes, whichever comes first. A larger file gets its own turn. When equally good matches share boundaries with neighboring files, their scores are checked one piece per turn. Eligible v1 neighbor and final rechecks share the same limit, yielding after at most 64 pieces or 16 MiB (at least one piece). With one configured worker, one probe may run alongside the single hash. Start low on spinning disks; concurrent reads can increase seeking. Before publishing verified v1 ranges, a worker rechecks the winning paths and their neighbors one torrent at a time. Each active hash of a file at least 8 MiB uses a reader thread and two 256 KiB buffers.

A scan can detect an in-place edit through a new hardlink even when the original name is outside the scanned directory. Registration blocks affected live reads while the edit is pending and checks each recorded sibling before assigning it the new content identity. If the scanned name points to another inode after a restart, the server checks the remaining copies before publishing that replacement. A previously edited hardlink can keep its piece credit if its original bytes were restored and verify again. If no copy verifies and a read fails, the replacement stays pending and affected reads stay blocked. If you remove the only scanned name from the library before recovery, the scan checks remaining copies without registering the removed path again. A verified copy can keep its pieces; a mismatch loses credit. If no copy verifies and a read fails, recovery stays pending. A missing path alone is not a removal request. A scan cannot reroute sharing to a path removed during that scan or detached from that torrent, even if the path was separately registered again before replay.

If a file changes or becomes unreadable after preparation but before registration, the server rejects the old result. Healthy additions can still register and reach matching. The scan keeps a checkpoint and blocks sharing through the affected paths. If saving that withdrawal fails, the server checks the original preparation stamp before reopening a seed view for the path or its recorded hardlinks. Before recovery replaces or discards that stamp, it checks the remaining bound hardlinks and saves any needed withdrawals. Resume the scan or restart the server to check the file again. Removing a path from the library still takes precedence over a late result.

During a scan, registration queues potential exact matches for unbound files. The catalog can process controls and edits while a worker loads each queued page, candidate paths and torrent proofs. Complete, independently verifiable matches can start seeding before registration finishes. The first eligible addition can wake matching as soon as registration commits. Otherwise, every 250 ms the server can start one page of up to 32 candidate paths and eight torrents, with a 64 MiB size budget on each side. These limits apply only to early matching. The final pass considers the entire scan under the selected mode, including larger files and shared boundary pieces. It loads and rechecks managed candidates, target files and verification proofs in the background. Starting or stopping unrelated seeding views does not restart matching. If concurrent changes invalidate four consecutive attempts, the scan reports an error and stays pending for retry or restart. For eligible v1 layouts, final verification handles up to 16,384 files and 262,144 pieces in the background and replaces piece availability in one transaction. Early checks stay limited to 256 files and 4,096 pieces. File controls stay available during those reads. Other layouts use the general verification path.

Interrupted scans resume at startup when the original roots are available. A new scan binding and its pending verification are saved together. During final matching, the catalog can serve controls while updating cached misses and checking each winning path. A conflicting library change discards the remaining choices and starts a fresh search without losing earlier verification requests. For complete files found at a new path, the server checks that the old path is gone in the background, then switches the binding and removes the vanished location in the same transaction. After a restart the server rechecks the current layout even if the scan would no longer select that path as a new match. The server looks for missing memberships without holding the database writer, then rechecks and repairs up to 128 at a time. If the final search fails or the database rejects a binding, the server finishes other queued verifications and keeps the scan for retry. Background v1 verification publishes the pieces it could authenticate. The catalog continues to serve controls during both piece reads and the final file identity check. After a transient read error, it retries the topic once after at least 250 ms, serving controls and checking other topics during the wait. If that retry fails, verification stays pending for restart or an explicit rescan. Known holes, measured truncations and digest mismatches alone do not require a retry. A resumed scan takes over immediately; late results from the previous attempt cannot register paths. Detaching a path from one torrent keeps that path out of matching for that torrent in all outstanding scans, even after restart. Other torrents can still use it. A new scan after those runs finish can match it again. If a file changes during hashing, disappears, or hits a transient read error, the server retries after 250 ms, 1 s, then 4 s. Other paths keep moving. Restarting preserves the retry budget. After the final failure, start a new scan once the file is stable.

Explicit attachments run one at a time. The server walks the requested paths and hashes files in the background, registers up to 32 files at a time, then searches managed files. Each page commits changed identities and piece withdrawals together. Cancelling an attachment discards pending work, not files already registered. The server checks selected paths again in the background before committing the attachment. Existing verified pieces stay available during search and confirmation unless invalidated. A conflicting removal or detach cancels the pending attachment; retry it only if you still want those paths attached. Attaching files to a stopped torrent does not start seeding. After a restart, resubmit interrupted attachments.

The web API uses the configured download directory for uploads and magnets when the data directory is omitted or blank. An explicit path overrides it for that submission. `GET /api/activity` reports the default. `POST /api/torrents/upload?background=true` returns HTTP 202 after the server saves the metadata and a recoverable matching request. Activity shows queued and running jobs plus the last eight outcomes since server startup. Check counts include index probes and verification attempts, so a path may contribute more than once. Omitting `background` waits for the final result.

Uploads and resolved magnets queue local matching when the server saves their metadata. The server admits up to 64 live matches at once. With at least two probe slots, the next upload can search for local files alongside the current job. Directory imports, library updates and replies for live matches stay in arrival order. When the queue fills, background web uploads return a retryable error. Other submissions wait before entering the command channel, so a full queue leaves file controls responsive. Before publishing a match, a worker waits for progress delivery and rechecks file metadata while the catalog continues serving controls. After a restart, the server retries interrupted matches against previously managed locations, alternating with live matches when both are waiting. For non-exact matches, the server checkpoints completed pages. On restart it checks metadata for the saved prefix and rereads winning candidates, skipping unchanged losing files. Changed evidence forces a fresh search. Exact lookups and searches with evolving Merkle proofs start over. If no file could be bound and a managed candidate had a transient read failure, the server keeps the manifest for up to three more startup attempts. When a retry slot is available (32 waiting), it also tries once after at least 250 ms without consuming another startup attempt. Waiting does not occupy a matching worker or delay shutdown. Retries use only previously admitted managed locations, never an explicit import directory. Healthy matches can still be shared even when another candidate is unreadable. If you supplied an explicit data directory, submit it again to import unregistered files. Startup never assumes the same directory still points to the same storage.

The scan panel reports average hashing throughput, file rate, logical bytes remaining and estimated hashing time. Remaining bytes can grow during discovery. Unchanged files and hardlinks that reuse a digest advance logical progress without counting the same bytes again.

Reconciliation compares batches concurrently using up to four shared probe slots, subject to the scan worker limit above. Activity shows the current attempt's candidate count and the number of workers comparing files. Fast scans count only shortlisted paths. Counts advance as batches finish, including cached misses in exhaustive mode. During background verification, Activity shows how many pieces of the current layout have been checked, including missing pieces. A single large file can keep one worker busy while others finish later batches. Equal matches retain their original candidate order. Checking shared boundaries and publishing matches follow comparison.

State lives in SQLite under the platform data directory (`btdefrag/btdefrag.db`; override with `--db` / `BTDEFRAG_DB`). Set `BITMAGNET_DB` to a PostgreSQL connection string for Bitmagnet search and alternative lookup.

Use the CLI in another terminal (connects to `http://[::1]:50051`; override with `BTDEFRAG_SERVER`). Both processes must see the same file paths:

```sh
export PATH="$PWD/target/release:$PATH"
btdefrag health
btdefrag scan /data/media
btdefrag seed my-torrent.torrent
btdefrag files
btdefrag torrents
```

The web UI opens **Browse** at `/`. Pick a disk folder, then a matching torrent. Select an original file entry to see all its tracked copies and source torrents. Source links follow the same content into another release, even when the names differ. **Pause** and **Resume** apply to that content across every source. Choose **Has pieces** for files with at least one verified piece, **Gaps** for entries with missing pieces or **Details** for seeding controls.

- **Filter torrent names** narrows the result list. Combine it with torrent state, shared files, multiple paths or paused files. **Unmatched** opens files with no source. Use **All files** to browse disk paths directly.
- Search a torrent name, original entry or disk path within the selected folder. In file results, search looks at disk paths. Text search is literal and ASCII case-insensitive. Press Enter for one or two characters.
- Enter `/media/music/` to open that folder. Enter `/media/music/live` for a case-sensitive path prefix across subfolders. A SHA-256 or hexadecimal prefix searches globally. Use at least eight digits or qualify shorter prefixes with `sha256:`.
- Bookmark your selection, including filters and pages. `/files` and `/torrents` open the corresponding Browse results. Links at `/files/<sha256>` and `/torrents/<hash>` open the corresponding Browse inspector. **Activity** holds downloads, pending magnets, uploads and directory scans.
- Upload, magnet and scan forms start with the server's download directory (`--default-download-dir` or `BTDEFRAG_DOWNLOAD_DIR`). Edit it for one submission or choose **Use default** to restore it. Paste one magnet URI into the multiline field. Enter adds a line break. Use **Add magnet** or Command/Ctrl+Enter to submit.
- Choose or drop multiple `.torrent` files in **Upload .torrent**. Keep the tab open while the browser sends them one at a time. **Retry** resends only rejected files. Once the server accepts a file, matching continues in the background. Follow its checks, errors and library link in **Activity**.
- Use **Filter files** to search original names, tracked paths and SHA-256 digests in the current torrent. Combine it with **Has pieces** or **Gaps**. A partially verified file can appear in both.
- Open torrent folders one level at a time. Each file shows its size and `have/total pieces` or a green **complete**. Click a filename to inspect a single file or cancel a transfer.
- Check a closed folder to download all available files below it. Open it to exclude files or subfolders. **Select page** checks visible files and whole folders. Checks persist across pages and filters. Choose the selected count to review, then **Download** to start the batch.
- **Details** opens the torrent inspector beside the current list. Use **Available**, **Downloading** or **Linked** to filter its files. The inspector also shows seeding controls, piece availability, the info hash and tracker hosts supplied by the magnet or torrent.
- **Configured public trackers** links to the server list in Settings. During metadata lookup, magnet trackers get the first attempt. Public trackers can help if lookup stalls or the magnet has no trackers. Once metadata resolves, public swarms use both lists and private torrents use only their own trackers.
- In **Activity**, combine a text search with **Active**, **Failed** or **Complete**. In **Settings**, one search filters tracker lists and active tracker URLs.

**Full size** compares the current length on disk with the catalog. Only piece verification establishes coverage for each source. A piece can span files. Peers and uploaded bytes belong to the torrent.

The download inspector shows verified bytes against the target file size. **Verified pieces** counts distinct pieces in the library and those staged by active downloads. **Details** shows the split when staged pieces are present. Seeding controls require pieces in the library.

**Details** also shows connected peers, how many are seeders, and the latest counts reported by a tracker. Trackers can overlap, so their counts are never added together. **Availability** counts copies of the rarest piece among connected peers, plus the fraction of pieces with another copy. Three complete remote copies give `3.0`. The calculation excludes your own pieces. A `≥` marks a lower bound while peers have yet to report their pieces.

Peer rows show the address and client when known, transfer totals for current connections and rates over the last five seconds. `GET /api/torrents/{hash}/swarm` returns this live snapshot or `null` when the swarm is inactive. Peer addresses are visible to anyone with API access.

**Transfer history** stays available after the torrent stops. It shows total payload bytes downloaded and uploaded, the last transfer in each direction and the last time a connected peer reported every piece. A tracker count or a complete copy spread across several peers cannot establish that last sighting. Times are UTC. An unknown time means no event has been recorded.

The totals include peer and HTTP seed transfers. Verifying a local file or reusing bytes from another torrent adds nothing. Upgrading preserves existing counters. The server cannot reconstruct previously unrecorded downloads or dates from local files. `GET /api/torrents/{hash}` returns `downloaded`, `uploaded`, `last_download_at`, `last_upload_at` and `last_seeder_seen_at`. The active swarm endpoint includes the same fields in `history`.

`GET /api/browse` pages the hierarchy and selected file. `GET /api/activity` supplies transfer and scan status. The older `/api/library` and `/api/dashboard` endpoints remain available. See [Browse](BROWSE.md) for query limits and the SQLite search index's disk and migration costs.

For the web UI at `http://[::1]:3000/`, run a Nix build (`nix build .#btdefrag-server`, which embeds the UI) or pass `--ui-dir` pointing to built UI assets (`nix build .#btdefrag-ui`).

Run `btdefrag-server --help` and `btdefrag --help` for all flags and subcommands.

### HTTP API

Fetch the OpenAPI 3.1 document at `GET /api/openapi.json`, `GET /api` or `GET /openapi.json`.
UI pages and API responses advertise it in the `Link` header with `rel="service-desc"`.
It describes every operation used by the web UI, including raw torrent uploads and the live event stream.
The API works without a UI bundle.

**No authentication is required.** Anyone who can reach the listener can read the catalog, scan server directories, change tracker settings and control transfers.
The default listener is loopback only (`[::1]:3000`). Keep it on a trusted interface or put access controls in front of it.
Set `--web-listen` or `BTDEFRAG_WEB_LISTEN` to change the address. An empty value disables both the API and UI.

```sh
base='http://[::1]:3000'
curl -fsS "$base/api/openapi.json" -o openapi.json
curl -fsS "$base/api/browse?view=files"
curl -N "$base/api/events?scan_progress=true"
```

Use a file's `sha256` for `GET /api/files/{id}` and its numeric `id` for mutations such as `POST /api/files/{id}/pause`.
Download requests use the original torrent entry's `index`. After a `data_changed` event, refetch the current view. For `scan_progress`, refresh `GET /api/scans/status`.

### Seeding behind NAT or a VPN

An idle seed can open a connection and upload any verified pieces the other peer requests. Each seed view samples one discovered contact at a time. It waits 1–4 seconds at startup and 15–30 seconds after each attempt, keeps up to four outbound connections and pauses sampling while a peer is interested. Seed views share a budget of two ordinary starts per second.

For public swarms with µTP enabled, a failed connection can trigger a [BEP 55](https://www.bittorrent.org/beps/bep_0055.html) introduction through a connected peer that advertised the target and its hole punching support. Both ends start µTP immediately. This needs a compatible intermediary and a UDP path that the VPN and NAT allow. Private swarms and anonymous proxy mode disable peer exchange and introductions.

### Reading server logs

Ordinary peer connections start 40–160 ms apart within a swarm. Failed endpoints cool down for 30 seconds, then 1, 2, 4 and at most 8 minutes. Retries start 180–400 ms apart. The 10-second connection and handshake deadline starts after the wait.

Set `RUST_LOG=info,btdefrag_server::swarm=debug` for outbound summaries. A connect timeout occurs before the transport connects. A handshake timeout occurs after that, while exchanging BitTorrent handshakes. Set `btdefrag_server::swarm::contacts=trace` to include individual failed addresses.

The server samples `matching.non_exact` every 30 seconds. This search can run alongside a directory scan and continue after registration finishes. Use `swarm` and `attempt` to follow a single torrent import or recovery (`scope=manifest`) or attachment (`scope=attachment`). Compare `phase`, `pages` and `checked` across samples. In the probe phase, `active_workers=0` can mean a wait for capacity. A worker holding the same `location_ids` can still be making progress. Compare `read_bytes` (including cached reads) with `index_hash_bytes` (including overlapping pieces). A warning reports how long the sample has stayed unchanged. The server keeps the original operation running.

Slow peer count and settings writes show `admission_ms` waiting behind other writers, `pool_ms` waiting for a connection and `execution_ms` in SQLite, including lock waits and commit.

One failed announce round can cover several tracker tiers. The warning shows a swarm hash prefix, event, failure count, next attempt and up to five endpoints with causes and timings. Set `RUST_LOG=info,btdefrag_server::tracker=debug` to see successful failovers and additional failures. Logs omit tracker credentials, paths, queries and free-form rejection text.

During scheduled tier announces, each failed endpoint in that swarm becomes eligible again after 30 minutes, then 1, 2, 4 and at most 8 hours. The next round can still try other endpoints. A successful response clears that endpoint’s delay. Restarting the swarm clears temporary delays. Explicit BEP 31 retry instructions take precedence, including permanent refusals that survive restart when retry storage is enabled.

### Explore the sample library

Run `nix run .#btdefrag-ui-preview` and open [Browse](http://127.0.0.1:8080/?preview=browse). Set `PORT` to choose another port. The preview uses the Browse toolbar across all three views and runs entirely on sample data. Pause and Resume affect one sample file across torrents until reload.

- **Browse** starts with disk roots and folders. Filter matching torrents by name, state and file condition. Follow **Also in** to see the same content under another torrent's filename. Choose **Has pieces** or **Gaps** to inspect coverage in the selected torrent. Try **Move** on a full-size copy to rehearse a rename across all its sources. No disk writes.
- **Related** groups shared files by torrent. Expand **Ubuntu LTS** to see the renamed desktop ISO. A file can appear in several groups and counts once in the total.
- **Compare** pairs filenames by SHA-256 and shows piece coverage on each side. Overlap measures shared bytes divided by the combined size of distinct files. Additional paths do not increase it.

See the [Browse walkthrough](BROWSE.md) for the 100,000-torrent fixture, query boundaries and safe relocation requirements.

## Roadmap

See [ROADMAP.md](ROADMAP.md).
