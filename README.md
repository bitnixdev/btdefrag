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

**Pause scan** stops discovery, hashing and registration at a committed boundary. It does not pause file sharing or undo completed changes. An in-flight read may finish, but the old scan cannot publish more work after pause. Paused scans stay paused across restart; use **Resume scan**, not a new request for the same roots. Pause is available during registration, not final torrent reconciliation. The HTTP equivalent is `POST /api/scans/{id}/pause?lease={lease}` with the active pipeline lease.

Files and Torrents also list the first four unfinished scan checkpoints outside the active web scan. A checkpoint means work has not retired, not that a worker is currently running. The last failed recovery root check stays visible even if another scan succeeds. Restore the original mount before selecting **Resume scan**. This queues the saved run, not a new walk. The server checks all original root identities again, including for multi-root requests. It preserves completed directories, staged digests and retry limits. If an unfinished checkpoint has exhausted transient reads, **Resume and retry reads** (`&retry_reads=true`) gives just those observations a new retry budget after root validation. Ordinary resume and restart preserve exhausted reads. Neither option resets pending backoff timers. For a completed scan, start a new scan to revisit failed paths. A stale or retired checkpoint cannot start another scan. The HTTP equivalent is `POST /api/scans/{id}/resume?lease={lease}` using the current checkpoint's lease. `GET /api/scans` includes all unretired runs in ID order; use the returned `next` value as `?after=` for the next page. Checkpoint flags use indexed lookups, not directory walks.

The dashboard shows discovery, hashing, registration and torrent matching separately. Final matching reports the current operation, match attempt, membership batches and completed verification checks. Checks include failed attempts and retries, not a count of successfully shared torrents. The last update can be older than the current HTTP sample during long comparisons. A scan can register files and check early matches before discovery finishes. The optional `scan.pipeline` object in dashboard JSON reports the durable run ID and counters for this attempt (not previous boots). Active jobs include identity lookups and cache hits. Unfinished files include active jobs and delayed retries. Stage timers measure time since observed output. Unfinished bytes use file sizes at discovery, including whole files still being prepared, not predicted disk reads. The oldest hash job age runs from dispatch to collection, including preparation and waits. Jobs waiting for shared hash capacity are a subset of active jobs, not extra work. Registration shows additions and edits independently. Writer admission includes pool checkout; opening the transaction is separate. Edits waiting for catalog pickup are distinct from edits already being applied. The oldest registration age measures the first outstanding receipt in this attempt, not time spent on that file or across restarts. It is omitted if unavailable. A quiet counter does not prove a worker has stopped. During a quiet scan, SSE requests a dashboard refresh every two seconds.

Directory scans start hashing as paths are discovered. When new paths arrive during a backlog, the scheduler alternates up to eight recent paths with the oldest waiting work. It does not interrupt reads already in progress. The server defaults to one concurrent hash per available CPU (up to 32; four if CPU availability is unknown). Use `--scan-workers N` or `BTDEFRAG_SCAN_WORKERS=N` (1–32) to override it. Scans and explicit attachment imports share that hash limit. Managed-file probes for exact sizes, v2 roots and partial matches share the same queue, yielding between candidates and leaving at least one slot for hashing. Scan index searches use that queue in turns of up to 64 candidates or 16 MiB of declared file sizes, whichever comes first. A larger file gets its own turn. When equally good matches share boundaries with neighboring files, their scores are checked one piece per turn. Eligible v1 neighbor and final rechecks share the same limit, yielding after at most 64 pieces or 16 MiB (at least one piece). With one configured worker, one probe may run alongside the single hash. Start low on spinning disks; concurrent reads can increase seeking. Before publishing verified v1 ranges, a worker rechecks the winning paths and their neighbors one torrent at a time. Each active hash of a file at least 8 MiB uses a reader thread and two 256 KiB buffers.

During a scan, registration queues potential exact matches for unbound files. The catalog can process controls and edits while a worker loads each queued page, candidate paths and torrent proofs. Complete, independently verifiable matches can start seeding before registration finishes. Every 250 ms the server can start one page of up to 32 candidate paths and eight torrents, with a 64 MiB size budget on each side. These limits apply only to early matching. The final pass still considers the whole scan, including larger files, partial matches and shared boundary pieces. It loads and rechecks managed candidates, target files and verification proofs in the background. Starting or stopping unrelated seeding views does not restart matching. If concurrent changes invalidate four consecutive attempts, the scan reports an error and stays pending for retry or restart. For eligible v1 layouts (up to 256 files and 4,096 pieces), it rechecks the files in the background and replaces piece availability in one transaction. File controls stay available during those reads. Other layouts use the general verification path.

Interrupted scans resume at startup when the original roots are available. A new scan binding and its pending verification are saved together. During final matching, the catalog can serve controls while updating cached misses and checking each winning path. A conflicting library change discards the remaining choices and starts a fresh search without losing earlier verification requests. For complete files found at a new path, the server checks that the old path is gone in the background, then switches the binding and removes the vanished location in the same transaction. After a restart the server rechecks the current layout even if the scan would no longer select that path as a new match. The server looks for missing memberships without holding the database writer, then rechecks and repairs up to 128 at a time. If the final search fails or the database rejects a binding, the server finishes other queued verifications and keeps the scan for retry. Background v1 verification publishes the pieces it could authenticate. The catalog continues to serve controls during both piece reads and the final file identity check. After a transient read error, it retries the topic once after at least 250 ms, serving controls and checking other topics during the wait. If that retry fails, verification stays pending for restart or an explicit rescan. Known holes, measured truncations and digest mismatches alone do not require a retry. A resumed scan takes over immediately; late results from the previous attempt cannot register paths. Detaching a path from one torrent keeps that path out of matching for that torrent in all outstanding scans, even after restart. Other torrents can still use it. A new scan after those runs finish can match it again. If a file changes during hashing, disappears, or hits a transient read error, the server retries after 250 ms, 1 s, then 4 s. Other paths keep moving. Restarting preserves the retry budget. After the final failure, start a new scan once the file is stable.

Explicit attachments run one at a time. The server walks the requested paths and hashes files in the background, registers up to 32 files at a time, then searches managed files. Each page commits changed identities and piece withdrawals together. Cancelling an attachment discards pending work, not files already registered. The server checks selected paths again in the background before committing the attachment. Existing verified pieces stay available during search and confirmation unless invalidated. A conflicting removal or detach cancels the pending attachment; retry it only if you still want those paths attached. Attaching files to a stopped torrent does not start seeding. After a restart, resubmit interrupted attachments.

Uploads and resolved magnets queue local matching when the server saves their metadata. The server admits up to 64 live matches at once. Further submissions wait before entering the command channel, so a full matching queue does not block file controls. Before publishing a match, a worker waits for progress delivery and rechecks file metadata while the catalog continues serving controls. After a restart, the server retries interrupted matches against previously managed locations, alternating with live matches when both are waiting. For non-exact matches, the server checkpoints completed pages. On restart it checks metadata for the saved prefix and rereads winning candidates, skipping unchanged losing files. Changed evidence forces a fresh search. Exact lookups and searches with evolving Merkle proofs start over. If no file could be bound and a managed candidate had a transient read failure, the server keeps the manifest for up to three more startup attempts. When a retry slot is available (32 waiting), it also tries once after at least 250 ms without consuming another startup attempt. Waiting does not occupy a matching worker or delay shutdown. Retries use only previously admitted managed locations, never an explicit import directory. Healthy matches can still be shared even when another candidate is unreadable. If you supplied an explicit data directory, submit it again to import unregistered files. Startup never assumes the same directory still points to the same storage.

The dashboard reports average hashing throughput, file rate, logical bytes remaining and estimated hashing time. Remaining bytes can grow during discovery. Unchanged files and hardlinks that reuse a digest advance logical progress without counting the same bytes again.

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

The web UI opens **Files** at `/` or `/files`. Browse indexed folders, including paths not matched to a torrent. The server returns at most 64 entries per request (`GET /api/library`); the URL preserves folder, search and cursor. No live directory walk is needed.

- Enter `/media/music/` to open a folder, or `live*` for immediate children starting with `live`.
- Enter `/media/music/live` for a literal, case-sensitive path prefix across subfolders. Plain text searches paths recursively in the current folder (ASCII case-insensitive).
- Enter a SHA-256 or hexadecimal prefix (at least eight digits, or use `sha256:abc` for shorter prefixes) to find content globally. Folder and path results show each location; hash results group copies.

Bookmark `/files/<sha256>` to see all locations and swarm memberships. “Full size” compares the current path length to the catalog, not a fresh hash check. A swarm can have fewer pieces available even when the file is complete, for example when a piece crosses into an unselected file. Peer and upload counters belong to each torrent, not to the file. The torrent dashboard is at `/torrents`.

For the web UI at `http://[::1]:3000/`, run a Nix build (`nix build .#btdefrag-server`, which embeds the UI) or pass `--ui-dir` pointing to built UI assets (`nix build .#btdefrag-ui`).

Run `btdefrag-server --help` and `btdefrag --help` for all flags and subcommands.

## Roadmap

See [ROADMAP.md](ROADMAP.md).
