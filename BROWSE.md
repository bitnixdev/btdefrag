# Browse by disk location

Organize files on disk however you like. Each torrent keeps its original names, directory layout and file indices. One SHA-256 can have several disk paths and occupy several entries in several torrents.

## Try the Rune preview

Run `nix run .#btdefrag-ui-preview`. These examples use its default port. The preview runs entirely in memory with synthetic data. Reloading resets edits.

1. Open [a renamed file](http://127.0.0.1:8080/?preview=browse&folder=/atlas/notes). The folder contains `rename.txt`. Its two source torrents call it `README.txt`. The inspector shows all three original entries and puts the matching disk path first.
2. Choose **Move** beside that path. Edit the full destination or pick a suggested folder. Review each source, then choose **Move in sample**. Browse opens the destination. Follow **Also in** to the other source and **Undo** the last move there. Other copies, source paths, pause flags and piece counts stay unchanged. The preview never touches the filesystem or the daemon.
3. Open [seeding torrents with missing pieces](http://127.0.0.1:8080/?preview=browse&folder=/vault/archive&state=seeding&has=pieces). One full-size file has 92% piece coverage in Wikimedia offline and 100% in Community mirror. Only the first matches. **Files** reveals the entire selected torrent. **Matched** returns to the folder and filter intersection.
4. Try [Debian releases without a full copy](http://127.0.0.1:8080/?preview=browse&folder=/atlas/linux/debian&state=seeding&has=incomplete). Narrow the torrent names to `v1250`. Search within the current filters by torrent name, original entry, disk path or SHA-256 prefix. On small screens open **Filters** or the current path to reach the tree.

Folder counts include descendants. A torrent counts once per branch even when several files or copies match. Adding sibling counts would double-count shared torrents. A missing path must be in the selected folder. **No full copy** checks all locations for the content. **Missing pieces** checks every nonempty entry in the particular source. Empty files are valid. A paused file can still have all its pieces.

## What the scale exercise covers

The sample represents 100,000 torrents and 2,999,568 distinct files. Eight series each contain 6,249 pairs of 32-file releases sharing four files per pair. A hand-authored set adds 16 torrents and 48 files. The initial catalog compresses repeated layouts into 41 batches. Editing a generated file splits out that release.

Rune virtualizes folder and result rows. Torrent and file results have separate 64-row pages. The preview materializes a small working set for details and comparisons. The repeated data keeps each directory tree, torrent and source list small. This exercises navigation and counting semantics. Production latency and memory at this scale remain unmeasured.

## Production read path

- Reuse the indexed path and digest seeks in [the library query](btdefrag-server/src/db/own/library.rs). The current [dashboard](btdefrag-server/src/web/api.rs) loads all torrents. Give Browse a separate paged read contract in `btdefrag-web-types`.
- Fetch immediate children only on expansion. Bound the path range at a directory separator. Join locations to memberships by file ID, deduplicate by info hash and count distinct content per torrent. Keep every file index available for inspection.
- Page children, matching torrents, torrent contents, locations and source lists independently with stable cursors. Break title ties by info hash. Provide indexed text search. Return results before expensive counts and cache counts by filters and catalog generation. Discard stale responses and refresh visible pages after SSE invalidations.
- Measure first and deep page latency, p95 filter latency, response bytes and peak browser memory on an actual populated database. Check query plans with wide folders, huge torrents and one file shared by thousands of sources. Compare counts against a direct distinct join during concurrent scans.

## Production move contract

The [scan relocation code](btdefrag-server/src/db/own/matching.rs) can rebind one slot to a complete candidate for the same file after its old path disappears. An explicit move needs to coordinate **every** affected slot.

1. Record the source identity and stamp, alternative locations, all affected `(info_hash, file_index)` pairs and the destination. Reject conflicts and stale plans. Journal the operation before changing disk state.
2. Stage and verify the destination without overwriting another file. Keep a recoverable source until cutover. Preserve live alternative routes. Withdraw offers that no longer have readable verified data.
3. Update the location and all affected `torrent_files.disk_path` bindings consistently in one transaction. Preserve content identity, original entries, memberships, stopped views and pauses. Detaching first can prune the last location and cascade membership deletion.
4. Recheck pieces, including those spanning neighboring files, before advertising affected data. Report remaining gaps per source. Retire the old path only after safe handoff. Test interrupted copies, mount loss and restart recovery at every step.
