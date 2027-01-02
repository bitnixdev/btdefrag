# Browse by disk location

A file has one SHA-256 identity, any number of paths on disk and possibly several entries in several source torrents. Each source keeps its original filenames, layout and file indices. Browse shows those separately so you can see which sources use a renamed file. The live UI does not move files.

## Live Browse

Open `/` to see **All locations**, including torrents without a disk match. The tree skips shared parent directories and opens at the deepest folder common to all tracked paths. Select that folder or one of its children to narrow the results.

Each torrent appears once when any of its files has a location in that subtree. Filter by state and by the file condition. A file must satisfy the folder and condition together. **Matches** shows the qualifying entries, **Files** the entire original manifest, **Shared** entries with other sources and **Unbound** entries without a managed file.

Open a torrent folder to load one level of original paths. Choose an open folder to collapse it. Folders show their total size and file count. Each file fits on one line with its size and either `have/total pieces` or a green **complete**. Click a filename to inspect its paths, other sources or active download.

**Has pieces** (`subset=has_pieces`) shows files with at least one verified piece in the selected torrent. **Gaps** shows files with at least one missing piece. A partially verified file appears in both. These filters search the entire torrent before pagination, including entries outside the current folder. Piece filters and file searches show matching paths in a flat list so you can check just those files.

File rows and piece filters use the catalog’s stored verification state. The torrent header also counts verified pieces staged by active downloads. A boundary piece counts once in the total and can match multiple files. Padding contributes to offsets and stays out of the list. **Files** includes empty entries and remains available when no pieces are recorded.

Use **Filter files** to narrow the current list by original filename, tracked path or SHA-256. It searches all pages and works alongside the piece filters. **Details** opens seeding controls, piece counts and tracker hosts in the inspector while keeping your folder, filters and page. On narrow screens the inspector slides over the list. Swipe right, press Escape or choose **Back to files** to return to the same rows. Old links at `/torrents/<hash>` and `/files/<sha256>` open Browse with the appropriate inspector selected.

In **Details**, choose **Available**, **Downloading** or **Linked** to filter the list. Their counts cover all original file entries in the torrent. A linked file can also be downloading to another location. **Available** only includes unbound regular files without an active transfer. Empty files are selectable. Symbolic links and older entries with an unknown file type remain visible in **Files**.

Check a closed folder to select every available file below it without loading its contents. Open it to uncheck individual files or subfolders. A dash marks a partial selection. **Select page** applies to the visible files and to all available descendants of the folders on that page. Checks persist across folders, filters and pages in the same torrent. Choose the selected count to review folders, files and exclusions, then **Download** to start the batch. Changing torrents, leaving Browse or reloading clears the checks.

Downloads use the torrent’s output directory when set, otherwise the server’s default download directory. Active transfers show their destination, verified progress, peer count and **Cancel**.

Choose a file to see its SHA-256, recorded paths and original entries. A source link opens the other torrent at the folder containing that content. The results stay in their original scope, even when the source is outside it. **Folder** on a disk path takes you to that folder, clears previous filters and keeps the digest selected. Use the browser's Back button to retrace your steps. On narrow screens **Filters** opens the hierarchy.

All empty files have the same digest. Browse opens a zero-byte entry by its original index and leaves it out of **Shared** and cross-torrent links. A named file in the supplied data directory or a selected download can still bind that entry. Folder and path searches follow only its recorded path.

The numbers next to states and file conditions are whole-library totals. Disk folder counts include descendants and count distinct torrents or files, independent of the filters. Large branches omit counts. Adding sibling counts can double-count a source. File rows group copies by digest and show the first matching location. The inspector shows the recorded paths separately and checks their current lengths. Size and availability of verified pieces can differ.

## Try the Rune preview

Run `nix run .#btdefrag-ui-preview`. These examples use its default port. The preview runs entirely in memory with synthetic data. Reloading resets edits.

1. Open [a renamed file](http://127.0.0.1:8080/?preview=browse&folder=/atlas/notes). The folder contains `rename.txt`. Its two source torrents call it `README.txt`. The inspector shows all three original entries and puts the matching disk path first.
2. Choose **Move** beside that path. Edit the full destination or pick a suggested folder. Review each source, then choose **Move in sample**. Browse opens the destination. Follow **Also in** to the other source and **Undo** the last move there. Other copies, source paths, pause flags and piece counts stay unchanged. The preview never touches the filesystem or the daemon.
3. Open [seeding torrents with missing pieces](http://127.0.0.1:8080/?preview=browse&folder=/vault/archive&state=seeding&has=pieces). One full-size file has 92% piece coverage in Wikimedia offline and 100% in Community mirror. Only the first matches. **Files** reveals the entire selected torrent. **Matched** returns to the folder and filter intersection.
4. Try [Debian releases without a full copy](http://127.0.0.1:8080/?preview=browse&folder=/atlas/linux/debian&state=seeding&has=incomplete). Narrow the torrent names to `v1250`. Search within the current filters by torrent name, original entry, disk path or SHA-256 prefix. On small screens open **Filters** or the current path to reach the tree.

Folder counts include descendants. A torrent counts once per branch even when several files or copies match. Adding sibling counts would double-count shared torrents. A missing path must be in the selected folder. **No full copy** checks all locations for the content. **Missing pieces** checks every nonempty entry in the particular source. Empty files are valid. A paused file can still have all its pieces.

## What the scale exercise covers

The sample represents 100,000 torrents and 2,999,568 distinct files. Eight series each contain 6,249 pairs of 32-file releases sharing four files per pair. A hand-authored set adds 16 torrents and 48 files. The initial catalog compresses repeated layouts into 41 batches. Editing a generated file splits out that release.

Rune virtualizes folder and result rows. Torrent and file results have separate 64-row pages. The preview materializes a small working set for details and comparisons. The repeated data keeps each directory tree, torrent and source list small. This exercises navigation and counting semantics.

## Requests

`GET /api/browse?prefix=` opens the root of the selected torrent. Use a relative directory ending in `/` such as `prefix=Music%2FLive%2F` to open it. `tree.folders` and `members.rows` share a 64-entry window and the `members` cursor. Directories come first, followed by files in original index order. Omit `prefix` for the flat list.

`GET /api/browse` accepts `within` for a literal search inside the current torrent. `info=true` requests a torrent summary in place of the file inspector. The `available`, `downloading` and `linked` values for `subset` filter by original entry before pagination. The response keeps the bounded file page and omits the full manifest. A resolving magnet can show its status here before any files are known.

`POST /api/torrents/{hash}/files/download` accepts a JSON body such as `{"file_indices":[2,17,5904]}`. Each number is an original zero-based index in that torrent. Check folders with `{"prefixes":["Music/"],"excluded_prefixes":["Music/Demos/"],"excluded_indices":[17]}`. The most specific folder wins. Explicit file indices override folder choices. Paths are literal and case-sensitive.

Checks stay in the browser until submission. The server expands folders to available entries, combines them with explicit indices, removes duplicates and validates destinations before queuing the batch. If an explicitly checked file is already linked or downloading, the server returns HTTP 409 with `unavailable_indices`. Browse removes those checks even on other pages. No downloads start until you retry the remaining selection.

## Production read path

The [Browse query](btdefrag-server/src/db/own/browse.rs) reads a consistent SQLite snapshot. It fetches immediate subfolders by path range, seeks torrents by case-insensitive title and info hash, and follows memberships by file ID. Each list has an independent opaque cursor. Pages hold up to 64 folders, torrents, distinct files or original entries and up to 16 source entries or disk locations. Only the visible page of inspector paths is probed on disk, after the read transaction. Rune discards stale responses and refreshes the active page after a data change.

Registration stores the symbolic link flag with each original entry. On upgrade, the server uses the [partial index](btdefrag-server/migrations/20261230000001_torrent_file_kinds.sql) to check only torrents with unclassified zero-byte entries and saved metadata. The server verifies each affected layout before marking its empty files selectable. If verification fails, those entries stay visible as **Type unknown** until the torrent is registered again. Browse requests never load the full manifest.

Search uses [SQLite FTS5 trigram indexes](btdefrag-server/migrations/20261229000002_browse_search.sql) for torrent names, original paths and tracked locations. SQL checks the literal text against candidates. One- and two-character terms can require a scan. Press Enter to submit them. Absolute path and digest prefixes use ordered indexes. The [relationship index](btdefrag-server/migrations/20261229000003_browse_links.sql) counts distinct source torrents and locations per file. Catalog edits maintain these indexes in the writing transaction, including scans and moves between file identities.

### Measured on a populated SQLite fixture

A local HTTP run used 100,000 torrents and 3,000,000 managed files, separate from the preview above. Five warm requests per case included server reads and JSON decoding using a debug build and synthetic data. Timings vary by library, filesystem and machine.

| Request | Elapsed |
| --- | ---: |
| First 64 torrents with selected manifest and file | 37–41 ms |
| Deep torrent page | 53–55 ms |
| Global original path `Tape 99999/Track 02` | 48–49 ms |
| Folder containing 1,000 torrents | 74–75 ms |
| Folder containing 10,000 torrents | 375–377 ms |

Filters start with a selective text, title, digest, folder or file lookup when possible. Common terms use an ordered seek so a request can stop at a page of hits. In three further runs a torrent name with no matches in file results took 27–28 ms. The original-path search within a 10,000-torrent folder took 44–55 ms.

A separate 100,000-entry torrent with every thousandth piece missing returned 64 then 36 entries under **Gaps**. One file linked to 2,049 torrents and 1,200 locations returned only the first 16 source entries and 16 paths. The first file page with that inspector took 26–30 ms. This exercise measured the API, excluding swarm activity, concurrent scans and browser rendering.

The global original-path lookup took about 3 seconds before indexing. Building the text indexes on the populated fixture took 50 seconds and added about 262 MiB. Relationship counts added about 30 MiB in 10 seconds. Those figures exclude ordinary ordering indexes and temporary migration space. Existing libraries pay the initial build cost on upgrade. Subsequent writes maintain the indexes incrementally.

## Production move contract

The [scan relocation code](btdefrag-server/src/db/own/matching.rs) can rebind one slot to a complete candidate for the same file after its old path disappears. An explicit move needs to coordinate **every** affected slot.

1. Record the source identity and stamp, alternative locations, all affected `(info_hash, file_index)` pairs and the destination. Reject conflicts and stale plans. Journal the operation before changing disk state.
2. Stage and verify the destination without overwriting another file. Keep a recoverable source until cutover. Preserve live alternative routes. Withdraw offers that no longer have readable verified data.
3. Update the location and all affected `torrent_files.disk_path` bindings consistently in one transaction. Preserve content identity, original entries, memberships, stopped views and pauses. Detaching first can prune the last location and cascade membership deletion.
4. Recheck pieces, including those spanning neighboring files, before advertising affected data. Report remaining gaps per source. Retire the old path only after safe handoff. Test interrupted copies, mount loss and restart recovery at every step.
