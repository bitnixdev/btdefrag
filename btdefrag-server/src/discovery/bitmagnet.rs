// Periodic bitmagnet polling for torrent discovery.
//
// Phase 4: Background task that queries bitmagnet for new torrent sources
// for managed files. For incomplete files, queries torrent_files by size,
// verifies matches via interior piece hashes, creates torrent_memberships,
// and auto-joins swarms.
