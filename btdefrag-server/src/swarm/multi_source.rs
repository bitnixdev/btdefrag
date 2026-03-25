// Cross-swarm piece scheduler - the core differentiator.
//
// Phase 3: For a target file, finds all torrent_memberships, joins all swarms
// simultaneously, schedules pieces from whichever swarm has availability.
// Handles piece-length mismatches between different torrents.
