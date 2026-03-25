# CLAUDE.md — btdefrag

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

## Operation Contracts

- **attach**: resolves files → creates memberships → sets disk_path → verifies pieces → seeds
- **detach**: removes memberships → clears disk_path → removes orphaned locations/files → invalidates pieces → updates state
