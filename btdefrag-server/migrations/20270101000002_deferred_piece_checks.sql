-- Optional v1 coverage of existing bindings, independent of a directory
-- scan's lease. A replacement or move still owes a normal scan_refresh.
CREATE TABLE deferred_piece_checks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    info_hash BLOB NOT NULL UNIQUE REFERENCES torrents(info_hash) ON DELETE CASCADE,
    next_piece INTEGER NOT NULL DEFAULT 0 CHECK (next_piece >= 0),
    ready_at INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX deferred_piece_order ON deferred_piece_checks(ready_at, id);
