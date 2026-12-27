-- A winner may already be the incumbent when an interrupted scan replays.
-- A new binding replaces the receipt, never reusing its acknowledgement id.
CREATE TABLE scan_refreshes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
    info_hash BLOB NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    UNIQUE(run_id, info_hash)
);
CREATE INDEX scan_refresh_page ON scan_refreshes(run_id,id);
CREATE INDEX scan_refresh_topic ON scan_refreshes(info_hash);
