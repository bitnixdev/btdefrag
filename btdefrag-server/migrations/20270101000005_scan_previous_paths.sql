-- Editing a file removes its old membership before matching. Preserve
-- only the name to probe in this scan. Never use it for piece reads.
CREATE TABLE scan_previous_paths (
    run_id INTEGER NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
    info_hash BLOB NOT NULL,
    file_index INTEGER NOT NULL,
    path TEXT NOT NULL,
    PRIMARY KEY(run_id, info_hash, file_index),
    FOREIGN KEY(info_hash, file_index) REFERENCES torrent_files(info_hash, file_index) ON DELETE CASCADE
) WITHOUT ROWID;

CREATE INDEX scan_previous_slot ON scan_previous_paths(info_hash, file_index);
