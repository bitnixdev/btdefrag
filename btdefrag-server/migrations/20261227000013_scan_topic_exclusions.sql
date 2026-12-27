-- A scoped detach must not exclude shared bytes from other torrents.
-- Run identity survives lease rotation and expires on scan retirement.
CREATE TABLE scan_topic_exclusions (
    run_id INTEGER NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
    info_hash BLOB NOT NULL CHECK(length(info_hash)=20),
    path TEXT NOT NULL,
    PRIMARY KEY (run_id, info_hash, path)
);
