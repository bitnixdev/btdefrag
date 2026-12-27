-- One durable frontier per outstanding Scan request. Attach is not a resumable scan.
CREATE TABLE scan_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request TEXT NOT NULL UNIQUE
);

-- A directory remains pending until its final batch commits. Retain finished
-- rows during the run so overlapping roots and replays cannot enqueue it again.
CREATE TABLE scan_frontier (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    is_root INTEGER NOT NULL,
    complete INTEGER NOT NULL DEFAULT 0,
    UNIQUE (run_id, path)
);
CREATE INDEX scan_frontier_pending ON scan_frontier(run_id, id) WHERE complete = 0;

-- Discovery is not proof of identity. Never insert placeholder managed files.
CREATE TABLE scan_observations (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    device INTEGER NOT NULL,
    inode INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    UNIQUE (run_id, path)
);
CREATE INDEX scan_observations_page ON scan_observations(run_id, id);

CREATE TABLE scan_walk_errors (
    run_id INTEGER NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
    message TEXT NOT NULL,
    PRIMARY KEY (run_id, message)
);
