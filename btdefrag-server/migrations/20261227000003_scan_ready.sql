-- A bounded in-memory notification can be lost. Keep the registration
-- backlog in finish order; replay validates paths and republishes each receipt.
CREATE TABLE scan_ready (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL,
    path TEXT NOT NULL,
    generation INTEGER NOT NULL,
    canonical TEXT NOT NULL,
    known_id INTEGER,
    hashed INTEGER NOT NULL,
    UNIQUE(run_id,path),
    FOREIGN KEY (run_id,path) REFERENCES scan_observations(run_id,path) ON DELETE CASCADE
);
CREATE INDEX scan_ready_order ON scan_ready(run_id,id);
