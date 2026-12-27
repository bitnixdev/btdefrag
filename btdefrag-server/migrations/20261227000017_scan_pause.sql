-- A paused request still owns its frontier, receipts and exclusions.
ALTER TABLE scan_runs ADD COLUMN paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1));
CREATE INDEX scan_root_identity ON scan_frontier(run_id,path) WHERE is_root=1;
