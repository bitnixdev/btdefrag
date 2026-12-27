-- One-shot explicit retry intent survives interruption before dispatch.
ALTER TABLE scan_runs ADD COLUMN retry_reads INTEGER NOT NULL DEFAULT 0 CHECK(retry_reads IN (0,1));
CREATE INDEX scan_exhausted ON scan_observations(run_id,id) WHERE terminal_error IS NOT NULL;
