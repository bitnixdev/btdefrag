-- Observations are append-only until a run retires. Old runs acquire a
-- checkpoint on first resume, outside the schema migration's writer lock.
ALTER TABLE scan_runs ADD COLUMN observed_files INTEGER NOT NULL DEFAULT 0;
ALTER TABLE scan_runs ADD COLUMN observed_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE scan_runs ADD COLUMN observed_through INTEGER;
