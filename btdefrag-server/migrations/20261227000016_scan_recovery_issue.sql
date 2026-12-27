-- Record only the last root check outcome, not paths or OS diagnostics.
ALTER TABLE scan_runs ADD COLUMN recovery_issue TEXT
    CHECK (recovery_issue IN ('unavailable', 'changed', 'incomplete'));
CREATE INDEX scan_unfinished ON scan_runs(id) WHERE retired=0;
