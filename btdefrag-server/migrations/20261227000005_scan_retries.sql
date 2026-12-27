-- Failure budgets belong to a run's observation, not the shared digest.
-- A NULL deadline with failures but no terminal error is an interrupted attempt.
ALTER TABLE scan_observations ADD COLUMN failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE scan_observations ADD COLUMN retry_at_ms INTEGER;
ALTER TABLE scan_observations ADD COLUMN terminal_error TEXT;

CREATE INDEX scan_retry_deadline ON scan_observations(run_id, retry_at_ms, id)
    WHERE retry_at_ms IS NOT NULL;
