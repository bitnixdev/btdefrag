-- Carried across recovery lease rotation. Fresh submissions get a new budget.
ALTER TABLE manifest_matches ADD COLUMN read_retries INTEGER NOT NULL DEFAULT 0;
