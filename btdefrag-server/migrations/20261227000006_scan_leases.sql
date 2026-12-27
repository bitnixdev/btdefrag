-- One live dispatcher per run. Reopening takes over immediately, even if
-- the old process crashed with outstanding reads. No wall-clock expiry.
ALTER TABLE scan_runs ADD COLUMN lease INTEGER NOT NULL DEFAULT 1;
-- Legacy receipts remain unclaimed until revalidated and republished.
ALTER TABLE scan_ready ADD COLUMN lease INTEGER;
-- Only out-of-order jobs need a marker. Ordinary jobs use the FIFO cursor.
ALTER TABLE scan_observations ADD COLUMN priority_lease INTEGER;
