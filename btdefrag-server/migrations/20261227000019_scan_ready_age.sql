-- Seek straight to this lease even when a replay left many earlier receipts.
CREATE INDEX scan_ready_age ON scan_ready(run_id,lease,id);
