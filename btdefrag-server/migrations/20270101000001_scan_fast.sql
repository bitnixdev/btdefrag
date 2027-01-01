-- Match policy belongs to the checkpoint. Keep request identity (roots
-- and dotfiles) stable so a mode change cannot bypass a paused scan.
ALTER TABLE scan_runs ADD COLUMN fast INTEGER NOT NULL DEFAULT 0 CHECK (fast IN (0, 1));
