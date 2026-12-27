-- Only resume unattended when each original root can still be identified.
-- Older interrupted runs remain available for explicit reissue.
ALTER TABLE scan_frontier ADD COLUMN root_device INTEGER;
ALTER TABLE scan_frontier ADD COLUMN root_inode INTEGER;
