-- Preserve the existing payload counters. Legacy file progress cannot
-- identify the swarm that supplied a block or when it was transferred.
ALTER TABLE torrents ADD COLUMN last_seeder_seen_at TEXT;
ALTER TABLE torrents ADD COLUMN last_download_at TEXT;
ALTER TABLE torrents ADD COLUMN last_upload_at TEXT;
