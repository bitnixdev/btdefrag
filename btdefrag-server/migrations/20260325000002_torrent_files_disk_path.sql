ALTER TABLE torrent_files ADD COLUMN disk_path TEXT;

CREATE INDEX idx_torrent_files_disk_path ON torrent_files (disk_path);
