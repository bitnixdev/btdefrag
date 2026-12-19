-- Keep explicit magnet x.pe contacts for a trackerless restart.
ALTER TABLE download_sources ADD COLUMN direct_peers TEXT NOT NULL DEFAULT 'null';
CREATE INDEX idx_torrents_v2_wire ON torrents(substr(info_hash_v2,1,20));
