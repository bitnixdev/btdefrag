ALTER TABLE torrents ADD COLUMN our_peer_id BYTEA;
ALTER TABLE torrents ADD COLUMN listen_port INTEGER;
ALTER TABLE torrents ADD COLUMN last_announce_at TIMESTAMPTZ;
ALTER TABLE torrents ADD COLUMN next_announce_at TIMESTAMPTZ;
ALTER TABLE torrents ADD COLUMN tracker_interval INTEGER;
ALTER TABLE torrents ADD COLUMN uploaded BIGINT NOT NULL DEFAULT 0;
ALTER TABLE torrents ADD COLUMN downloaded BIGINT NOT NULL DEFAULT 0;

CREATE INDEX idx_torrents_state ON torrents (state);

CREATE TABLE torrent_files (
    info_hash BYTEA NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    path TEXT NOT NULL,
    size BIGINT NOT NULL,
    PRIMARY KEY (info_hash, file_index)
);
