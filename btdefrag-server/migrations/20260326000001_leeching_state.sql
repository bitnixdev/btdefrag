CREATE TABLE downloads (
    id BIGSERIAL PRIMARY KEY,
    file_id BIGINT REFERENCES managed_files(id) ON DELETE SET NULL,
    target_path TEXT NOT NULL,
    target_size BIGINT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    bytes_downloaded BIGINT NOT NULL DEFAULT 0,
    bytes_verified BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ
);
CREATE INDEX idx_downloads_state ON downloads (state);

CREATE TABLE download_sources (
    id BIGSERIAL PRIMARY KEY,
    download_id BIGINT NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    info_hash BYTEA NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    file_offset_in_torrent BIGINT NOT NULL,
    state TEXT NOT NULL DEFAULT 'active',
    peers_connected INTEGER NOT NULL DEFAULT 0,
    bytes_from_source BIGINT NOT NULL DEFAULT 0,
    UNIQUE (download_id, info_hash)
);
CREATE INDEX idx_download_sources_download ON download_sources (download_id);

ALTER TABLE torrents ADD COLUMN left_bytes BIGINT NOT NULL DEFAULT 0;
