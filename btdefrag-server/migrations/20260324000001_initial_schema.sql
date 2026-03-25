CREATE TABLE managed_files (
    id BIGSERIAL PRIMARY KEY,
    content_sha256 BYTEA NOT NULL UNIQUE,
    size BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_managed_files_size ON managed_files (size);

CREATE TABLE file_locations (
    id BIGSERIAL PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES managed_files(id) ON DELETE CASCADE,
    path TEXT NOT NULL UNIQUE,
    inode BIGINT NOT NULL,
    device BIGINT NOT NULL,
    verified_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_file_locations_file_id ON file_locations (file_id);
CREATE INDEX idx_file_locations_inode_device ON file_locations (inode, device);

CREATE TABLE torrent_memberships (
    id BIGSERIAL PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES managed_files(id) ON DELETE CASCADE,
    info_hash BYTEA NOT NULL,
    file_index INTEGER NOT NULL,
    path_in_torrent TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (file_id, info_hash, file_index)
);
CREATE INDEX idx_torrent_memberships_info_hash ON torrent_memberships (info_hash);
CREATE INDEX idx_torrent_memberships_file_id ON torrent_memberships (file_id);

CREATE TABLE torrents (
    info_hash BYTEA PRIMARY KEY,
    name TEXT NOT NULL,
    piece_length BIGINT NOT NULL,
    total_size BIGINT NOT NULL,
    private BOOLEAN NOT NULL DEFAULT false,
    tracker_urls TEXT[] NOT NULL DEFAULT '{}',
    state TEXT NOT NULL DEFAULT 'discovered',
    added_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE torrent_pieces (
    info_hash BYTEA NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    piece_index INTEGER NOT NULL,
    sha1_hash BYTEA NOT NULL,
    have BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (info_hash, piece_index)
);
