CREATE TABLE managed_files (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    content_sha256 BLOB NOT NULL UNIQUE,
    size INTEGER NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX idx_managed_files_size ON managed_files (size);

CREATE TABLE file_locations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id INTEGER NOT NULL REFERENCES managed_files(id) ON DELETE CASCADE,
    path TEXT NOT NULL UNIQUE,
    inode INTEGER NOT NULL,
    device INTEGER NOT NULL,
    verified_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX idx_file_locations_file_id ON file_locations (file_id);
CREATE INDEX idx_file_locations_inode_device ON file_locations (inode, device);

CREATE TABLE torrent_memberships (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id INTEGER NOT NULL REFERENCES managed_files(id) ON DELETE CASCADE,
    info_hash BLOB NOT NULL,
    file_index INTEGER NOT NULL,
    path_in_torrent TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (file_id, info_hash, file_index)
);
CREATE INDEX idx_torrent_memberships_info_hash ON torrent_memberships (info_hash);
CREATE INDEX idx_torrent_memberships_file_id ON torrent_memberships (file_id);

CREATE TABLE torrents (
    info_hash BLOB PRIMARY KEY,
    name TEXT NOT NULL,
    piece_length INTEGER NOT NULL,
    total_size INTEGER NOT NULL,
    private INTEGER NOT NULL DEFAULT 0,
    tracker_urls TEXT NOT NULL DEFAULT '[]',
    state TEXT NOT NULL DEFAULT 'discovered',
    added_at TEXT NOT NULL DEFAULT (datetime('now')),
    our_peer_id BLOB,
    listen_port INTEGER,
    last_announce_at TEXT,
    next_announce_at TEXT,
    tracker_interval INTEGER,
    uploaded INTEGER NOT NULL DEFAULT 0,
    downloaded INTEGER NOT NULL DEFAULT 0,
    left_bytes INTEGER NOT NULL DEFAULT 0,
    peer_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_torrents_state ON torrents (state);

CREATE TABLE torrent_pieces (
    info_hash BLOB NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    piece_index INTEGER NOT NULL,
    sha1_hash BLOB NOT NULL,
    have INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (info_hash, piece_index)
);

CREATE TABLE torrent_files (
    info_hash BLOB NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    path TEXT NOT NULL,
    size INTEGER NOT NULL,
    disk_path TEXT,
    PRIMARY KEY (info_hash, file_index)
);
CREATE INDEX idx_torrent_files_disk_path ON torrent_files (disk_path);

CREATE TABLE downloads (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id INTEGER REFERENCES managed_files(id) ON DELETE SET NULL,
    target_path TEXT NOT NULL,
    target_size INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    bytes_downloaded INTEGER NOT NULL DEFAULT 0,
    bytes_verified INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    completed_at TEXT
);
CREATE INDEX idx_downloads_state ON downloads (state);

CREATE TABLE download_sources (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    download_id INTEGER NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    info_hash BLOB NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    file_offset_in_torrent INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'active',
    peers_connected INTEGER NOT NULL DEFAULT 0,
    bytes_from_source INTEGER NOT NULL DEFAULT 0,
    UNIQUE (download_id, info_hash)
);
CREATE INDEX idx_download_sources_download ON download_sources (download_id);
