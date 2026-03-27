-- BEP 52: v2 torrent support fields.

-- V2 info hash (SHA-256, 32 bytes). NULL for v1-only torrents.
ALTER TABLE torrents ADD COLUMN info_hash_v2 BLOB;

-- Meta version: 1 = v1 only, 2 = v2 only, 3 = hybrid (v1+v2).
ALTER TABLE torrents ADD COLUMN meta_version INTEGER NOT NULL DEFAULT 1;

-- Per-file pieces_root (SHA-256 merkle root of 16 KiB blocks). NULL for v1-only files.
ALTER TABLE torrent_files ADD COLUMN pieces_root BLOB;

-- Piece layer hashes for v2 torrents (per file).
CREATE TABLE torrent_piece_layers (
    info_hash BLOB NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    pieces_root BLOB NOT NULL,
    layer_hashes BLOB NOT NULL,
    PRIMARY KEY (info_hash, file_index)
);

CREATE UNIQUE INDEX idx_torrents_info_hash_v2 ON torrents(info_hash_v2) WHERE info_hash_v2 IS NOT NULL;
