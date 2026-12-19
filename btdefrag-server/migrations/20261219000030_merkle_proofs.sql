-- BEP 30 uses meta_version 4. Partial downloads can retain paths
-- without knowing every leaf. Never trust these without the info root.
CREATE TABLE torrent_merkle_proofs (
    info_hash BLOB NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    piece_index INTEGER NOT NULL,
    proof BLOB NOT NULL,
    PRIMARY KEY (info_hash, piece_index)
);
