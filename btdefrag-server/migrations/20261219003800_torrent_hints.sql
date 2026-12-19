-- A zero kind identifies a binary info hash. A one identifies a collection.
-- Index both directions because the referring torrent may arrive first.
CREATE TABLE torrent_hints (
    info_hash BLOB NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    kind INTEGER NOT NULL CHECK(kind IN (0, 1)),
    value BLOB NOT NULL,
    PRIMARY KEY (info_hash, kind, value)
) WITHOUT ROWID;

CREATE INDEX idx_torrent_hints_lookup ON torrent_hints(kind, value, info_hash);
