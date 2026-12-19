CREATE TABLE torrent_web_seeds (
    info_hash BLOB PRIMARY KEY NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    urls TEXT NOT NULL
);
