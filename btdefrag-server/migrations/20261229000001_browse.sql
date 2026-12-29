-- Stable case-insensitive seeks, including torrents with the same display name.
CREATE INDEX browse_title ON torrents(name COLLATE NOCASE,info_hash);
CREATE INDEX browse_state_title ON torrents(state,name COLLATE NOCASE,info_hash);
CREATE INDEX browse_paused ON managed_files(id) WHERE paused=1;
CREATE INDEX browse_wire_v2 ON torrents(substr(info_hash_v2,1,20));
