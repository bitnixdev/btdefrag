CREATE TABLE pending_magnets (
    info_hash BLOB PRIMARY KEY,
    uri TEXT NOT NULL,
    display_name TEXT NOT NULL,
    data_directory TEXT,
    state TEXT NOT NULL DEFAULT 'resolving',
    last_error TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX idx_pending_magnets_state ON pending_magnets (state);

-- Preserve the authenticated secondary wire topic (v2 prefix) for hybrid magnets
-- so selective downloads from Torrent Detail announce on the working swarm topic
-- without retaining private peer addresses.
ALTER TABLE torrents ADD COLUMN preferred_topic BLOB;
