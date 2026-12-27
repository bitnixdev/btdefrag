-- Pending early matches are a subset of the final scan reconciliation.
-- Replacement gets a new id so a late page acknowledgement cannot eat it.
CREATE TABLE scan_matches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL,
    path TEXT NOT NULL,
    generation INTEGER NOT NULL,
    canonical TEXT NOT NULL,
    file_id INTEGER NOT NULL,
    size INTEGER NOT NULL CHECK(size>0),
    UNIQUE(run_id, path),
    FOREIGN KEY(run_id,path) REFERENCES scan_observations(run_id,path) ON DELETE CASCADE
);
CREATE INDEX scan_match_page ON scan_matches(run_id,id);
CREATE INDEX scan_unbound_size ON torrent_files(size,info_hash)
    WHERE is_padding=0 AND COALESCE(disk_path,'')='';
