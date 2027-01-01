-- No associated slots means a full refresh, including every older receipt.
-- A new binding rotates the ticket id, but keeps the previous changed files.
CREATE TABLE scan_refresh_files (
    run_id INTEGER NOT NULL,
    info_hash BLOB NOT NULL,
    file_index INTEGER NOT NULL CHECK (file_index >= 0),
    PRIMARY KEY (run_id, info_hash, file_index),
    FOREIGN KEY (run_id, info_hash) REFERENCES scan_refreshes(run_id, info_hash)
        ON DELETE CASCADE
) WITHOUT ROWID;
