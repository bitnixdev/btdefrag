-- scan_observations is a run's immutable discovery log. Multiple runs can
-- consume the same current path generation without owning its digest.
-- Mark a run complete before reclaiming its rows in bounded transactions.
ALTER TABLE scan_runs ADD COLUMN retired INTEGER NOT NULL DEFAULT 0;

CREATE INDEX scan_observations_path ON scan_observations(path, id);
CREATE TABLE scan_inputs (
    path TEXT PRIMARY KEY,
    generation INTEGER NOT NULL DEFAULT 1,
    device INTEGER NOT NULL,
    inode INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    sha256 BLOB CHECK (length(sha256) = 32),
    pieces_root BLOB CHECK (length(pieces_root) = 32),
    CHECK (pieces_root IS NULL OR sha256 IS NOT NULL),
    CHECK (sha256 IS NULL OR size = 0 OR pieces_root IS NOT NULL)
);

INSERT INTO scan_inputs(path, device, inode, size, mtime_ns)
SELECT path, device, inode, size, mtime_ns FROM scan_observations
WHERE id IN (SELECT max(id) FROM scan_observations GROUP BY path);

CREATE TRIGGER scan_observed AFTER INSERT ON scan_observations BEGIN
    INSERT INTO scan_inputs(path, device, inode, size, mtime_ns)
    VALUES (NEW.path, NEW.device, NEW.inode, NEW.size, NEW.mtime_ns)
    ON CONFLICT(path) DO UPDATE SET
        generation = generation + 1,
        device = NEW.device, inode = NEW.inode, size = NEW.size, mtime_ns = NEW.mtime_ns,
        sha256 = NULL, pieces_root = NULL
    WHERE (device, inode, size, mtime_ns) <> (NEW.device, NEW.inode, NEW.size, NEW.mtime_ns);
END;

CREATE TRIGGER scan_released AFTER DELETE ON scan_observations BEGIN
    DELETE FROM scan_inputs WHERE path = OLD.path
        AND NOT EXISTS (SELECT 1 FROM scan_observations WHERE path = OLD.path);
END;

-- Fence all scans already admitted at removal, including unwalked paths.
-- A subsequent explicit scan starts with a new run id and may bind them again.
CREATE TABLE scan_exclusions (
    run_id INTEGER NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    subtree INTEGER NOT NULL,
    PRIMARY KEY (run_id, subtree, path)
);

-- Covers individual deletes, detach, and cascading managed-file removal.
CREATE TRIGGER scan_location_removed AFTER DELETE ON file_locations BEGIN
    INSERT INTO scan_exclusions(run_id, path, subtree)
    SELECT id, OLD.path, 0 FROM scan_runs WHERE retired=0 ON CONFLICT DO NOTHING;
    UPDATE scan_inputs SET generation=generation+1, sha256=NULL, pieces_root=NULL
    WHERE path=OLD.path;
END;
