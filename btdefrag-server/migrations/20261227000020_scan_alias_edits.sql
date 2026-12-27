-- A new name for an edited hardlink can be the only path inside the scan.
-- Probe both identities, but emit at most one guard per receipt.
-- For large hardlink sets, checking the first and last identity proves
-- whether all recorded siblings agree, without walking each set per path.
DROP INDEX idx_file_locations_inode_device;
CREATE INDEX location_inode_identity ON file_locations(inode, device, file_id);
DROP VIEW scan_replacements;
CREATE VIEW scan_replacements AS
SELECT r.id AS receipt, r.canonical AS path, i.device, i.inode
FROM scan_ready r JOIN scan_inputs i ON i.path=r.path
WHERE EXISTS (
    SELECT 1 FROM managed_files mf
    WHERE mf.id IN (
        (SELECT file_id FROM file_locations WHERE path=r.canonical),
        (SELECT file_id FROM file_locations WHERE inode=i.inode AND device=i.device ORDER BY file_id LIMIT 1),
        (SELECT file_id FROM file_locations WHERE inode=i.inode AND device=i.device ORDER BY file_id DESC LIMIT 1)
    )
    AND CASE WHEN r.known_id IS NOT NULL THEN mf.id<>r.known_id
             ELSE mf.content_sha256 IS NOT i.sha256 END
);

-- Protect pending additions on upgrade. Preserve older guards until replay.
INSERT OR IGNORE INTO scan_withdrawals SELECT * FROM scan_replacements;
