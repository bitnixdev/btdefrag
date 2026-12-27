-- Snapshot the old binding until its edit receipt is consumed. Store one
-- inode per edit rather than materializing every pair of hardlink aliases.
CREATE TABLE scan_withdrawals (
    receipt INTEGER PRIMARY KEY REFERENCES scan_ready(id) ON UPDATE CASCADE ON DELETE CASCADE,
    path TEXT NOT NULL,
    device INTEGER,
    inode INTEGER
);

CREATE INDEX scan_withdrawal_path ON scan_withdrawals(path);
CREATE INDEX scan_withdrawal_inode ON scan_withdrawals(device,inode) WHERE device IS NOT NULL;

CREATE VIEW scan_replacements AS
SELECT r.id AS receipt, r.canonical AS path,
       CASE WHEN fl.device=i.device AND fl.inode=i.inode THEN fl.device END AS device,
       CASE WHEN fl.device=i.device AND fl.inode=i.inode THEN fl.inode END AS inode
FROM scan_ready r
JOIN file_locations fl ON fl.path=r.canonical
JOIN managed_files mf ON mf.id=fl.file_id
JOIN scan_inputs i ON i.path=r.path
WHERE CASE WHEN r.known_id IS NOT NULL THEN fl.file_id<>r.known_id
           ELSE mf.content_sha256 IS NOT i.sha256 END;

INSERT INTO scan_withdrawals SELECT * FROM scan_replacements;
CREATE VIEW scan_guard_paths AS
SELECT receipt,path FROM scan_withdrawals
UNION ALL
SELECT w.receipt,fl.path FROM scan_withdrawals w
JOIN file_locations fl ON fl.device=w.device AND fl.inode=w.inode;
