-- A replayed observation can refer to a new inode while old hardlink
-- siblings remain bound. Retain all distinct withdrawals until commit.
DROP VIEW scan_guard_paths;
CREATE TABLE replay_withdrawals (
    receipt INTEGER NOT NULL REFERENCES scan_ready(id) ON UPDATE CASCADE ON DELETE CASCADE,
    path TEXT NOT NULL,
    device INTEGER,
    inode INTEGER,
    UNIQUE(receipt,path,device,inode)
);
INSERT INTO replay_withdrawals SELECT receipt,path,device,inode FROM scan_withdrawals;
DROP TABLE scan_withdrawals;
ALTER TABLE replay_withdrawals RENAME TO scan_withdrawals;
CREATE INDEX scan_withdrawal_path ON scan_withdrawals(path);
CREATE INDEX scan_withdrawal_inode ON scan_withdrawals(device,inode) WHERE device IS NOT NULL;

CREATE VIEW scan_guard_paths AS
SELECT receipt,path FROM scan_withdrawals
UNION ALL
SELECT w.receipt,fl.path FROM scan_withdrawals w
JOIN file_locations fl ON fl.device=w.device AND fl.inode=w.inode;
