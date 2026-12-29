-- A rolled-back withdrawal leaves just the additive receipt. A subsequent
-- observation can change scan_inputs before that receipt is republished.
-- Preserve the stamp belonging to the receipt, not the mutable input.
ALTER TABLE scan_ready ADD COLUMN staged_device INTEGER;
ALTER TABLE scan_ready ADD COLUMN staged_inode INTEGER;
ALTER TABLE scan_ready ADD COLUMN staged_size INTEGER;
ALTER TABLE scan_ready ADD COLUMN staged_mtime INTEGER;

UPDATE scan_ready AS r
SET staged_device=i.device, staged_inode=i.inode,
    staged_size=i.size, staged_mtime=i.mtime_ns
FROM scan_inputs i WHERE i.path=r.path AND i.generation=r.generation;

-- There is no trustworthy stamp for a superseded legacy receipt. Keep
-- its observed names guarded until an actual replay settles them.
INSERT OR IGNORE INTO scan_withdrawals(receipt,path,device,inode)
SELECT r.id,r.canonical,o.device,o.inode FROM scan_ready r
JOIN scan_observations o ON o.run_id=r.run_id AND o.path=r.path
WHERE r.staged_device IS NULL;

CREATE INDEX scan_ready_canonical ON scan_ready(canonical);
CREATE INDEX scan_ready_alias ON scan_ready(staged_device,staged_inode);
