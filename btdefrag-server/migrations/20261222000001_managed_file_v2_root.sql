-- Existing non-empty managed_files rows start with v2_pieces_root = NULL and
-- are hashed once on their next directory scan to backfill the BEP 52 root.
ALTER TABLE managed_files ADD COLUMN v2_pieces_root BLOB;
CREATE INDEX idx_managed_files_v2_root ON managed_files (v2_pieces_root);
