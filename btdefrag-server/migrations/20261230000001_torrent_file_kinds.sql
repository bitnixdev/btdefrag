-- Only a zero-byte entry in an old layout can still be a symbolic link.
-- Keep the upgrade resumable without scanning the catalog at each start.
ALTER TABLE torrent_files ADD COLUMN is_symlink INTEGER;

CREATE INDEX torrent_unclassified_empty ON torrent_files(info_hash)
    WHERE size = 0 AND is_padding = 0 AND is_symlink IS NULL;
