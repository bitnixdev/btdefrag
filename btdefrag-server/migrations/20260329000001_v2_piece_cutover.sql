-- V2-centric piece model cutover: reset hybrid torrent piece state so they
-- re-verify with v2 per-file piece numbering on next startup.
DELETE FROM torrent_pieces WHERE info_hash IN (
    SELECT info_hash FROM torrents WHERE meta_version = 3
);
UPDATE torrents SET state = 'registered' WHERE meta_version = 3 AND state IN ('seeding', 'verifying');
