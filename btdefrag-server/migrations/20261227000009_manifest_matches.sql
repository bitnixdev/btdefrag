-- One revocable attempt per admitted manifest. The AUTOINCREMENT id prevents
-- remove/re-add or a second match from accepting the first attempt's results.
CREATE TABLE manifest_matches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    info_hash BLOB NOT NULL UNIQUE REFERENCES torrents(info_hash) ON DELETE CASCADE
);

-- Reject competing owners by slot without rescanning a torrent per file.
CREATE INDEX manifest_slot ON torrent_memberships(info_hash,file_index,file_id);

CREATE TRIGGER manifest_state_changed AFTER UPDATE OF state, info_dict, preferred_topic ON torrents
WHEN OLD.state IS NOT NEW.state OR OLD.info_dict IS NOT NEW.info_dict
     OR OLD.preferred_topic IS NOT NEW.preferred_topic
BEGIN
    DELETE FROM manifest_matches WHERE info_hash=OLD.info_hash;
END;

CREATE TRIGGER manifest_binding_changed AFTER UPDATE OF disk_path ON torrent_files
WHEN OLD.disk_path IS NOT NEW.disk_path
BEGIN
    DELETE FROM manifest_matches WHERE info_hash=OLD.info_hash;
END;

CREATE TRIGGER manifest_slot_removed AFTER DELETE ON torrent_files BEGIN
    DELETE FROM manifest_matches WHERE info_hash=OLD.info_hash;
END;

CREATE TRIGGER manifest_membership_added AFTER INSERT ON torrent_memberships BEGIN
    DELETE FROM manifest_matches WHERE info_hash=NEW.info_hash;
END;

CREATE TRIGGER manifest_membership_removed AFTER DELETE ON torrent_memberships BEGIN
    DELETE FROM manifest_matches WHERE info_hash=OLD.info_hash;
END;
