-- Read index for the file facets. One row per content identity; a repeated
-- slot does not create another source. Updates share the binding transaction.
CREATE TABLE browse_links (
    file_id INTEGER PRIMARY KEY REFERENCES managed_files(id) ON DELETE CASCADE,
    locations INTEGER NOT NULL DEFAULT 0,
    sources INTEGER NOT NULL DEFAULT 0
);
INSERT INTO browse_links(file_id,locations,sources)
SELECT m.id, (SELECT count(*) FROM file_locations WHERE file_id=m.id),
             (SELECT count(DISTINCT info_hash) FROM torrent_memberships WHERE file_id=m.id)
FROM managed_files m;
CREATE INDEX browse_unmatched ON browse_links(file_id) WHERE sources=0;
CREATE INDEX browse_shared ON browse_links(file_id) WHERE sources>1;
CREATE INDEX browse_copies ON browse_links(file_id) WHERE locations>1;

CREATE TRIGGER browse_file_added AFTER INSERT ON managed_files BEGIN
    INSERT INTO browse_links(file_id) VALUES (new.id);
END;
CREATE TRIGGER browse_path_added AFTER INSERT ON file_locations BEGIN
    UPDATE browse_links SET locations=locations+1 WHERE file_id=new.file_id;
END;
CREATE TRIGGER browse_path_removed AFTER DELETE ON file_locations BEGIN
    UPDATE browse_links SET locations=locations-1 WHERE file_id=old.file_id;
END;
CREATE TRIGGER browse_path_rebound AFTER UPDATE OF file_id ON file_locations
WHEN old.file_id<>new.file_id BEGIN
    UPDATE browse_links SET locations=locations-1 WHERE file_id=old.file_id;
    UPDATE browse_links SET locations=locations+1 WHERE file_id=new.file_id;
END;

CREATE TRIGGER browse_source_added AFTER INSERT ON torrent_memberships
WHEN NOT EXISTS (SELECT 1 FROM torrent_memberships
    WHERE file_id=new.file_id AND info_hash=new.info_hash AND id<>new.id) BEGIN
    UPDATE browse_links SET sources=sources+1 WHERE file_id=new.file_id;
END;
CREATE TRIGGER browse_source_removed AFTER DELETE ON torrent_memberships
WHEN NOT EXISTS (SELECT 1 FROM torrent_memberships
    WHERE file_id=old.file_id AND info_hash=old.info_hash) BEGIN
    UPDATE browse_links SET sources=sources-1 WHERE file_id=old.file_id;
END;
CREATE TRIGGER browse_source_rebound AFTER UPDATE OF file_id,info_hash ON torrent_memberships
WHEN old.file_id<>new.file_id OR old.info_hash<>new.info_hash BEGIN
    UPDATE browse_links SET sources=(SELECT count(DISTINCT info_hash) FROM torrent_memberships
        WHERE file_id=browse_links.file_id) WHERE file_id IN (old.file_id,new.file_id);
END;
