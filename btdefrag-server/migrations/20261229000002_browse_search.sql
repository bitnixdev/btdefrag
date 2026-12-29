-- Keep only postings. The original rows supply text and exact literal
-- verification. Updating progress, piece bindings or peer counts is free.
CREATE VIRTUAL TABLE browse_location_text USING fts5(
    path, content='file_locations', content_rowid='id', tokenize='trigram', detail=none, columnsize=0
);
INSERT INTO browse_location_text(browse_location_text) VALUES ('rebuild');
CREATE TRIGGER browse_location_text_insert AFTER INSERT ON file_locations BEGIN
    INSERT INTO browse_location_text(rowid,path) VALUES (new.id,new.path);
END;
CREATE TRIGGER browse_location_text_delete AFTER DELETE ON file_locations BEGIN
    INSERT INTO browse_location_text(browse_location_text,rowid,path) VALUES ('delete',old.id,old.path);
END;
CREATE TRIGGER browse_location_text_update AFTER UPDATE OF path ON file_locations
WHEN old.path IS NOT new.path BEGIN
    INSERT INTO browse_location_text(browse_location_text,rowid,path) VALUES ('delete',old.id,old.path);
    INSERT INTO browse_location_text(rowid,path) VALUES (new.id,new.path);
END;

CREATE VIRTUAL TABLE browse_entry_text USING fts5(
    path, content='torrent_files', content_rowid='rowid', tokenize='trigram', detail=none, columnsize=0
);
INSERT INTO browse_entry_text(browse_entry_text) VALUES ('rebuild');
CREATE TRIGGER browse_entry_text_insert AFTER INSERT ON torrent_files BEGIN
    INSERT INTO browse_entry_text(rowid,path) VALUES (new.rowid,new.path);
END;
CREATE TRIGGER browse_entry_text_delete AFTER DELETE ON torrent_files BEGIN
    INSERT INTO browse_entry_text(browse_entry_text,rowid,path) VALUES ('delete',old.rowid,old.path);
END;
CREATE TRIGGER browse_entry_text_update AFTER UPDATE OF path ON torrent_files
WHEN old.path IS NOT new.path BEGIN
    INSERT INTO browse_entry_text(browse_entry_text,rowid,path) VALUES ('delete',old.rowid,old.path);
    INSERT INTO browse_entry_text(rowid,path) VALUES (new.rowid,new.path);
END;

CREATE VIRTUAL TABLE browse_name_text USING fts5(
    name, content='torrents', content_rowid='rowid', tokenize='trigram', detail=none, columnsize=0
);
INSERT INTO browse_name_text(browse_name_text) VALUES ('rebuild');
CREATE TRIGGER browse_name_text_insert AFTER INSERT ON torrents BEGIN
    INSERT INTO browse_name_text(rowid,name) VALUES (new.rowid,new.name);
END;
CREATE TRIGGER browse_name_text_delete AFTER DELETE ON torrents BEGIN
    INSERT INTO browse_name_text(browse_name_text,rowid,name) VALUES ('delete',old.rowid,old.name);
END;
CREATE TRIGGER browse_name_text_update AFTER UPDATE OF name ON torrents
WHEN old.name IS NOT new.name BEGIN
    INSERT INTO browse_name_text(browse_name_text,rowid,name) VALUES ('delete',old.rowid,old.name);
    INSERT INTO browse_name_text(rowid,name) VALUES (new.rowid,new.name);
END;
