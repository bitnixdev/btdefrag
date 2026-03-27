-- BEP 9: store raw info dictionary for serving metadata to peers.
ALTER TABLE torrents ADD COLUMN info_dict BLOB;
