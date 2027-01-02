-- Directory windows and download selections use literal, case-sensitive ranges.
CREATE INDEX browse_torrent_path ON torrent_files(info_hash, path) WHERE is_padding=0;
