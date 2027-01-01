-- Exact sizes can fill an open slot or compete with an existing copy.
-- The registration index only includes slots without an assigned path.
CREATE INDEX scan_file_size ON torrent_files(size, info_hash)
    WHERE is_padding=0 AND size>0;
