-- Multiple sources can converge on one output when their verified bytes match.
ALTER TABLE download_sources ADD COLUMN output_path TEXT;
ALTER TABLE download_sources ADD COLUMN file_id INTEGER REFERENCES managed_files(id) ON DELETE SET NULL;
