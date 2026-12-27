-- Older guards did not record the location boundary. Never infer it at boot.
ALTER TABLE manifest_matches ADD COLUMN last_location INTEGER;
ALTER TABLE manifest_matches ADD COLUMN recoverable INTEGER NOT NULL DEFAULT 0;
CREATE INDEX manifest_recovery ON manifest_matches(id) WHERE recoverable=1;
CREATE INDEX download_source_topic ON download_sources(info_hash,download_id);
