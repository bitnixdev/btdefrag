-- One atomic cursor, prefix fingerprint and winning locations per live attempt.
ALTER TABLE manifest_matches ADD COLUMN candidate_checkpoint TEXT;
