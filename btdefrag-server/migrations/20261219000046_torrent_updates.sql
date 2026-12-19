-- A durable high-water mark prevents delayed replies undoing an update
-- after a restart. Keep the signed data intact for revalidation and renewal.
CREATE TABLE torrent_updates (
    public_key BLOB NOT NULL CHECK (length(public_key) = 32),
    salt BLOB NOT NULL CHECK (length(salt) <= 64),
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    signature BLOB NOT NULL CHECK (length(signature) = 64),
    value BLOB NOT NULL CHECK (length(value) BETWEEN 1 AND 1000),
    PRIMARY KEY (public_key, salt)
) WITHOUT ROWID;
