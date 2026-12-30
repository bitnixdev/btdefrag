//! Persist metadata and its envelope together. Re-registering a download must
//! preserve a running seed's listener and progress in either direction.
use super::OwnDb;
use crate::torrent::Metainfo;
use anyhow::{Context, Result};
use sqlx::{SqliteConnection, types::Json};

#[cfg(test)]
mod tests;

const DOWNLOAD: &str = "
    INSERT INTO torrents (info_hash, name, piece_length, total_size, tracker_urls,
                          info_dict, info_hash_v2, meta_version, left_bytes)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?4)
    ON CONFLICT (info_hash) DO UPDATE SET
        tracker_urls = excluded.tracker_urls,
        info_dict = excluded.info_dict,
        info_hash_v2 = excluded.info_hash_v2,
        meta_version = excluded.meta_version";

const SEED: &str = "
    INSERT INTO torrents (info_hash, name, piece_length, total_size, tracker_urls,
                          info_dict, info_hash_v2, meta_version, our_peer_id, listen_port)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
    ON CONFLICT (info_hash) DO UPDATE SET
        name = excluded.name,
        tracker_urls = excluded.tracker_urls,
        our_peer_id = excluded.our_peer_id,
        listen_port = excluded.listen_port,
        info_dict = COALESCE(excluded.info_dict, torrents.info_dict),
        info_hash_v2 = COALESCE(excluded.info_hash_v2, torrents.info_hash_v2),
        meta_version = excluded.meta_version";

pub(super) enum Registration<'a> {
    Download,
    Seed {
        peer_id: &'a [u8; 20],
        listen_port: Option<std::num::NonZeroU16>,
    },
}

impl Registration<'_> {
    pub(super) async fn persist(self, conn: &mut SqliteConnection, meta: &Metainfo) -> Result<()> {
        let statement = match self {
            Self::Download => DOWNLOAD,
            Self::Seed { .. } => SEED,
        };
        let query = sqlx::query(statement)
            .bind(meta.info_hash.as_slice())
            .bind(&meta.name)
            .bind(meta.piece_length)
            .bind(meta.total_size())
            .bind(Json(&meta.tracker_url_tiers))
            .bind(&meta.info_dict_bytes)
            .bind(meta.v2().map(|v| v.identity_bytes()))
            .bind(meta.version().to_db_int());
        let query = match self {
            Self::Download => query,
            Self::Seed {
                peer_id,
                listen_port,
            } => query
                .bind(peer_id.as_slice())
                .bind(listen_port.map(|port| i32::from(port.get()))),
        };
        query
            .execute(&mut *conn)
            .await
            .context("register torrent")?;
        OwnDb::save_web_seeds(conn, meta).await?;
        OwnDb::insert_hints(conn, &meta.info_hash, &meta.local_hints).await
    }
}

impl OwnDb {
    /// An old zero-length slot might be a regular empty file or a symbolic link.
    /// Reuse the verified layout once per affected torrent, outside Browse reads
    /// and outside a write transaction. Missing metadata stays unselectable.
    pub(super) async fn classify_empty_entries(&self) -> Result<()> {
        let hashes = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT DISTINCT f.info_hash FROM torrent_files f
             WHERE f.size=0 AND f.is_padding=0 AND f.is_symlink IS NULL
               AND EXISTS (SELECT 1 FROM torrents t WHERE t.info_hash=f.info_hash
                           AND t.info_dict IS NOT NULL)",
        )
        .fetch_all(&self.pool)
        .await?;
        for bytes in hashes {
            let Ok(hash) = <[u8; 20]>::try_from(bytes) else {
                log::warn!("cannot restore file types for an invalid torrent identity");
                continue;
            };
            let links = match self.symbolic_links(hash).await {
                Ok(links) => links,
                // Preserve database errors. A malformed legacy manifest should
                // only prevent selection of its own unclassified entries.
                Err(e) if e.is::<sqlx::Error>() => return Err(e),
                Err(_) => {
                    log::warn!("cannot verify file types for torrent {}", hex::encode(hash));
                    continue;
                }
            };
            sqlx::query(
                "UPDATE torrent_files SET is_symlink=file_index IN (SELECT value FROM json_each(?))
                 WHERE info_hash=? AND size=0 AND is_padding=0 AND is_symlink IS NULL",
            )
            .bind(Json(links))
            .bind(hash.as_slice())
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    async fn symbolic_links(&self, hash: [u8; 20]) -> Result<Vec<i32>> {
        let torrent = self
            .get_torrent_info(&hash)
            .await?
            .context("missing torrent")?;
        let layout = self.download_layout(&hash).await?;
        let meta = self.restore_manifest(hash, torrent, &layout).await?;
        Ok(meta
            .file_metas
            .iter()
            .filter(|f| f.is_symlink())
            .map(|f| f.file_index)
            .collect())
    }

    /// Publish the authenticated manifest before looking for any local data.
    /// The web download path needs the layout, layers and negotiated topic together.
    pub(crate) async fn register_manifest(
        &self,
        meta: &Metainfo,
        peer_id: &[u8; 20],
        listen_port: Option<std::num::NonZeroU16>,
        preferred_topic: Option<[u8; 20]>,
    ) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        Registration::Seed {
            peer_id,
            listen_port,
        }
        .persist(&mut tx, meta)
        .await?;
        Self::persist_layout(&mut tx, meta).await?;
        sqlx::query(
            "UPDATE torrents SET
            state=CASE WHEN state='discovered' THEN 'registered' ELSE state END,
            preferred_topic=COALESCE(?2,preferred_topic) WHERE info_hash=?1",
        )
        .bind(meta.info_hash.as_slice())
        .bind(preferred_topic.as_ref().map(|h| h.as_slice()))
        .execute(&mut *tx)
        .await?;
        // Durable admission takes precedence over an explicit attach search.
        sqlx::query("DELETE FROM manifest_matches WHERE info_hash=? AND recoverable=0")
            .bind(meta.info_hash.as_slice())
            .execute(&mut *tx)
            .await?;
        // Admission may outlive the command channel. A repeated announcement
        // must not invalidate another worker's live publication token.
        sqlx::query(
            "INSERT OR IGNORE INTO manifest_matches(info_hash,last_location,recoverable)
            SELECT info_hash,(SELECT max(id) FROM file_locations),1 FROM torrents
            WHERE info_hash=? AND state='registered'",
        )
        .bind(meta.info_hash.as_slice())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Register the parsed torrent and its seed listener in a single transaction.
    pub async fn register_torrent(
        &self,
        meta: &Metainfo,
        peer_id: &[u8; 20],
        listen_port: Option<std::num::NonZeroU16>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        Registration::Seed {
            peer_id,
            listen_port,
        }
        .persist(&mut tx, meta)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
