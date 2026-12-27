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
