//! BEP 17 and 19 URLs are envelope metadata, outside the raw info bytes.
//! Keep them with the public torrent across restarts and recheck on use.
use super::OwnDb;
use crate::{bep::bep_0019::WebSeeds, torrent::Metainfo};
use anyhow::Result;
use sqlx::{SqliteConnection, types::Json};

impl OwnDb {
    pub(crate) async fn web_seeds(&self, hash: &[u8]) -> Result<WebSeeds> {
        let value = sqlx::query_scalar::<_, Json<WebSeeds>>(
            "SELECT urls FROM torrent_web_seeds WHERE info_hash=?1",
        )
        .bind(hash)
        .fetch_optional(&self.pool)
        .await?;
        Ok(value.map(|record| record.0).unwrap_or_default())
    }

    #[cfg(test)]
    pub(crate) async fn remember_web_seeds(&self, meta: &Metainfo) -> Result<()> {
        let mut connection = self.pool.acquire().await?;
        Self::save_web_seeds(&mut connection, meta).await
    }

    pub(super) async fn save_web_seeds(conn: &mut SqliteConnection, meta: &Metainfo) -> Result<()> {
        if meta.web_seeds.is_empty() {
            sqlx::query("DELETE FROM torrent_web_seeds WHERE info_hash=?1")
                .bind(meta.info_hash.as_slice())
                .execute(conn)
                .await?;
        } else {
            sqlx::query(
                "INSERT INTO torrent_web_seeds (info_hash,urls) VALUES (?1,?2)
                ON CONFLICT(info_hash) DO UPDATE SET urls=excluded.urls",
            )
            .bind(meta.info_hash.as_slice())
            .bind(Json(&meta.web_seeds))
            .execute(conn)
            .await?;
        }
        Ok(())
    }
}
