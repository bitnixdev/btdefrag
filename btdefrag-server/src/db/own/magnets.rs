//! Persistent queue of user-submitted magnet links awaiting BEP 9/52 metadata.
//! Tracker URLs inside `uri` may contain passkeys; never include `uri` in errors.

use std::fmt;

use anyhow::{Context, Result};

use super::OwnDb;

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "TEXT", rename_all = "lowercase")]
pub enum PendingMagnetState {
    Resolving,
    Failed,
}

impl PendingMagnetState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Resolving => "resolving",
            Self::Failed => "failed",
        }
    }

    pub fn ui_state(self) -> &'static str {
        match self {
            Self::Resolving => "fetching_metadata",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for PendingMagnetState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingMagnetRow {
    pub info_hash: Vec<u8>,
    pub uri: String,
    pub display_name: String,
    pub data_directory: Option<String>,
    pub state: PendingMagnetState,
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

type DbRow = (
    Vec<u8>,
    String,
    String,
    Option<String>,
    PendingMagnetState,
    Option<String>,
    String,
    String,
);

impl From<DbRow> for PendingMagnetRow {
    fn from(row: DbRow) -> Self {
        Self {
            info_hash: row.0,
            uri: row.1,
            display_name: row.2,
            data_directory: row.3,
            state: row.4,
            last_error: row.5,
            created_at: row.6,
            updated_at: row.7,
        }
    }
}

impl OwnDb {
    pub(crate) async fn registration_complete(&self, hash: &[u8]) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM torrents
                WHERE (info_hash=?1 OR substr(info_hash_v2,1,20)=?1)
                AND state IN ('registered','verifying','seeding','stopped'))",
        )
        .bind(hash)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn upsert_pending_magnet(
        &self,
        info_hash: &[u8; 20],
        uri: &str,
        display_name: &str,
        data_directory: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO pending_magnets (info_hash, uri, display_name, data_directory, state, last_error, updated_at)
             VALUES (?1, ?2, ?3, ?4, 'resolving', NULL, datetime('now'))
             ON CONFLICT (info_hash) DO UPDATE SET
                uri = excluded.uri,
                display_name = excluded.display_name,
                data_directory = COALESCE(excluded.data_directory, pending_magnets.data_directory),
                state = 'resolving',
                last_error = NULL,
                updated_at = datetime('now')",
        )
        .bind(info_hash.as_slice())
        .bind(uri)
        .bind(display_name)
        .bind(data_directory)
        .execute(&self.pool)
        .await
        .context("upsert pending magnet")?;
        Ok(())
    }

    pub async fn list_pending_magnets(&self) -> Result<Vec<PendingMagnetRow>> {
        let rows: Vec<DbRow> = sqlx::query_as(
            "SELECT info_hash, uri, display_name, data_directory, state, last_error, created_at, updated_at
             FROM pending_magnets
             ORDER BY created_at DESC",
        )
        .fetch_all(&self.pool)
        .await
        .context("list pending magnets")?;
        Ok(rows.into_iter().map(PendingMagnetRow::from).collect())
    }

    pub async fn get_pending_magnet(&self, info_hash: &[u8]) -> Result<Option<PendingMagnetRow>> {
        let row: Option<DbRow> = sqlx::query_as(
            "SELECT info_hash, uri, display_name, data_directory, state, last_error, created_at, updated_at
             FROM pending_magnets
             WHERE info_hash = ?1",
        )
        .bind(info_hash)
        .fetch_optional(&self.pool)
        .await
        .context("get pending magnet")?;
        Ok(row.map(PendingMagnetRow::from))
    }

    pub async fn update_pending_magnet_status(
        &self,
        info_hash: &[u8; 20],
        state: PendingMagnetState,
        last_error: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE pending_magnets
             SET state = ?2, last_error = ?3, updated_at = datetime('now')
             WHERE info_hash = ?1",
        )
        .bind(info_hash.as_slice())
        .bind(state)
        .bind(last_error)
        .execute(&self.pool)
        .await
        .context("update pending magnet status")?;
        Ok(())
    }

    pub async fn delete_pending_magnet(&self, info_hash: &[u8]) -> Result<bool> {
        let res = sqlx::query("DELETE FROM pending_magnets WHERE info_hash = ?1")
            .bind(info_hash)
            .execute(&self.pool)
            .await
            .context("delete pending magnet")?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn set_torrent_preferred_topic(
        &self,
        info_hash: &[u8; 20],
        topic: &[u8; 20],
    ) -> Result<()> {
        sqlx::query("UPDATE torrents SET preferred_topic = ?2 WHERE info_hash = ?1")
            .bind(info_hash.as_slice())
            .bind(topic.as_slice())
            .execute(&self.pool)
            .await
            .context("set torrent preferred topic")?;
        Ok(())
    }

    pub async fn get_torrent_preferred_topic(
        &self,
        info_hash: &[u8; 20],
    ) -> Result<Option<[u8; 20]>> {
        let raw: Option<Option<Vec<u8>>> =
            sqlx::query_scalar("SELECT preferred_topic FROM torrents WHERE info_hash = ?1")
                .bind(info_hash.as_slice())
                .fetch_optional(&self.pool)
                .await
                .context("get torrent preferred topic")?;
        Ok(raw
            .flatten()
            .and_then(|bytes| bytes.as_slice().try_into().ok()))
    }
}
