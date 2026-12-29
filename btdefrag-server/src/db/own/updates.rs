use super::OwnDb;
use crate::bep::bep_0044::MutableItem;
use anyhow::{Context, Result};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

/// Commit a selection with its eligibility check, feed authority or cursor retirement.
/// No network operations here.
pub(crate) enum Admission<'a> {
    Direct,
    Unbound {
        hash: &'a [u8; 20],
        indices: &'a [i32],
    },
    Retire {
        key: &'a str,
        cursor: String,
    },
    Current(&'a MutableItem),
}

impl Admission<'_> {
    pub(super) async fn authorize(self, connection: &mut sqlx::SqliteConnection) -> Result<()> {
        match self {
            Self::Direct | Self::Unbound { .. } => Ok(()),
            Self::Retire { key, cursor } => OwnDb::write_setting(connection, key, &cursor).await,
            Self::Current(item) => {
                // Match the entire authenticated record. Equal sequence
                // numbers alone cannot rule out conflicting publications.
                let current = sqlx::query_scalar::<_,bool>(
                    "SELECT EXISTS(SELECT 1 FROM torrent_updates
                        WHERE public_key=?1 AND salt=?2 AND sequence=?3 AND signature=?4 AND value=?5)"
                )
                .bind(item.public_key().as_slice())
                .bind(item.salt())
                .bind(item.sequence())
                .bind(item.signature().as_slice())
                .bind(item.as_ref())
                .fetch_one(connection).await?;
                anyhow::ensure!(current, "BEP 46 update superseded before registration");
                Ok(())
            }
        }
    }
}

// Hold one async writer per public key and salt while awaiting BEP 44.
// Shared database handles serialize publications without holding a SQLite
// transaction, blocking another source, or exposing an unconfirmed item.
type Authority = ([u8; 32], Vec<u8>);
type PublicationLock = tokio::sync::Mutex<()>;
pub(super) type PublicationLocks = Arc<Mutex<HashMap<Authority, Weak<PublicationLock>>>>;

impl OwnDb {
    pub(crate) async fn begin_publication(
        &self,
        item: &MutableItem,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let writer = {
            let mut live = self
                .publications
                .lock()
                .expect("publication registry poisoned");
            live.retain(|_, entry| entry.strong_count() != 0);
            let owner = live
                .entry((item.public_key(), item.salt().to_vec()))
                .or_default();
            owner.upgrade().unwrap_or_else(|| {
                let writer = Arc::new(PublicationLock::new(()));
                *owner = Arc::downgrade(&writer);
                writer
            })
        };
        writer.lock_owned().await
    }

    pub(crate) async fn advance_torrent_update(&self, item: &MutableItem) -> Result<bool> {
        let result = sqlx::query(
            "INSERT INTO torrent_updates (public_key,salt,sequence,signature,value)
             VALUES (?1,?2,?3,?4,?5)
             ON CONFLICT(public_key,salt) DO UPDATE SET
             sequence=excluded.sequence, signature=excluded.signature, value=excluded.value
             WHERE excluded.sequence>torrent_updates.sequence",
        )
        .bind(item.public_key().as_slice())
        .bind(item.salt())
        .bind(item.sequence())
        .bind(item.signature().as_slice())
        .bind(item.as_ref())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() != 0)
    }

    pub(crate) async fn torrent_update(
        &self,
        key: [u8; 32],
        salt: &[u8],
    ) -> Result<Option<MutableItem>> {
        let row = sqlx::query_as::<_, (i64, Vec<u8>, Vec<u8>)>(
            "SELECT sequence,signature,value FROM torrent_updates WHERE public_key=?1 AND salt=?2",
        )
        .bind(key.as_slice())
        .bind(salt)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(seq, sig, value)| {
            let signature = sig
                .as_slice()
                .try_into()
                .context("invalid stored BEP 46 signature size")?;
            MutableItem::verify(key, salt, seq, signature, &value)
        })
        .transpose()
    }
}
