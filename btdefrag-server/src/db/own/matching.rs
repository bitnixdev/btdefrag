//! Compare-and-publish for the gap between manifest admission and verification.
use super::OwnDb;
use crate::storage::file_store::Stamp;
use anyhow::{Result, ensure};
use sqlx::{SqliteConnection, types::Json};

pub(crate) struct Attempt {
    topic: [u8; 20],
    id: i64,
    last_location: Option<i64>,
}

#[derive(serde::Serialize)]
pub(crate) struct Binding {
    slot: i32,
    file: i64,
    location: i64,
    path: String,
    paused: bool,
    #[serde(flatten)]
    stamp: Stamp,
}

impl OwnDb {
    pub(crate) async fn begin_matching(&self, topic: [u8; 20]) -> Result<Attempt> {
        let mut tx = self.begin_scan_batch().await?;
        let id = sqlx::query_scalar(
            "INSERT OR REPLACE INTO manifest_matches(info_hash)
            SELECT info_hash FROM torrents WHERE info_hash=? AND state NOT IN ('stopped','seeding')
            RETURNING id",
        )
        .bind(topic.as_slice())
        .fetch_one(&mut *tx)
        .await?;
        let last_location = sqlx::query_scalar("SELECT max(id) FROM file_locations")
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Attempt {
            topic,
            id,
            last_location,
        })
    }
}

impl Binding {
    pub(crate) async fn capture(
        conn: &mut SqliteConnection,
        slot: i32,
        file: i64,
        path: String,
        stamp: Stamp,
    ) -> Result<Self> {
        let (location, paused) = sqlx::query_as(
            "SELECT fl.id,mf.paused FROM file_locations fl
            JOIN managed_files mf ON mf.id=fl.file_id WHERE fl.path=? AND mf.id=?",
        )
        .bind(&path)
        .bind(file)
        .fetch_one(conn)
        .await?;
        Ok(Self {
            slot,
            file,
            location,
            path,
            paused,
            stamp,
        })
    }

    pub(crate) fn needs_recheck(&self, expected: Option<i64>) -> bool {
        !self.paused && expected.is_some_and(|id| id != self.file)
    }

    pub(crate) fn resolved_path(&self) -> String {
        if self.paused {
            String::new()
        } else {
            self.path.clone()
        }
    }
}

impl Attempt {
    pub(crate) async fn check(
        &self,
        conn: &mut SqliteConnection,
        path: &str,
        expected: Option<i64>,
    ) -> Result<()> {
        let current: bool = sqlx::query_scalar(
            "SELECT EXISTS(
            SELECT 1 FROM manifest_matches WHERE id=?1 AND info_hash=?2
            AND (?3 IS NULL OR EXISTS(
                SELECT 1 FROM file_locations fl JOIN managed_files mf ON mf.id=fl.file_id
                WHERE fl.path=?4 AND fl.file_id=?3 AND mf.paused=0 AND fl.id<=?5))
            AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE path=?4)
            AND NOT EXISTS(SELECT 1 FROM file_locations fl JOIN scan_withdrawals w
                ON w.device=fl.device AND w.inode=fl.inode WHERE fl.path=?4))",
        )
        .bind(self.id)
        .bind(self.topic.as_slice())
        .bind(expected)
        .bind(path)
        .bind(self.last_location)
        .fetch_one(conn)
        .await?;
        ensure!(
            current,
            "candidate detached, withdrawn, paused or superseded"
        );
        Ok(())
    }

    pub(crate) async fn publish(self, db: &OwnDb, bindings: &[Binding]) -> Result<()> {
        // Recheck after progress backpressure. Never hold the writer across
        // filesystem I/O. Piece verification still authenticates the layout.
        for b in bindings {
            let meta = tokio::fs::symlink_metadata(&b.path).await?;
            ensure!(
                meta.is_file() && Stamp::from(&meta) == b.stamp,
                "candidate changed before publication"
            );
        }
        let topic = self.topic.as_slice();
        let mut tx = db.begin_scan_batch().await?;
        let claimed = sqlx::query("DELETE FROM manifest_matches WHERE id=? AND info_hash=?")
            .bind(self.id)
            .bind(topic)
            .execute(&mut *tx)
            .await?;
        ensure!(claimed.rows_affected() == 1, "manifest match superseded");
        // Validate and apply together. A missing join or competing membership
        // rejects the entire layout, including changes from earlier chunks.
        for batch in bindings.chunks(128) {
            let changed = sqlx::query(
                "UPDATE torrent_files AS tf
                SET disk_path=CASE WHEN mf.paused THEN '' ELSE fl.path END
                FROM json_each(?1) AS b
                JOIN file_locations fl ON fl.id=json_extract(b.value,'$.location')
                JOIN managed_files mf ON mf.id=fl.file_id
                WHERE tf.info_hash=?2 AND tf.file_index=json_extract(b.value,'$.slot')
                  AND (COALESCE(tf.disk_path,'')='' OR tf.disk_path=fl.path)
                  AND fl.path=json_extract(b.value,'$.path')
                  AND mf.id=json_extract(b.value,'$.file')
                  AND mf.paused=json_extract(b.value,'$.paused')
                  AND mf.size=json_extract(b.value,'$.size')
                  AND fl.device=json_extract(b.value,'$.device')
                  AND fl.inode=json_extract(b.value,'$.inode')
                  AND fl.mtime_ns=json_extract(b.value,'$.mtime')
                  AND NOT EXISTS(SELECT 1 FROM scan_withdrawals w WHERE w.path=fl.path)
                  AND NOT EXISTS(SELECT 1 FROM scan_withdrawals w WHERE w.device=fl.device AND w.inode=fl.inode)
                  AND NOT EXISTS(SELECT 1 FROM torrent_memberships tm WHERE tm.info_hash=tf.info_hash
                      AND tm.file_index=tf.file_index AND tm.file_id<>mf.id)",
            )
                .bind(Json(batch)).bind(topic).execute(&mut *tx).await?;
            ensure!(
                changed.rows_affected() == batch.len() as u64,
                "manifest candidate no longer current"
            );
            sqlx::query("INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent)
                SELECT json_extract(b.value,'$.file'),tf.info_hash,tf.file_index,tf.path
                FROM json_each(?1) AS b CROSS JOIN torrent_files tf ON tf.file_index=json_extract(b.value,'$.slot')
                WHERE tf.info_hash=?2 ON CONFLICT(file_id,info_hash,file_index) DO NOTHING")
                .bind(Json(batch)).bind(topic).execute(&mut *tx).await?;
        }
        sqlx::query("UPDATE torrents SET state='verifying' WHERE info_hash=?")
            .bind(topic)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
}
