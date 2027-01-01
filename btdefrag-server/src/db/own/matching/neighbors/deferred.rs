//! Background coverage of a v1 binding after a guarded sample, or an
//! unchanged binding missing pieces. A durable cursor advances
//! only after a complete, guarded publication to both SQLite and live seeds.
use super::*;
use crate::db::own::discovery::EARLY_BYTES;
use btdefrag_web_types::BackgroundVerification;

#[cfg(test)]
mod retained;

// Bound replay after restart without reloading the entire layout for each
// piece. Each individual read still yields the shared capacity every 16 MiB.
const WINDOW_BYTES: u64 = 4 * 1024 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(crate) struct Deferred {
    id: i64,
    pub(crate) topic: [u8; 20],
    first: u32,
    end: u32,
    total: u32,
}

impl Deferred {
    /// Called only by the bounded v1 verifier. Commit the remaining
    /// obligation with the first proof. Rotate the generation so a worker
    /// already reading the previous layout cannot acknowledge these bytes.
    pub(super) async fn cover(tx: &mut SqliteConnection, topic: &[u8], first: u32) -> Result<()> {
        sqlx::query(
            "INSERT INTO deferred_piece_checks(info_hash,next_piece) VALUES(?,?)
            ON CONFLICT(info_hash) DO UPDATE SET id=excluded.id,
                next_piece=MIN(next_piece,excluded.next_piece),ready_at=0,failures=0",
        )
        .bind(topic)
        .bind(first)
        .execute(tx)
        .await?;
        Ok(())
    }

    pub(crate) async fn status(db: &OwnDb) -> Result<Option<BackgroundVerification>> {
        let (pending, remaining, retrying) = sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT COUNT(*),
               COALESCE(SUM(1+(t.total_size-1)/t.piece_length-q.next_piece),0),
               COUNT(*) FILTER (WHERE q.failures>0)
             FROM deferred_piece_checks q JOIN torrents t ON t.info_hash=q.info_hash",
        )
        .fetch_one(&db.pool)
        .await?;
        Ok((pending > 0).then_some(BackgroundVerification {
            pending: pending as u64,
            pieces_remaining: remaining.max(0) as u64,
            retrying: retrying as u64,
        }))
    }

    pub(in crate::db::own::matching) async fn enqueue(
        tx: &mut SqliteConnection,
        topic: [u8; 20],
    ) -> Result<bool> {
        // Do not defer the general verifier. Only admit layouts handled by
        // the bounded v1 path. A required whole-layout check takes priority
        // over the optional queue, even when an interrupted scan replays.
        let layout = sqlx::query_as::<_, (i64, i64)>(
            "SELECT total_size,piece_length FROM torrents t
             WHERE info_hash=?1 AND meta_version=?2 AND total_size>0
             AND piece_length BETWEEN 1 AND ?3 AND state IN ('seeding','registered','stopped')
             AND NOT EXISTS(SELECT 1 FROM scan_refreshes r WHERE r.info_hash=?1
                 AND NOT EXISTS(SELECT 1 FROM scan_refresh_files f
                     WHERE f.run_id=r.run_id AND f.info_hash=r.info_hash))
             AND NOT EXISTS(SELECT 1 FROM manifest_matches WHERE info_hash=?1 AND recoverable=1)
             AND (SELECT SUM(size) FROM torrent_files
                  WHERE info_hash=?1 AND COALESCE(disk_path,'')<>'')>?4",
        )
        .bind(topic.as_slice())
        .bind(TorrentVersion::V1Only.to_db_int())
        .bind(64 * 1024 * 1024)
        .bind(EARLY_BYTES)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((size, length)) = layout else {
            return Ok(false);
        };
        if 1 + (size - 1) / length > FINAL_PIECES {
            return Ok(false);
        }
        let slots = Slot::load(tx, &topic, FINAL_FILES).await?;
        if slots.len() > FINAL_FILES || slots.iter().any(|slot| !slot.eligible) {
            return Ok(false);
        }
        // A second fast scan must not rewind a partially completed check.
        sqlx::query("INSERT INTO deferred_piece_checks(info_hash) VALUES(?) ON CONFLICT(info_hash) DO NOTHING")
            .bind(topic.as_slice()).execute(tx).await?;
        Ok(true)
    }

    pub(crate) async fn next(db: &OwnDb) -> Result<Option<Self>> {
        let row = sqlx::query_as::<_, (i64, Vec<u8>, u32, i64, i64)>(
            "SELECT q.id,q.info_hash,q.next_piece,t.total_size,t.piece_length
             FROM deferred_piece_checks q JOIN torrents t ON t.info_hash=q.info_hash
             WHERE q.ready_at<=unixepoch()
             AND NOT EXISTS(SELECT 1 FROM scan_refreshes WHERE info_hash=q.info_hash)
             ORDER BY q.ready_at,q.id LIMIT 1",
        )
        .fetch_optional(&db.pool)
        .await?;
        let Some((id, hash, first, size, length)) = row else {
            return Ok(None);
        };
        ensure!(size > 0 && length > 0, "invalid deferred layout");
        let total = u32::try_from(1 + (size - 1) / length)?;
        let width = (WINDOW_BYTES / length as u64).clamp(1, FINAL_PIECES as u64) as u32;
        Ok(Some(Self {
            id,
            topic: hash
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid deferred topic"))?,
            first,
            end: first.saturating_add(width).min(total),
            total,
        }))
    }

    pub(super) fn range(self, count: u32) -> Result<Range<u32>> {
        ensure!(
            self.total == count && self.first < self.end && self.end <= count,
            "deferred extent changed"
        );
        Ok(self.first..self.end)
    }

    pub(crate) async fn wait(db: &OwnDb, wake: &tokio::sync::Notify) -> Result<Self> {
        loop {
            if let Some(job) = Self::next(db).await? {
                return Ok(job);
            }
            // A mandatory check owns the new bytes first. Ignore blocked
            // jobs here as well as in next() so they cannot cause a busy loop.
            let delay: Option<i64> = sqlx::query_scalar(
                "SELECT MIN(ready_at)-unixepoch() FROM deferred_piece_checks q
                 WHERE NOT EXISTS(SELECT 1 FROM scan_refreshes WHERE info_hash=q.info_hash)",
            )
            .fetch_one(&db.pool)
            .await?;
            match delay {
                None => wake.notified().await,
                Some(seconds) => {
                    let until_retry = std::time::Duration::from_secs(seconds.max(0) as u64);
                    tokio::select! {
                        _ = tokio::time::sleep(until_retry) => {},
                        _ = wake.notified() => {},
                    }
                }
            }
        }
    }

    pub(crate) async fn read(self, db: OwnDb, capacity: IngestCapacity) -> Result<Rechecked> {
        Rechecked::measure(db, self.topic, capacity, available, Scope::Deferred(self))
            .await?
            .context("deferred layout currently ineligible")
    }

    pub(super) async fn check(self, tx: &mut SqliteConnection) -> Result<()> {
        let current: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM deferred_piece_checks q
             WHERE id=? AND info_hash=? AND next_piece=?
             AND NOT EXISTS(SELECT 1 FROM scan_refreshes WHERE info_hash=q.info_hash))",
        )
        .bind(self.id)
        .bind(self.topic.as_slice())
        .bind(self.first)
        .fetch_one(tx)
        .await?;
        ensure!(current, "deferred check superseded");
        Ok(())
    }

    pub(crate) async fn record(self, db: &OwnDb, success: bool) -> Result<()> {
        let mut writer = db.scan_writer().await?;
        // A detach can remove every source while we read. Expire only
        // this job, never a replacement or a temporarily paused source.
        if !success {
            sqlx::query(
                "DELETE FROM deferred_piece_checks WHERE id=? AND next_piece=?
                AND NOT EXISTS(SELECT 1 FROM torrent_files
                  WHERE info_hash=deferred_piece_checks.info_hash AND size>0
                    AND COALESCE(disk_path,'')<>'')",
            )
            .bind(self.id)
            .bind(self.first)
            .execute(&mut *writer.conn)
            .await?;
        }
        let statement = if !success {
            "UPDATE deferred_piece_checks SET ready_at=unixepoch()+(5 << MIN(failures,8)),
             failures=failures+1 WHERE id=?1 AND next_piece=?2"
        } else if self.end == self.total {
            "DELETE FROM deferred_piece_checks WHERE id=?1 AND next_piece=?2"
        } else {
            "UPDATE deferred_piece_checks SET next_piece=?3,ready_at=unixepoch(),failures=0
             WHERE id=?1 AND next_piece=?2"
        };
        let mut query = sqlx::query(statement).bind(self.id).bind(self.first);
        if success && self.end != self.total {
            query = query.bind(self.end);
        }
        let changed = query.execute(&mut *writer.conn).await?.rows_affected();
        if success && changed > 0 {
            log::info!(
                "background piece verification advanced through {} of {} pieces for {}",
                self.end,
                self.total,
                hex::encode(&self.topic[..6])
            );
        }
        Ok(())
    }
}
