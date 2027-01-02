//! Session counters start at zero. Only the uncommitted payload is added
//! to the torrent, even when several views share its primary identity.
use super::OwnDb;
use anyhow::{Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Payload {
    pub(crate) bytes: u64,
    last: Option<DateTime<Utc>>,
}

impl Payload {
    pub(crate) fn record(&mut self, count: u64, at: DateTime<Utc>) {
        if count > 0 {
            self.bytes = self.bytes.saturating_add(count);
            self.last = self.last.max(Some(at));
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TorrentActivity {
    pub(crate) uploaded: Payload,
    pub(crate) downloaded: Payload,
    pub(crate) last_seeder_seen_at: Option<DateTime<Utc>>,
}

// Use a fixed precision and zone so SQLite's text ordering is chronological.
fn utc(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

impl TorrentActivity {
    /// A delayed write from an old session must not move any clock backwards.
    /// Advance the checkpoint only after the entire UPDATE succeeds.
    pub(crate) async fn save(self, db: &OwnDb, hash: &[u8], saved: &mut Self) -> Result<()> {
        if self == *saved {
            return Ok(());
        }
        let up = i64::try_from(self.uploaded.bytes - saved.uploaded.bytes)?;
        let down = i64::try_from(self.downloaded.bytes - saved.downloaded.bytes)?;
        let mut writer = db.scan_writer().await?;
        let start = std::time::Instant::now();
        sqlx::query(
            "UPDATE torrents SET
                uploaded = uploaded + ?2,
                downloaded = downloaded + ?3,
                last_upload_at = CASE WHEN last_upload_at IS NULL OR ?4 > last_upload_at
                                      THEN ?4 ELSE last_upload_at END,
                last_download_at = CASE WHEN last_download_at IS NULL OR ?5 > last_download_at
                                        THEN ?5 ELSE last_download_at END,
                last_seeder_seen_at = CASE WHEN last_seeder_seen_at IS NULL OR ?6 > last_seeder_seen_at
                                           THEN ?6 ELSE last_seeder_seen_at END
             WHERE info_hash = ?1",
        )
        .bind(hash)
        .bind(up)
        .bind(down)
        .bind(self.uploaded.last.map(utc))
        .bind(self.downloaded.last.map(utc))
        .bind(self.last_seeder_seen_at.map(utc))
        .execute(&mut *writer.conn)
        .await
        .context("save torrent activity")?;
        writer.report_slow_write("torrent_activity", start.elapsed());
        *saved = self;
        Ok(())
    }
}

impl OwnDb {
    pub async fn add_torrent_uploaded(&self, hash: &[u8], bytes: u32) -> Result<()> {
        let mut totals = TorrentActivity::default();
        totals.uploaded.record(u64::from(bytes), Utc::now());
        totals
            .save(self, hash, &mut TorrentActivity::default())
            .await
    }
}
