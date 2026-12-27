//! Recheck the previous v1 layout off the catalog actor. Independent
//! additions do not touch these ranges, including shared boundary pieces.
use super::{ChangeTime, OwnDb, Stamp};
use crate::bep::{bep_0003::piece::PieceHash, bep_0052::metainfo::TorrentVersion};
use crate::db::own::TorrentState;
use crate::storage::{
    layout::{TorrentFile, TorrentLayout},
    resolve::{CandidateProof, ReadFailures},
};
use anyhow::{Context, Result, ensure};
use sqlx::SqliteConnection;
use std::sync::Arc;

#[derive(PartialEq, Eq, sqlx::FromRow)]
struct Slot {
    file_index: i32,
    size: i64,
    disk_path: String,
    location: Option<i64>,
    file_id: Option<i64>,
    eligible: bool,
}

impl Slot {
    async fn load(conn: &mut SqliteConnection, topic: &[u8]) -> Result<Vec<Self>> {
        // A membership-only binding may resolve to another location. Do not
        // guess which one: leave those layouts to the general refresh.
        Ok(sqlx::query_as("SELECT tf.file_index,tf.size,COALESCE(tf.disk_path,'') AS disk_path,
             fl.id AS location,fl.file_id,
             tf.is_padding=0 AND CASE WHEN COALESCE(tf.disk_path,'')='' THEN
                NOT EXISTS(SELECT 1 FROM torrent_memberships tm
                   WHERE tm.info_hash=tf.info_hash AND tm.file_index=tf.file_index)
             ELSE mf.paused=0 AND EXISTS(SELECT 1 FROM torrent_memberships tm
                   WHERE tm.info_hash=tf.info_hash AND tm.file_index=tf.file_index AND tm.file_id=fl.file_id)
                AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE path=fl.path)
                AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE device=fl.device AND inode=fl.inode)
             END AS eligible
             FROM torrent_files tf LEFT JOIN file_locations fl ON fl.path=tf.disk_path
             LEFT JOIN managed_files mf ON mf.id=fl.file_id
             WHERE tf.info_hash=? ORDER BY tf.file_index LIMIT 257")
             .bind(topic).fetch_all(conn).await?)
    }

    fn stamp(&self, failures: Option<&ReadFailures>) -> Result<Option<(Stamp, ChangeTime)>> {
        if self.disk_path.is_empty() || self.size == 0 {
            return Ok(None);
        }
        let meta = match std::fs::symlink_metadata(&self.disk_path) {
            // Final verification can credit healthy siblings without this
            // extent. Never open a replacement directory, FIFO or symlink.
            Ok(meta) if failures.is_some() && !meta.is_file() => return Ok(None),
            Err(error) => {
                let Some(failures) = failures else {
                    return Err(error.into());
                };
                // An absent slot at measurement is a known hole, not a
                // failed read inside an extent we just observed.
                if error.kind() != std::io::ErrorKind::NotFound {
                    failures.record(std::path::Path::new(&self.disk_path), &error);
                }
                return Ok(None);
            }
            Ok(meta) => meta,
        };
        ensure!(meta.is_file(), "neighbor is not a regular file");
        Ok(Some((Stamp::from(&meta), ChangeTime::from(&meta))))
    }
}

type PieceRead = fn(&TorrentLayout, u32, &dyn Fn(i32) -> Option<i64>) -> Result<Option<Vec<u8>>>;

fn available(
    layout: &TorrentLayout,
    index: u32,
    extent: &dyn Fn(i32) -> Option<i64>,
) -> Result<Option<Vec<u8>>> {
    layout.read_available_piece(index, extent)
}

pub(crate) struct Neighbors {
    failures: Arc<ReadFailures>,
    slots: Arc<[Slot]>,
    stamps: Vec<Option<(Stamp, ChangeTime)>>,
    hashes: Vec<[u8; 20]>,
    have: Vec<u8>,
    previous: Vec<u8>,
}

impl Neighbors {
    pub(crate) async fn verify(
        db: &OwnDb,
        topic: [u8; 20],
        length: i64,
        proof: Arc<CandidateProof>,
    ) -> Result<Option<Self>> {
        Self::read(db, topic, length, proof, false, available).await
    }

    async fn read(
        db: &OwnDb,
        topic: [u8; 20],
        length: i64,
        proof: Arc<CandidateProof>,
        allow_missing: bool,
        read: PieceRead,
    ) -> Result<Option<Self>> {
        let slots = {
            let mut conn = db.pool.acquire().await?;
            Slot::load(&mut conn, &topic).await?
        };
        if slots.len() > 256
            || !slots.iter().any(|s| !s.disk_path.is_empty())
            || slots.iter().any(|s| !s.eligible)
        {
            return Ok(None);
        }
        let size = slots
            .iter()
            .try_fold(0i64, |sum, s| sum.checked_add(s.size))
            .context("neighbor size overflow")?;
        if size <= 0 || length <= 0 || 1 + (size - 1) / length > 4096 {
            return Ok(None);
        }
        // A concurrent withdrawal may only change the bitmap. Don't
        // overwrite it just because paths and content stayed the same.
        let mut previous = vec![0u8; (1 + (size - 1) / length) as usize];
        for index in db.get_have_piece_indices(&topic).await? {
            *previous
                .get_mut(index as usize)
                .context("invalid prior availability")? = 1;
        }
        tokio::task::spawn_blocking(move || {
            let layout = TorrentLayout::from_resolved(
                topic,
                length,
                TorrentVersion::V1Only,
                slots
                    .iter()
                    .enumerate()
                    .map(|(i, s)| {
                        ensure!(
                            s.file_index as usize == i && s.size >= 0,
                            "invalid neighbor layout"
                        );
                        Ok(TorrentFile {
                            file_index: s.file_index,
                            size: s.size,
                            path: s.disk_path.clone(),
                            disk_path: s.disk_path.clone(),
                            is_padding: false,
                        })
                    })
                    .collect::<Result<_>>()?,
            );
            let failures = Arc::new(ReadFailures::default());
            let stamps = slots
                .iter()
                .map(|s| s.stamp(allow_missing.then_some(&failures)))
                .collect::<Result<Vec<_>>>()?;
            let mut hashes = Vec::new();
            let mut have = Vec::new();
            let extent = |file: i32| stamps[file as usize].map(|(s, _)| s.size);
            for index in 0..layout.total_pieces {
                let expected = proof
                    .v1_or_merkle_piece_hash(index)
                    .context("missing neighbor digest")?;
                hashes.push(expected);
                let bytes = match read(&layout, index, &extent) {
                    Err(error) if allow_missing => {
                        let Some(io) = error.downcast_ref::<std::io::Error>() else {
                            return Err(error);
                        };
                        failures
                            .record_at(format_args!("{} piece {index}", hex::encode(topic)), io);
                        None
                    }
                    other => other?,
                };
                have.push(u8::from(
                    bytes.is_some_and(|data| PieceHash::from(expected).matches(&data)),
                ));
            }
            Ok(Some(Self {
                failures,
                slots: slots.into(),
                stamps,
                previous,
                hashes,
                have,
            }))
        })
        .await?
    }

    pub(super) async fn check(&self) -> Result<()> {
        let slots = self.slots.clone();
        let failures = self.failures.clone();
        let current = tokio::task::spawn_blocking(move || {
            slots
                .iter()
                .map(|s| s.stamp(Some(&failures)))
                .collect::<Result<Vec<_>>>()
        })
        .await??;
        ensure!(current == self.stamps, "verified neighbor changed");
        Ok(())
    }

    pub(super) async fn replace(
        &self,
        tx: &mut SqliteConnection,
        topic: &[u8],
        count: i64,
    ) -> Result<()> {
        ensure!(
            self.have.len() as i64 == count
                && Slot::load(tx, topic).await?.as_slice() == self.slots.as_ref(),
            "verified neighbors superseded"
        );
        let updated = sqlx::query(
            "UPDATE torrent_pieces SET have=(substr(?1,1+piece_index,1)=X'01')
            WHERE info_hash=?2 AND piece_index>=0 AND piece_index<?3
            AND sha1_hash=substr(?4,1+piece_index*20,20)
            AND have=(substr(?5,1+piece_index,1)=X'01')",
        )
        .bind(&self.have)
        .bind(topic)
        .bind(count)
        .bind(self.hashes.as_flattened())
        .bind(&self.previous)
        .execute(tx)
        .await?;
        ensure!(
            updated.rows_affected() == count as u64,
            "verified neighbor hashes or availability superseded"
        );
        Ok(())
    }
}

/// Full-layout evidence. Unlike an early addition this replaces the entire
/// bitmap, including negative evidence and shared file boundaries.
pub(crate) struct Rechecked {
    topic: [u8; 20],
    size: i64,
    length: i64,
    state: TorrentState,
    evidence: Neighbors,
}

// Even incomplete reads must withdraw unavailable pieces. Only the
// receipt, not publication of healthy ranges, waits for a complete pass.
pub(crate) struct CheckedCredit {
    state: TorrentState,
    failures: Arc<ReadFailures>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum VerificationRead {
    Complete,
    Interrupted,
}

impl CheckedCredit {
    pub(crate) fn seeding(&self) -> bool {
        self.state == TorrentState::Seeding
    }

    pub(crate) fn completion(&self) -> VerificationRead {
        if self.failures.needs_retry() {
            VerificationRead::Interrupted
        } else {
            VerificationRead::Complete
        }
    }
}

impl Rechecked {
    pub(crate) async fn evaluate(db: OwnDb, topic: [u8; 20]) -> Result<Option<Self>> {
        Self::evaluate_with(db, topic, available).await
    }

    pub(crate) async fn evaluate_with(
        db: OwnDb,
        topic: [u8; 20],
        read: PieceRead,
    ) -> Result<Option<Self>> {
        let Some(row) = db.get_torrent_info(&topic).await? else {
            return Ok(None);
        };
        let length = row.piece_length;
        let size = row.total_size;
        if row.meta_version != TorrentVersion::V1Only
            || !matches!(
                row.state,
                TorrentState::Registered | TorrentState::Seeding | TorrentState::Stopped
            )
            || size <= 0
            || !(1..=64 * 1024 * 1024).contains(&length)
            || 1 + (size - 1) / length > 4096
        {
            return Ok(None);
        }
        let hashes = db
            .wire_hashes(&topic, row.meta_version, None)
            .await?
            .into_hashes();
        if hashes.len() as i64 != 1 + (size - 1) / length {
            return Ok(None);
        }
        let proof = Arc::new(CandidateProof::v1(length, size, hashes));
        let Some(evidence) = Neighbors::read(&db, topic, length, proof, true, read).await? else {
            return Ok(None);
        };
        ensure!(
            evidence.slots.iter().map(|s| s.size).sum::<i64>() == size,
            "verified layout size changed"
        );
        Ok(Some(Self {
            topic,
            size,
            length,
            state: row.state,
            evidence,
        }))
    }

    #[cfg(test)]
    pub(crate) async fn publish(self, db: &OwnDb) -> Result<TorrentState> {
        let refresh = crate::db::own::discovery::Refresh::inline(self.topic);
        let credit = self.publish_for(db, &refresh).await?;
        ensure!(
            credit.completion() == VerificationRead::Complete,
            "transient verification read failure"
        );
        Ok(credit.state)
    }

    pub(crate) async fn publish_for(
        self,
        db: &OwnDb,
        refresh: &crate::db::own::discovery::Refresh,
    ) -> Result<CheckedCredit> {
        ensure!(self.topic == refresh.topic, "wrong verification topic");
        self.evidence.check().await?;
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        refresh.check(&mut tx).await?;
        let topic = self.topic.as_slice();
        let count = 1 + (self.size - 1) / self.length;
        let current: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM torrents t WHERE info_hash=?1 AND state=?2
             AND meta_version=?3 AND piece_length=?4 AND total_size=?5
             AND (SELECT count(*) FROM torrent_pieces WHERE info_hash=?1)=?6
             AND NOT EXISTS(SELECT 1 FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
                 WHERE ds.info_hash=?1 AND d.state IN ('pending','downloading'))
             AND NOT EXISTS(SELECT 1 FROM manifest_matches WHERE info_hash=?1 AND recoverable=1))"
        )
        .bind(topic)
        .bind(self.state.as_str())
        .bind(TorrentVersion::V1Only.to_db_int())
        .bind(self.length)
        .bind(self.size)
        .bind(count)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(current, "verified layout superseded");
        self.evidence.replace(&mut tx, topic, count).await?;
        let state = if self.state == TorrentState::Stopped {
            TorrentState::Stopped
        } else if self.evidence.have.contains(&1) {
            TorrentState::Seeding
        } else {
            TorrentState::Registered
        };
        if state != self.state {
            sqlx::query("UPDATE torrents SET state=? WHERE info_hash=?")
                .bind(state.as_str())
                .bind(topic)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(CheckedCredit {
            state,
            failures: self.evidence.failures,
        })
    }
}
