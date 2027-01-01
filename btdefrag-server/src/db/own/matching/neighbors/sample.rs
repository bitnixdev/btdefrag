//! Carry a checked whole v1 piece only within the pass that read it.
//! The durable receipt covers the whole file until final publication.
use super::super::ScanCandidate;
use super::*;
use crate::db::own::MatchableTorrentFile;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sample {
    pub(super) piece: u32,
    pub(super) file: i32,
    file_id: i64,
    location: i64,
    stamp: Stamp,
    before: ChangeTime,
    offset: i64,
    length: i64,
    digest: [u8; 20],
}

impl ScanCandidate {
    pub(crate) fn sample(
        &self,
        slot: &MatchableTorrentFile,
        before: ChangeTime,
        piece: u32,
        digest: [u8; 20],
    ) -> Option<Sample> {
        Some(Sample {
            piece,
            file: slot.file_index,
            file_id: self.file_id,
            location: self.location,
            stamp: Stamp {
                device: self.device,
                inode: self.inode,
                mtime: self.mtime_ns?,
                size: self.size,
            },
            before,
            offset: slot.file_offset,
            length: slot.piece_length,
            digest,
        })
    }
}

impl Sample {
    // Other commands can publish credit after ranking. Never narrow a
    // required check over any credited bytes, including shared boundaries.
    pub(in crate::db::own) async fn uncovered(
        &self,
        tx: &mut SqliteConnection,
        topic: &[u8],
    ) -> Result<bool> {
        let end = self
            .offset
            .checked_add(self.stamp.size)
            .context("sample extent overflow")?;
        ensure!(
            self.offset >= 0 && end > self.offset && self.length > 0,
            "invalid sample extent"
        );
        Ok(sqlx::query_scalar(
            "SELECT NOT EXISTS(SELECT 1 FROM torrent_pieces WHERE info_hash=? AND have=1
                AND piece_index BETWEEN ? AND ?)",
        )
        .bind(topic)
        .bind(self.offset / self.length)
        .bind((end - 1) / self.length)
        .fetch_one(tx)
        .await?)
    }

    pub(super) fn applies(&self, slot: &Slot, offset: i64, end: i64, length: i64) -> bool {
        let Some(start) = i64::from(self.piece).checked_mul(length) else {
            return false;
        };
        slot.file_index == self.file
            && slot.file_id == Some(self.file_id)
            && slot.location == Some(self.location)
            && slot.registered() == Some(self.stamp)
            && self.stamp.size == slot.size
            && offset == self.offset
            && length == self.length
            && start >= offset
            && start.checked_add(length).is_some_and(|after| after <= end)
    }

    // SQL identity and alignment were checked when selecting ranges.
    // A change since the probe, including a restored mtime, requires a read.
    pub(super) fn authenticates(
        &self,
        stamps: &[Option<(Stamp, ChangeTime)>],
        expected: [u8; 20],
    ) -> bool {
        self.digest == expected
            && stamps.get(self.file as usize) == Some(&Some((self.stamp, self.before)))
    }
}
