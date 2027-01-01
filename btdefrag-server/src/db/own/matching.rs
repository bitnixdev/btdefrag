//! Compare-and-publish for the gap between manifest admission and verification.
use super::OwnDb;
use crate::storage::file_store::Stamp;
use anyhow::{Context, Result, ensure};
use sqlx::{SqliteConnection, types::Json};
use std::os::unix::fs::MetadataExt;
mod neighbors;
pub(crate) use neighbors::{Confirmed, Deferred, Neighbors, Rechecked, Sample, VerificationRead};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChangeTime(i64, i64);

impl From<&std::fs::Metadata> for ChangeTime {
    fn from(meta: &std::fs::Metadata) -> Self {
        Self(meta.ctime(), meta.ctime_nsec())
    }
}

/// One independently verified file in an early topic turn.
pub(crate) struct WholeFile<'a> {
    pub(crate) candidate: &'a ScanCandidate,
    pub(crate) slot: &'a super::MatchableTorrentFile,
    pub(crate) before: ChangeTime,
    pub(crate) pieces: &'a [[u8; 20]],
}

impl WholeFile<'_> {
    #[cfg(test)]
    pub(crate) async fn publish(
        db: &OwnDb,
        run: Option<&super::discovery::Discovery>,
        files: &[Self],
        neighbors: Option<Neighbors>,
    ) -> Result<bool> {
        let Some(credit) = Self::confirm(files, neighbors).await? else {
            return Ok(false);
        };
        credit.publish(db, run).await
    }

    pub(crate) async fn confirm(
        files: &[Self],
        neighbors: Option<Neighbors>,
    ) -> Result<Option<CheckedRanges>> {
        let Some(first) = files.first() else {
            return Ok(None);
        };
        if files.len() > 32 {
            return Ok(None);
        }
        let state = first.slot.torrent_state;
        if !matches!(
            state,
            super::TorrentState::Registered | super::TorrentState::Seeding
        ) || (state == super::TorrentState::Seeding && neighbors.is_none())
        {
            return Ok(None);
        }
        if let Some(prior) = &neighbors {
            prior.check().await?;
        }
        let mut ranges = Vec::with_capacity(files.len());
        let mut remaining = 4096;
        for file in files {
            let meta = tokio::fs::symlink_metadata(&file.candidate.disk_path).await?;
            file.candidate.check_metadata(&meta)?;
            ensure!(
                file.candidate.size == file.slot.size && ChangeTime::from(&meta) == file.before,
                "verified candidate changed"
            );

            if file.pieces.len() > remaining {
                return Ok(None);
            }
            remaining -= file.pieces.len();
            ranges.push(RangeProof {
                candidate: file.candidate.clone(),
                slot: file.slot.clone(),
                pieces: file.pieces.to_vec(),
            });
        }
        Ok(Some(CheckedRanges { ranges, neighbors }))
    }
}

// Own only the checked topic, not the rest of the speculative page.
// Copy at most 32 slot identities and 4096 ordered piece digests.
struct RangeProof {
    candidate: ScanCandidate,
    slot: super::MatchableTorrentFile,
    pieces: Vec<[u8; 20]>,
}

pub(crate) struct CheckedRanges {
    ranges: Vec<RangeProof>,
    neighbors: Option<Neighbors>,
}

impl CheckedRanges {
    pub(crate) async fn publish(
        self,
        db: &OwnDb,
        run: Option<&super::discovery::Discovery>,
    ) -> Result<bool> {
        let files = &self.ranges;
        let neighbors = self.neighbors.as_ref();
        let first = &files[0];
        let topic = &first.slot.info_hash;
        let length = first.slot.piece_length;
        let state = first.slot.torrent_state;
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let size: Option<i64> = sqlx::query_scalar(
            "SELECT total_size FROM torrents WHERE info_hash=?1 AND state=?4
              AND meta_version=?2 AND piece_length=?3 AND total_size>0
              AND NOT EXISTS(SELECT 1 FROM manifest_matches WHERE info_hash=?1)",
        )
        .bind(topic)
        .bind(super::TorrentVersion::V1Only.to_db_int())
        .bind(length)
        .bind(state.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let size = size.context("verified layout superseded")?;
        ensure!(length > 0, "invalid piece length");
        let count = 1 + (size - 1) / length;
        if count > 4096 {
            return Ok(false);
        }
        let rows = sqlx::query_as::<_, (i32, i64, bool)>(
            "SELECT file_index,size,is_padding OR COALESCE(disk_path,'')<>'' FROM torrent_files
             WHERE info_hash=? ORDER BY file_index LIMIT 257",
        )
        .bind(topic)
        .fetch_all(&mut *tx)
        .await?;
        if rows.len() > 256 || (neighbors.is_none() && rows.iter().any(|r| r.2)) {
            return Ok(false);
        }
        let mut offsets = Vec::with_capacity(rows.len());
        let mut offset = 0i64;
        for (index, bytes, _) in rows {
            ensure!(
                index as usize == offsets.len() && bytes >= 0,
                "invalid file layout"
            );
            offsets.push(offset);
            offset = offset.checked_add(bytes).context("invalid layout size")?;
        }
        ensure!(size == offset, "verified layout size changed");
        let (stored, occupied): (i64, bool) = sqlx::query_as(
            "SELECT count(*),COALESCE(max(have),0) OR EXISTS(
              SELECT 1 FROM torrent_memberships WHERE info_hash=?1)
             FROM torrent_pieces WHERE info_hash=?1",
        )
        .bind(topic)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(stored == count, "verified piece count changed");
        if let Some(prior) = neighbors {
            prior.replace(&mut tx, topic, count).await?;
        } else if occupied {
            return Ok(false);
        }
        for file in files {
            let slot = &file.slot;
            let end = slot
                .file_offset
                .checked_add(slot.size)
                .context("invalid file end")?;
            ensure!(
                &slot.info_hash == topic
                    && slot.piece_length == length
                    && slot.size > 0
                    && slot.meta_version == super::TorrentVersion::V1Only
                    && slot.bound_file_id.is_none()
                    && slot.current_disk_path.is_none()
                    && offsets.get(slot.file_index as usize) == Some(&slot.file_offset)
                    && slot.file_offset % length == 0
                    && (end == size || end % length == 0)
                    && file.pieces.len() as i64 == 1 + (slot.size - 1) / length,
                "not an independent v1 file"
            );
            file.candidate.bind_in(&mut tx, slot, run).await?;
            // Compare the exact ordered range. The unique (topic,index)
            // key plus affected row count forbid a gap or a changed hash.
            let start = slot.file_offset / length;
            let updated=sqlx::query("UPDATE torrent_pieces SET have=1 WHERE info_hash=?1
                 AND piece_index>=?2 AND piece_index<?3 AND sha1_hash=substr(?4,1+(piece_index-?2)*20,20)")
                .bind(topic).bind(start).bind(start+file.pieces.len() as i64)
                .bind(file.pieces.as_flattened()).execute(&mut *tx).await?;
            ensure!(
                updated.rows_affected() == file.pieces.len() as u64,
                "verified pieces superseded"
            );
        }
        sqlx::query("UPDATE torrents SET state='seeding' WHERE info_hash=?")
            .bind(topic)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }
}

/// A scan proves one previously registered location. Unlike an explicit
/// import, publishing a match must never recreate or reassign that path.
#[derive(sqlx::FromRow, Debug, Clone, PartialEq, Eq)]
pub struct ScanCandidate {
    pub file_id: i64,
    pub size: i64,
    pub v2_pieces_root: Option<Vec<u8>>,
    pub disk_path: String,
    location: i64,
    inode: i64,
    device: i64,
    mtime_ns: Option<i64>,
}

/// A complete same-content move, checked off the catalog actor. Only this
/// capability may prune the absent source during guarded publication.
pub(crate) struct Relocation {
    candidate: ScanCandidate,
    slot: super::MatchableTorrentFile,
}

impl Relocation {
    pub(crate) fn checked(
        candidate: ScanCandidate,
        slot: super::MatchableTorrentFile,
    ) -> Result<Option<Self>> {
        let old = slot
            .current_disk_path
            .as_deref()
            .context("missing relocation source")?;
        ensure!(
            slot.bound_file_id == Some(candidate.file_id) && old != candidate.disk_path,
            "invalid relocation"
        );
        if std::path::Path::new(old)
            .try_exists()
            .with_context(|| format!("{old}: failed to verify relocated source path"))?
        {
            return Ok(None);
        }
        candidate
            .check()
            .with_context(|| format!("{}: relocation candidate changed", candidate.disk_path))?;
        Ok(Some(Self { candidate, slot }))
    }

    pub(crate) async fn publish(
        self,
        db: &OwnDb,
        run: Option<&super::discovery::Discovery>,
    ) -> Result<super::discovery::Refresh> {
        let Self { candidate, slot } = self;
        let old = slot
            .current_disk_path
            .as_deref()
            .context("missing relocation source")?;
        let topic: [u8; 20] = slot.info_hash.as_slice().try_into()?;
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        candidate
            .bind_in(&mut tx, &slot, run)
            .await
            .with_context(|| {
                format!(
                    "{}: relocate binding failed for {}:{}",
                    candidate.disk_path,
                    hex::encode(topic),
                    slot.file_index
                )
            })?;
        sqlx::query("DELETE FROM file_locations WHERE file_id=? AND path=?")
            .bind(candidate.file_id)
            .bind(old)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("{old}: failed to prune vanished location"))?;
        let refresh = match run {
            Some(scan) => scan.queue_refresh(&mut tx, topic).await?,
            None => super::discovery::Refresh::inline(topic),
        };
        tx.commit().await?;
        log::info!(
            "rebound relocated complete file_id={} ({} → {}) for {}:{}",
            candidate.file_id,
            old,
            candidate.disk_path,
            hex::encode(topic),
            slot.file_index
        );
        Ok(refresh)
    }
}

/// The exact registered location whose filesystem stamp was checked.
/// Database identity and slot guards still run in the writer transaction.
pub(crate) struct CheckedCandidate(ScanCandidate);
impl CheckedCandidate {
    /// Existing bindings need a durable recheck, never a speculative write
    /// to a membership or the piece bitmap. Use the same publication guards.
    pub(crate) async fn recheck(
        self,
        db: &OwnDb,
        slot: &super::MatchableTorrentFile,
        run: Option<&super::discovery::Discovery>,
    ) -> Result<()> {
        let run = run.context("missing scan for recheck")?;
        ensure!(
            slot.bound_file_id == Some(self.0.file_id)
                && slot.current_disk_path.as_deref() == Some(&self.0.disk_path),
            "unbound recheck"
        );
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        self.0.guard_binding(&mut tx, slot, Some(run)).await?;
        let topic = slot.info_hash.as_slice().try_into()?;
        if !run.fast || !Deferred::enqueue(&mut tx, topic).await? {
            run.queue_refresh(&mut tx, topic).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn bind(
        self,
        db: &OwnDb,
        slot: &super::MatchableTorrentFile,
        run: Option<&super::discovery::Discovery>,
        sample: Option<Sample>,
    ) -> Result<(super::discovery::Refresh, bool)> {
        self.0.bind_registered(db, slot, run, sample).await
    }
}

impl ScanCandidate {
    pub(crate) fn check(&self) -> Result<ChangeTime> {
        let meta = std::fs::symlink_metadata(&self.disk_path)?;
        self.check_metadata(&meta)?;
        Ok(ChangeTime::from(&meta))
    }
    fn check_metadata(&self, meta: &std::fs::Metadata) -> Result<()> {
        let stamp = Stamp::from(meta);
        ensure!(
            meta.is_file()
                && stamp.inode == self.inode
                && stamp.device == self.device
                && stamp.size == self.size
                && Some(stamp.mtime) == self.mtime_ns,
            "scanned candidate changed"
        );
        Ok(())
    }

    pub(crate) async fn checked(self) -> Result<CheckedCandidate> {
        let meta = tokio::fs::symlink_metadata(&self.disk_path).await?;
        self.check_metadata(&meta)?;
        Ok(CheckedCandidate(self))
    }

    #[cfg(test)]
    pub(crate) async fn bind(
        &self,
        db: &OwnDb,
        slot: &super::MatchableTorrentFile,
        run: Option<&super::discovery::Discovery>,
    ) -> Result<(super::discovery::Refresh, bool)> {
        self.clone()
            .checked()
            .await?
            .bind(db, slot, run, None)
            .await
    }
    async fn bind_registered(
        &self,
        db: &OwnDb,
        slot: &super::MatchableTorrentFile,
        run: Option<&super::discovery::Discovery>,
        sample: Option<Sample>,
    ) -> Result<(super::discovery::Refresh, bool)> {
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        self.bind_in(&mut tx, slot, run).await?;
        // A stronger partial may cover different pieces than the old one.
        // Never expose the previous bitmap against different bytes, even
        // during a crash between binding and the full-layout recheck.
        let topic: [u8; 20] = slot.info_hash.as_slice().try_into()?;
        let mut downgraded = false;
        if slot.bound_file_id != Some(self.file_id) && slot.current_disk_path.is_some() {
            ensure!(
                slot.piece_length > 0 && slot.size > 0 && slot.file_offset >= 0,
                "invalid scan file range"
            );
            let first = slot.file_offset / slot.piece_length;
            let last = slot
                .file_offset
                .checked_add(slot.size - 1)
                .context("scan range overflow")?
                / slot.piece_length;
            sqlx::query("UPDATE torrent_pieces SET have=0 WHERE info_hash=? AND have=1 AND piece_index BETWEEN ? AND ?")
                .bind(topic.as_slice()).bind(first).bind(last).execute(&mut *tx).await?;
            if slot.torrent_state == super::TorrentState::Seeding {
                downgraded = sqlx::query(
                    "UPDATE torrents SET state='registered' WHERE info_hash=?1 AND state='seeding'
                    AND NOT EXISTS(SELECT 1 FROM torrent_pieces WHERE info_hash=?1 AND have=1)",
                )
                .bind(topic.as_slice())
                .execute(&mut *tx)
                .await?
                .rows_affected()
                    == 1;
            }
        }
        let refresh = match run {
            Some(scan) => {
                scan.queue_binding(&mut tx, topic, slot.file_index, sample)
                    .await?
            }
            None => super::discovery::Refresh::inline(topic),
        };
        tx.commit().await?;
        Ok((refresh, downgraded))
    }

    async fn bind_in(
        &self,
        tx: &mut SqliteConnection,
        slot: &super::MatchableTorrentFile,
        run: Option<&super::discovery::Discovery>,
    ) -> Result<()> {
        self.guard_binding(tx, slot, run).await?;
        OwnDb::bind_file(
            tx,
            &slot.info_hash,
            slot.file_index,
            self.file_id,
            &self.disk_path,
            &slot.path_in_torrent,
        )
        .await
    }

    async fn guard_binding(
        &self,
        tx: &mut SqliteConnection,
        slot: &super::MatchableTorrentFile,
        run: Option<&super::discovery::Discovery>,
    ) -> Result<()> {
        if let Some(run) = run {
            run.ensure_binding(tx, &slot.info_hash, &self.disk_path)
                .await?;
        }
        let current: bool = sqlx::query_scalar(
            "SELECT EXISTS(
            SELECT 1 FROM torrent_files tf JOIN torrents t ON t.info_hash=tf.info_hash
            JOIN file_locations fl ON fl.id=?1 JOIN managed_files mf ON mf.id=fl.file_id
            WHERE tf.info_hash=?2 AND tf.file_index=?3 AND NULLIF(tf.disk_path,'') IS ?4
            AND t.state=?5 AND tf.size=?6 AND tf.path=?7 AND t.piece_length=?15 AND t.meta_version=?16
            AND fl.path=?8 AND fl.file_id=?9 AND fl.inode=?10 AND fl.device=?11 AND fl.mtime_ns=?12
            AND mf.paused=0 AND mf.size=?13
            AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE path=fl.path)
            AND NOT EXISTS(SELECT 1 FROM scan_withdrawals WHERE device=fl.device AND inode=fl.inode)
            AND (SELECT file_id FROM torrent_memberships WHERE info_hash=tf.info_hash AND file_index=tf.file_index LIMIT 1) IS ?14
            AND NOT EXISTS(SELECT 1 FROM torrent_memberships WHERE info_hash=tf.info_hash AND file_index=tf.file_index AND file_id IS NOT ?14)
            AND NOT EXISTS(SELECT 1 FROM torrent_memberships tm JOIN managed_files prior ON prior.id=tm.file_id
                WHERE tm.info_hash=tf.info_hash AND tm.file_index=tf.file_index AND prior.paused=1)
            AND NOT EXISTS(SELECT 1 FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
                WHERE ds.info_hash=tf.info_hash AND d.state IN ('pending','downloading')))"
        )
            .bind(self.location).bind(&slot.info_hash).bind(slot.file_index).bind(&slot.current_disk_path)
            .bind(slot.torrent_state.as_str()).bind(slot.size).bind(&slot.path_in_torrent).bind(&self.disk_path)
            .bind(self.file_id).bind(self.inode).bind(self.device).bind(self.mtime_ns).bind(self.size).bind(slot.bound_file_id).bind(slot.piece_length).bind(slot.meta_version.to_db_int())
            .fetch_one(&mut *tx).await?;
        ensure!(current, "scan binding superseded");
        Ok(())
    }
}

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
    /// Restore only authenticated manifests, never a guessed layout or v1
    /// compatibility fallback. Downloads and matching share this boundary.
    pub(crate) async fn restore_manifest(
        &self,
        hash: [u8; 20],
        torrent: super::TorrentRow,
        files: &[(i32, i64, bool)],
    ) -> Result<crate::torrent::Metainfo> {
        use crate::torrent::Metainfo;
        let version = torrent.meta_version;
        let info = torrent
            .info_dict
            .as_deref()
            .context("missing manifest info")?;
        let layers = if version.has_v2() {
            self.get_all_piece_layers(&hash).await?
        } else {
            Vec::new()
        };
        let meta = Metainfo::restore(info, layers, torrent.tracker_url_tiers)?
            .with_web_seeds(self.web_seeds(&hash).await?);
        ensure!(
            meta.info_hash == hash
                && meta.version() == version
                && meta.total_size() == torrent.total_size
                && meta.piece_length == torrent.piece_length
                && meta.v2().map(|v| v.identity_bytes()) == torrent.info_hash_v2.as_deref(),
            "persisted torrent identity mismatch"
        );
        ensure!(
            meta.file_metas
                .iter()
                .map(|f| (f.file_index, f.size, f.is_padding()))
                .eq(files.iter().copied()),
            "persisted torrent layout mismatch"
        );
        if let crate::torrent::Verification::Merkle(tree) = &meta.verification {
            self.load_merkle_proofs(&hash, tree).await?;
        }

        Ok(meta)
    }

    pub(crate) async fn interrupted_matches(&self) -> Result<Option<i64>> {
        Ok(
            sqlx::query_scalar("SELECT max(id) FROM manifest_matches WHERE recoverable=1")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    /// Rotate the attempt id above the startup horizon before doing any work.
    /// This fences a prior worker and avoids spinning on a failed restoration.
    pub(crate) async fn reclaim_match(&self, through: i64) -> Result<Option<([u8; 20], Attempt)>> {
        self.claim_match(i64::MIN, through).await
    }

    async fn claim_match(&self, first: i64, through: i64) -> Result<Option<([u8; 20], Attempt)>> {
        // Drive the ordered receipt index. A state-first join sorts the entire
        // registered catalog for every single claim under SQLite's writer lock.
        let row = sqlx::query_as::<_, (Vec<u8>, i64, Option<i64>)>(
            "INSERT OR REPLACE INTO manifest_matches(info_hash,last_location,recoverable,read_retries,candidate_checkpoint)
             SELECT m.info_hash,m.last_location,1,m.read_retries,m.candidate_checkpoint FROM manifest_matches m
             CROSS JOIN torrents t ON t.info_hash=m.info_hash
             WHERE m.recoverable=1 AND m.id BETWEEN ? AND ? AND t.state='registered'
               AND NOT EXISTS(SELECT 1 FROM download_sources ds CROSS JOIN downloads d ON d.id=ds.download_id
                   WHERE ds.info_hash=m.info_hash AND d.state IN ('pending','downloading'))
             ORDER BY m.id LIMIT 1 RETURNING info_hash,id,last_location",
        )
        .bind(first)
        .bind(through)
        .fetch_optional(&self.pool)
        .await?;
        let Some((raw, id, last_location)) = row else {
            return Ok(None);
        };
        let topic = raw
            .as_slice()
            .try_into()
            .context("invalid interrupted manifest topic")?;
        Ok(Some((
            topic,
            Attempt {
                topic,
                id,
                last_location,
            },
        )))
    }

    // Attach is live user intent, not a recoverable metadata admission.
    // Share the revocation triggers, but never consume a manifest receipt.
    pub(crate) async fn begin_attachment(
        &self,
        topic: [u8; 20],
        state: super::TorrentState,
    ) -> Result<Attempt> {
        let mut writer = self.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let (id,last_location)=sqlx::query_as(
            "INSERT OR IGNORE INTO manifest_matches(info_hash,last_location,recoverable)
             SELECT info_hash,(SELECT max(id) FROM file_locations),0 FROM torrents t
             WHERE t.info_hash=? AND t.state=? AND t.state<>'verifying'
             AND NOT EXISTS(SELECT 1 FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
                 WHERE ds.info_hash=t.info_hash AND d.state IN ('pending','downloading'))
             RETURNING id,last_location"
        ).bind(topic.as_slice()).bind(state.as_str()).fetch_optional(&mut *tx).await?
        .context("torrent busy or changed during attach; retry")?;
        tx.commit().await?;
        Ok(Attempt {
            topic,
            id,
            last_location,
        })
    }

    pub(crate) async fn discard_interrupted_attachments(&self) -> Result<()> {
        sqlx::query("DELETE FROM manifest_matches WHERE recoverable=0")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub(crate) async fn begin_matching(&self, topic: [u8; 20]) -> Result<Attempt> {
        let mut tx = self.begin_scan_batch().await?;
        let (id, last_location) = sqlx::query_as(
            "INSERT OR REPLACE INTO manifest_matches(info_hash,last_location,recoverable)
            SELECT info_hash,(SELECT max(id) FROM file_locations),1 FROM torrents WHERE info_hash=? AND state NOT IN ('stopped','seeding')
            RETURNING id,last_location",
        )
        .bind(topic.as_slice())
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

pub(crate) struct CheckedBindings(Vec<Binding>);

impl CheckedBindings {
    pub(crate) async fn confirm(bindings: Vec<Binding>) -> Result<Self> {
        Self::check(&bindings).await?;
        Ok(Self(bindings))
    }

    async fn check(bindings: &[Binding]) -> Result<()> {
        // Recheck after progress backpressure. Never hold the writer across
        // filesystem I/O. Piece verification still authenticates the layout.
        for b in bindings {
            let meta = tokio::fs::symlink_metadata(&b.path).await?;
            ensure!(
                meta.is_file() && Stamp::from(&meta) == b.stamp,
                "candidate changed before publication"
            );
        }
        Ok(())
    }

    pub(crate) async fn attach(self, attempt: &Attempt, db: &OwnDb) -> Result<u32> {
        attempt.publish_bindings(db, &self.0, true).await?;
        Ok(self.0.len() as u32)
    }

    pub(crate) async fn publish(self, attempt: Attempt, db: &OwnDb) -> Result<()> {
        attempt.publish_bindings(db, &self.0, false).await
    }
}

impl Attempt {
    pub(crate) fn attachment_scope(&self) -> super::candidates::Scope {
        super::candidates::Scope::Attachment {
            last: self.last_location,
            id: self.id,
            topic: self.topic,
        }
    }

    pub(crate) async fn cancel_attachment(&self, db: &OwnDb) -> Result<()> {
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        sqlx::query("DELETE FROM manifest_matches WHERE id=? AND info_hash=? AND recoverable=0")
            .bind(self.id)
            .bind(self.topic.as_slice())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) fn candidates(&self) -> super::candidates::Scope {
        super::candidates::Scope::Admitted {
            last: self.last_location,
            id: self.id,
            topic: self.topic,
        }
    }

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

    /// Claim precisely the deferred receipt, never an older pending job
    /// or a newer registration for the same topic. Rotate the lease as at boot.
    pub(crate) async fn retry(self, db: &OwnDb) -> Result<Option<([u8; 20], Attempt)>> {
        db.claim_match(self.id, self.id).await
    }

    /// Preserve a metadata-only match for another boot. The startup horizon
    /// prevents a missing mount from causing a hot loop in this process.
    pub(crate) async fn defer_read_failure(&self, db: &OwnDb) -> Result<bool> {
        let changed = sqlx::query(
            "UPDATE manifest_matches SET read_retries=read_retries+1
            WHERE id=? AND info_hash=? AND read_retries<3",
        )
        .bind(self.id)
        .bind(self.topic.as_slice())
        .execute(&db.pool)
        .await?;
        Ok(changed.rows_affected() == 1)
    }

    #[cfg(test)]
    pub(crate) async fn publish(self, db: &OwnDb, bindings: &[Binding]) -> Result<()> {
        CheckedBindings::check(bindings).await?;
        self.publish_bindings(db, bindings, false).await
    }

    #[cfg(test)]
    pub(crate) async fn attach(&self, db: &OwnDb, bindings: &[Binding]) -> Result<()> {
        CheckedBindings::check(bindings).await?;
        self.publish_bindings(db, bindings, true).await
    }

    async fn publish_bindings(&self, db: &OwnDb, bindings: &[Binding], attach: bool) -> Result<()> {
        let topic = self.topic.as_slice();
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let claimed = sqlx::query(
            "DELETE FROM manifest_matches WHERE id=? AND info_hash=? AND recoverable=?",
        )
        .bind(self.id)
        .bind(topic)
        .bind(!attach)
        .execute(&mut *tx)
        .await?;
        ensure!(claimed.rows_affected() == 1, "manifest match superseded");
        if attach {
            let downloading: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM download_sources ds
                 JOIN downloads d ON d.id=ds.download_id
                 WHERE ds.info_hash=? AND d.state IN ('pending','downloading'))",
            )
            .bind(topic)
            .fetch_one(&mut *tx)
            .await?;
            ensure!(!downloading, "torrent downloading during attach");
        }
        // Validate and apply together. A missing join or competing membership
        // rejects the entire layout, including changes from earlier chunks.
        for batch in bindings.chunks(128) {
            if attach {
                // Only explicit attach may replace incumbents. Preserve any
                // paused membership so the guarded update below rejects it.
                sqlx::query("DELETE FROM torrent_memberships
                  WHERE info_hash=?2 AND file_index IN (SELECT json_extract(value,'$.slot') FROM json_each(?1))
                  AND EXISTS(SELECT 1 FROM managed_files mf WHERE mf.id=torrent_memberships.file_id AND mf.paused=0)")
                  .bind(Json(batch)).bind(topic).execute(&mut *tx).await?;
            }
            let changed = sqlx::query(
                "UPDATE torrent_files AS tf
                SET disk_path=CASE WHEN mf.paused AND tf.size>0 THEN '' ELSE fl.path END
                FROM json_each(?1) AS b
                JOIN file_locations fl ON fl.id=json_extract(b.value,'$.location')
                JOIN managed_files mf ON mf.id=fl.file_id
                WHERE tf.info_hash=?2 AND tf.file_index=json_extract(b.value,'$.slot')
                  AND (?3 OR COALESCE(tf.disk_path,'')='' OR tf.disk_path=fl.path)
                  AND (NOT ?3 OR (mf.paused=0 AND fl.id<=?4))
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
                .bind(Json(batch)).bind(topic).bind(attach).bind(self.last_location).execute(&mut *tx).await?;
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
        if attach {
            sqlx::query("UPDATE torrent_pieces SET have=0 WHERE info_hash=?")
                .bind(topic)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("UPDATE torrents SET state='verifying' WHERE info_hash=? AND state<>'stopped'")
            .bind(topic)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
}
