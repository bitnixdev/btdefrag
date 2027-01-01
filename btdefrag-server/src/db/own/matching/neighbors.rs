//! Recheck the previous v1 layout off the catalog actor. Independent
//! additions do not touch these ranges, including shared boundary pieces.
use super::{ChangeTime, OwnDb, Stamp};
use crate::bep::{bep_0003::piece::PieceHash, bep_0052::metainfo::TorrentVersion};
use crate::db::own::TorrentState;
use crate::db::own::discovery::Samples;
use crate::storage::{
    capacity::IngestCapacity,
    layout::{TorrentFile, TorrentLayout},
    resolve::{CandidateProof, CandidateReads},
    scan::MatchActivity,
};
use anyhow::{Context, Result, ensure};
use sqlx::SqliteConnection;
use std::ops::Range;
use std::sync::Arc;

mod deferred;
pub(crate) use deferred::Deferred;
mod pieces;
use pieces::Pieces;
mod sample;
pub(crate) use sample::Sample;

// Keep speculative work during registration small. The final scan
// checks one layout at a time, yielding the probe between 16 MiB turns.
// At the final limit its bitmap pair and ordered SHA-1s use 5.5 MiB.
const FINAL_PIECES: i64 = 262_144;
const FINAL_FILES: usize = 16_384;

#[derive(Clone, Copy)]
enum Scope<'a> {
    Early(&'a CandidateProof),
    Final(&'a MatchActivity, &'a [i32], Option<&'a Samples>),
    Deferred(Deferred),
}
impl Scope<'_> {
    fn limits(self) -> (usize, i64) {
        match self {
            Self::Early(_) => (256, 4096),
            Self::Final(..) | Self::Deferred(_) => (FINAL_FILES, FINAL_PIECES),
        }
    }

    fn pieces(self, slots: &[Slot], count: u32, length: i64) -> Result<Pieces> {
        match self {
            Self::Deferred(job) => Ok(Pieces::one(job.range(count)?)),
            Self::Final(_, files, samples) => {
                Pieces::touching(slots, files, samples, count, length)
            }
            Self::Early(_) => Ok(Pieces::one(0..count)),
        }
    }
}

#[derive(PartialEq, Eq, sqlx::FromRow)]
struct Slot {
    file_index: i32,
    size: i64,
    disk_path: String,
    location: Option<i64>,
    file_id: Option<i64>,
    registered_size: Option<i64>,
    device: Option<i64>,
    inode: Option<i64>,
    mtime_ns: Option<i64>,
    eligible: bool,
}

impl Slot {
    async fn load(conn: &mut SqliteConnection, topic: &[u8], limit: usize) -> Result<Vec<Self>> {
        // A membership-only binding may resolve to another location. Do not
        // guess which one: leave those layouts to the general refresh.
        Ok(sqlx::query_as("SELECT tf.file_index,tf.size,COALESCE(tf.disk_path,'') AS disk_path,
             fl.id AS location,fl.file_id,mf.size AS registered_size,fl.device,fl.inode,fl.mtime_ns,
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
             WHERE tf.info_hash=? ORDER BY tf.file_index LIMIT ?")
             .bind(topic).bind(limit as i64 + 1).fetch_all(conn).await?)
    }

    fn registered(&self) -> Option<Stamp> {
        Some(Stamp {
            size: self.registered_size?,
            device: self.device?,
            inode: self.inode?,
            mtime: self.mtime_ns?,
        })
    }

    fn stamp(&self, failures: Option<&CandidateReads>) -> Result<Option<(Stamp, ChangeTime)>> {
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
    failures: Arc<CandidateReads>,
    slots: Arc<[Slot]>,
    sources: Arc<[usize]>,
    pieces: Pieces,
    stamps: Vec<Option<(Stamp, ChangeTime)>>,
    hashes: Vec<[u8; 20]>,
    have: Vec<u8>,
    previous: Vec<u8>,
}

impl Neighbors {
    fn observe(
        slots: &[Slot],
        sources: &[usize],
        failures: Option<&CandidateReads>,
    ) -> Result<Vec<Option<(Stamp, ChangeTime)>>> {
        let mut stamps = vec![None; slots.len()];
        for &i in sources {
            stamps[i] = slots[i].stamp(failures)?;
        }
        Ok(stamps)
    }

    pub(crate) async fn verify(
        db: &OwnDb,
        topic: [u8; 20],
        length: i64,
        proof: Arc<CandidateProof>,
        capacity: &IngestCapacity,
    ) -> Result<Option<Self>> {
        Self::read(db, topic, length, Scope::Early(&proof), available, capacity).await
    }

    async fn read(
        db: &OwnDb,
        topic: [u8; 20],
        length: i64,
        scope: Scope<'_>,
        read: PieceRead,
        capacity: &IngestCapacity,
    ) -> Result<Option<Self>> {
        let (files, pieces) = scope.limits();
        let allow_missing = !matches!(scope, Scope::Early(_));
        let slots = {
            let mut conn = db.pool.acquire().await?;
            Slot::load(&mut conn, &topic, files).await?
        };
        if slots.len() > files
            || !slots.iter().any(|s| !s.disk_path.is_empty())
            || slots.iter().any(|s| !s.eligible)
        {
            return Ok(None);
        }
        let size = slots
            .iter()
            .try_fold(0i64, |sum, s| sum.checked_add(s.size))
            .context("neighbor size overflow")?;
        if size <= 0 || length <= 0 || 1 + (size - 1) / length > pieces {
            return Ok(None);
        }
        // A concurrent withdrawal may only change the bitmap. Don't
        // overwrite it just because paths and content stayed the same.
        // Read both guards for this window in one query. On a sparse
        // multi-TiB layout loading every digest per window is quadratic.
        let pieces = scope.pieces(&slots, (1 + (size - 1) / length) as u32, length)?;
        let mut hashes = Vec::with_capacity(pieces.len());
        let mut previous = Vec::with_capacity(pieces.len());
        for range in pieces.ranges() {
            let rows = sqlx::query_as::<_, (u32, Vec<u8>, bool)>(
                "SELECT piece_index,sha1_hash,have FROM torrent_pieces WHERE info_hash=?
             AND piece_index>=? AND piece_index<? ORDER BY piece_index",
            )
            .bind(topic.as_slice())
            .bind(range.start)
            .bind(range.end)
            .fetch_all(&db.pool)
            .await?;
            if rows.len() != range.len() {
                return Ok(None);
            }
            for ((index, bytes, have), expected) in rows.into_iter().zip(range.clone()) {
                ensure!(index == expected, "non-contiguous piece hashes");
                let hash: [u8; 20] = bytes
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid SHA-1 length"))?;
                if let Scope::Early(proof) = scope {
                    ensure!(
                        proof.v1_or_merkle_piece_hash(index) == Some(hash),
                        "neighbor proof changed"
                    );
                }
                hashes.push(hash);
                previous.push(u8::from(have));
            }
        }
        let (layout, evidence) = tokio::task::spawn_blocking(move || {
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
            let failures = Arc::new(CandidateReads::default());
            let sources = pieces.sources(&layout, length);
            let stamps = Self::observe(&slots, &sources, allow_missing.then_some(&failures))?;
            Ok::<_, anyhow::Error>((
                layout,
                Self {
                    failures,
                    slots: slots.into(),
                    sources,
                    stamps,
                    previous,
                    hashes,
                    have: Vec::with_capacity(pieces.len()),
                    pieces,
                },
            ))
        })
        .await??;
        evidence
            .authenticate(capacity, layout, length, scope, read)
            .await
            .map(Some)
    }

    /// Carry the original stamps and availability across all turns. A
    /// partial bitmap never escapes; publication checks the entire input.
    async fn authenticate(
        self,
        capacity: &IngestCapacity,
        layout: TorrentLayout,
        length: i64,
        scope: Scope<'_>,
        read: impl FnMut(&TorrentLayout, u32, &dyn Fn(i32) -> Option<i64>) -> Result<Option<Vec<u8>>>
        + Send
        + 'static,
    ) -> Result<Self> {
        let per_turn = (16 * 1024 * 1024 / length).clamp(1, 64) as u32;
        let allow_missing = !matches!(scope, Scope::Early(_));
        let optional = matches!(scope, Scope::Deferred(_));
        if let Scope::Final(activity, ..) = scope {
            activity.update(|p| {
                p.pieces_checked = 0;
                p.pieces_total = self.pieces.len() as u32;
            });
        }
        let mut evidence = self;
        let mut read = read;
        let pieces = evidence.pieces.clone();
        for turn in pieces.turns(per_turn) {
            let layout = layout.clone();
            (evidence, read) = capacity
                .probe(move || {
                    let topic = layout.info_hash;
                    let Self {
                        slots,
                        stamps,
                        hashes,
                        have,
                        previous,
                        failures,
                        pieces,
                        ..
                    } = &mut evidence;
                    let extent = |file: i32| stamps.get(file as usize)?.map(|(s, _)| s.size);
                    let unchanged = |file: i32| {
                        let (stamp, _) = stamps[file as usize]?;
                        (slots[file as usize].registered()? == stamp).then_some(stamp.size)
                    };
                    for index in turn {
                        // A background pass fills missing coverage. Preserve
                        // an existing bit only if every contributor is still
                        // registered and current. Never create credit here.
                        if optional
                            && previous[have.len()] == 1
                            && layout.available_range(index, unchanged)?.is_some()
                        {
                            have.push(1);
                            continue;
                        }
                        let expected = hashes[have.len()];
                        if let Some(sample) = pieces.samples.get(&index)
                            && sample.authenticates(stamps, expected)
                        {
                            have.push(1);
                            continue;
                        }
                        let bytes = match read(&layout, index, &extent) {
                            Err(error) if allow_missing => {
                                let Some(io) = error.downcast_ref::<std::io::Error>() else {
                                    return Err(error);
                                };
                                failures.record_at(
                                    format_args!("{} piece {index}", hex::encode(topic)),
                                    io,
                                );
                                None
                            }
                            other => other?,
                        };
                        have.push(u8::from(
                            bytes.is_some_and(|data| PieceHash::from(expected).matches(&data)),
                        ));
                    }

                    Ok::<_, anyhow::Error>((evidence, read))
                })
                .await??;
            if let Scope::Final(activity, ..) = scope {
                activity.update(|p| p.pieces_checked = evidence.have.len() as u32);
            }
        }
        Ok(evidence)
    }

    pub(super) async fn check(&self) -> Result<()> {
        let slots = self.slots.clone();
        let failures = self.failures.clone();
        let sources = self.sources.clone();
        let current =
            tokio::task::spawn_blocking(move || Self::observe(&slots, &sources, Some(&failures)))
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
            self.have.len() as i64 == count,
            "incomplete neighbor verification"
        );
        self.replace_pieces(tx, topic).await
    }

    /// Only touch the authenticated range. Other pieces, including shared
    /// boundaries in the next window, retain their exact previous state.
    async fn replace_pieces(&self, tx: &mut SqliteConnection, topic: &[u8]) -> Result<()> {
        ensure!(
            self.have.len() == self.pieces.len()
                && Slot::load(tx, topic, self.slots.len()).await?.as_slice() == self.slots.as_ref(),
            "verified neighbors superseded"
        );
        let mut offset = 0;
        for range in self.pieces.ranges() {
            let slice = offset..offset + range.len();
            offset = slice.end;
            let updated = sqlx::query(
                "UPDATE torrent_pieces SET have=(substr(?1,1+piece_index-?6,1)=X'01')
            WHERE info_hash=?2 AND piece_index>=?6 AND piece_index<?3
            AND sha1_hash=substr(?4,1+(piece_index-?6)*20,20)
            AND have=(substr(?5,1+piece_index-?6,1)=X'01')",
            )
            .bind(&self.have[slice.clone()])
            .bind(topic)
            .bind(range.end)
            .bind(self.hashes[slice.clone()].as_flattened())
            .bind(&self.previous[slice])
            .bind(range.start)
            .execute(&mut *tx)
            .await?;
            ensure!(
                updated.rows_affected() == range.len() as u64,
                "verified neighbor hashes or availability superseded"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::{Digest, Sha1};
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn a_waiting_digest_preempts_the_next_batch_without_losing_credit_or_errors() -> Result<()>
    {
        let count = 131;
        let layout = TorrentLayout::from_resolved(
            [1; 20],
            1,
            TorrentVersion::V1Only,
            vec![TorrentFile {
                file_index: 0,
                path: "test".into(),
                disk_path: "test".into(),
                size: count,
                is_padding: false,
            }],
        );
        let evidence = Neighbors {
            failures: Arc::default(),
            slots: Arc::from([]),
            sources: Arc::default(),
            pieces: Pieces::one(0..count as u32),
            stamps: vec![],
            previous: vec![1; count as usize],
            hashes: (0..count).map(|i| Sha1::digest([i as u8]).into()).collect(),
            have: vec![],
        };
        let capacity = IngestCapacity::configured(Some(2));
        let one = capacity.hash().await?;
        let (tx, started) = tokio::sync::oneshot::channel();
        let (release, rx) = std::sync::mpsc::channel();
        let seen = Arc::new(std::sync::atomic::AtomicU32::default());
        let progress = seen.clone();
        let work = capacity.clone();
        let mut tx = Some(tx);
        let task = tokio::spawn(async move {
            evidence
                .authenticate(
                    &work,
                    layout,
                    1,
                    Scope::Final(&MatchActivity::default(), &[], None),
                    move |_, index, _| {
                        assert_eq!(
                            index,
                            progress.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                        );
                        if index == 0 {
                            tx.take().unwrap().send(()).unwrap();
                            rx.recv_timeout(Duration::from_secs(5))?;
                        }
                        match index {
                            63 => Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()),
                            64 => Ok(None),
                            128 => Ok(Some(vec![0])),
                            _ => Ok(Some(vec![index as u8])),
                        }
                    },
                )
                .await
        });
        timeout(Duration::from_secs(5), started).await??;
        let mut queued = Box::pin(capacity.hash());
        assert!(futures::poll!(&mut queued).is_pending());
        release.send(())?;
        let second = timeout(Duration::from_secs(5), queued).await??;
        assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 64);
        assert!(!task.is_finished());
        drop(second);
        let result = timeout(Duration::from_secs(5), task).await???;
        drop(one);
        assert!(result.failures.needs_retry());
        assert_eq!(result.hashes.len(), count as usize);
        assert_eq!(result.previous, vec![1; count as usize]);
        assert_eq!(
            result.have,
            (0..count)
                .map(|i| u8::from(!matches!(i, 63 | 64 | 128)))
                .collect::<Vec<_>>()
        );
        Ok(())
    }
}

/// Final evidence replaces all covered bits, including negative evidence
/// and shared boundaries. Most obligations still cover the entire layout.
pub(crate) struct Rechecked {
    topic: [u8; 20],
    size: i64,
    length: i64,
    state: TorrentState,
    evidence: Neighbors,
    deferred: Option<Deferred>,
}

// Even incomplete reads must withdraw unavailable pieces. Only the
// receipt, not publication of healthy ranges, waits for a complete pass.
pub(crate) struct CheckedCredit {
    state: TorrentState,
    failures: Arc<CandidateReads>,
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
    #[cfg(test)]
    pub(crate) async fn evaluate(
        db: OwnDb,
        topic: [u8; 20],
        capacity: IngestCapacity,
    ) -> Result<Option<Self>> {
        Self::track(
            db,
            topic,
            capacity,
            MatchActivity::default(),
            Arc::default(),
            Arc::default(),
        )
        .await
    }

    pub(crate) async fn track(
        db: OwnDb,
        topic: [u8; 20],
        capacity: IngestCapacity,
        activity: MatchActivity,
        files: Arc<[i32]>,
        samples: Samples,
    ) -> Result<Option<Self>> {
        Self::measure(
            db,
            topic,
            capacity,
            available,
            Scope::Final(&activity, &files, Some(&samples)),
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn evaluate_with(
        db: OwnDb,
        topic: [u8; 20],
        capacity: IngestCapacity,
        read: PieceRead,
        activity: MatchActivity,
    ) -> Result<Option<Self>> {
        Self::measure(
            db,
            topic,
            capacity,
            read,
            Scope::Final(&activity, &[], None),
        )
        .await
    }

    async fn measure(
        db: OwnDb,
        topic: [u8; 20],
        capacity: IngestCapacity,
        read: PieceRead,
        scope: Scope<'_>,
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
            || 1 + (size - 1) / length > FINAL_PIECES
        {
            return Ok(None);
        }
        let Some(evidence) = Neighbors::read(&db, topic, length, scope, read, &capacity).await?
        else {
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
            deferred: match scope {
                Scope::Deferred(job) => Some(job),
                _ => None,
            },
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

    pub(crate) async fn confirm(self) -> Result<Confirmed> {
        self.evidence.check().await?;
        Ok(Confirmed(self))
    }

    #[cfg(test)]
    pub(crate) async fn publish_for(
        self,
        db: &OwnDb,
        refresh: &crate::db::own::discovery::Refresh,
    ) -> Result<CheckedCredit> {
        self.confirm().await?.publish_for(db, refresh).await
    }
}

/// Only evidence whose backing paths survived the final stamp pass
/// can enter the writer. Recheck the lease and database state there.
pub(crate) struct Confirmed(Rechecked);
impl Confirmed {
    pub(crate) async fn publish_for(
        self,
        db: &OwnDb,
        refresh: &crate::db::own::discovery::Refresh,
    ) -> Result<CheckedCredit> {
        let Self(checked) = self;
        ensure!(checked.topic == refresh.topic, "wrong verification topic");
        let count = 1 + (checked.size - 1) / checked.length;
        let expected = if let Some(job) = checked.deferred {
            Pieces::one(job.range(count.try_into()?)?)
        } else {
            Pieces::touching(
                &checked.evidence.slots,
                &refresh.files,
                Some(&refresh.samples),
                count.try_into()?,
                checked.length,
            )?
        };
        ensure!(
            checked.evidence.pieces == expected,
            "wrong verification ranges"
        );
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        refresh.check(&mut tx).await?;
        let topic = checked.topic.as_slice();
        let current: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM torrents t WHERE info_hash=?1 AND state=?2
             AND meta_version=?3 AND piece_length=?4 AND total_size=?5
             AND (SELECT count(*) FROM torrent_pieces WHERE info_hash=?1)=?6
             AND NOT EXISTS(SELECT 1 FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
                 WHERE ds.info_hash=?1 AND d.state IN ('pending','downloading'))
             AND NOT EXISTS(SELECT 1 FROM manifest_matches WHERE info_hash=?1 AND recoverable=1))"
        )
        .bind(topic)
        .bind(checked.state.as_str())
        .bind(TorrentVersion::V1Only.to_db_int())
        .bind(checked.length)
        .bind(checked.size)
        .bind(count)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(current, "verified layout superseded");
        if let Some(job) = checked.deferred {
            job.check(&mut tx).await?;
        }
        checked.evidence.replace_pieces(&mut tx, topic).await?;
        if let Some(first) = expected.resume {
            Deferred::cover(&mut tx, topic, first).await?;
        }
        let has_credit = checked.evidence.have.contains(&1)
            || (checked.evidence.have.len() as i64 != count
                && sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(SELECT 1 FROM torrent_pieces WHERE info_hash=? AND have=1)",
                )
                .bind(topic)
                .fetch_one(&mut *tx)
                .await?);
        let state = if checked.state == TorrentState::Stopped {
            TorrentState::Stopped
        } else if has_credit {
            TorrentState::Seeding
        } else {
            TorrentState::Registered
        };
        if state != checked.state {
            sqlx::query("UPDATE torrents SET state=? WHERE info_hash=?")
                .bind(state.as_str())
                .bind(topic)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(CheckedCredit {
            state,
            failures: checked.evidence.failures,
        })
    }
}
