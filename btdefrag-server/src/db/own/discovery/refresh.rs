//! Binding and final verification can straddle a restart. Never infer
//! completion from an unchanged path, an existing membership or a cache hit.
use super::{Discovery, EARLY_BYTES, ensure_lease};
use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::db::own::matching::Sample;
use anyhow::{Result, ensure};
use sqlx::{SqliteConnection, types::Json};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) type Samples = Arc<HashMap<i32, Sample>>;

/// In-memory proofs belong to this pass and the last ticket it published.
/// A newer ticket, interruption, or restart leaves the full receipt intact.
#[derive(Default)]
pub(crate) struct ScanSamples {
    topics: HashMap<[u8; 20], (i64, HashMap<i32, Sample>)>,
}

impl ScanSamples {
    pub(crate) fn record(&mut self, refresh: &Refresh, file: i32) {
        let Some((_, id)) = &refresh.ticket else {
            return;
        };
        if refresh.samples.is_empty() && !self.topics.contains_key(&refresh.topic) {
            return;
        }
        let (ticket, samples) = self.topics.entry(refresh.topic).or_default();
        *ticket = *id;
        samples.remove(&file);
        samples.extend(refresh.samples.iter().map(|(&f, &s)| (f, s)));
    }

    pub(crate) fn attach(&mut self, refresh: &mut Refresh) {
        if let Some((_, id)) = &refresh.ticket
            && let Some((ticket, samples)) = self.topics.remove(&refresh.topic)
            && *id == ticket
            && !refresh.files.is_empty()
        {
            refresh.samples = Arc::new(samples);
        }
    }
}

pub(crate) struct Refresh {
    pub(crate) topic: [u8; 20],
    // Empty means a full refresh, including receipts from older builds.
    pub(crate) files: Arc<[i32]>,
    pub(crate) samples: Samples,
    ticket: Option<(Discovery, i64)>,
}

impl Discovery {
    /// A sampled new binding owes its entire file until proof publication.
    /// Other newly bound bytes need a synchronous check. A large existing
    /// v1 layout retains its unrelated credit or pending background check.
    /// Coalesce changed slots, including across a restart.
    pub(in crate::db::own) async fn queue_binding(
        &self,
        tx: &mut SqliteConnection,
        topic: [u8; 20],
        file: i32,
        sample: Option<Sample>,
    ) -> Result<Refresh> {
        if self.fast {
            let sample = match sample {
                Some(s) if s.uncovered(tx, &topic).await? => Some(s),
                _ => None,
            };
            // Rotate the ticket even for a repeat of the same slot. Never
            // narrow a prior mandatory full check. Keep each write indexed
            // instead of copying the growing list for every binding.
            let saved = sqlx::query_scalar(
                "INSERT INTO scan_refreshes(run_id,info_hash)
                 SELECT ?1,?2 FROM torrents t
                 WHERE t.info_hash=?2 AND t.meta_version=?3 AND t.total_size>?4 AND (
                   ?6 OR EXISTS(SELECT 1 FROM deferred_piece_checks WHERE info_hash=?2)
                   OR EXISTS(SELECT 1 FROM torrent_files WHERE info_hash=?2
                             AND file_index<>?5 AND size>0 AND COALESCE(disk_path,'')<>''))
                 ON CONFLICT(run_id,info_hash) DO UPDATE SET id=excluded.id
                 WHERE EXISTS(SELECT 1 FROM scan_refresh_files WHERE run_id=?1 AND info_hash=?2)
                 RETURNING id",
            )
            .bind(self.id)
            .bind(topic.as_slice())
            .bind(TorrentVersion::V1Only.to_db_int())
            .bind(EARLY_BYTES)
            .bind(file)
            .bind(sample.is_some())
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(id) = saved {
                let inserted = sqlx::query(
                    "INSERT INTO scan_refresh_files(run_id,info_hash,file_index)
                     VALUES(?,?,?) ON CONFLICT DO NOTHING",
                )
                .bind(self.id)
                .bind(topic.as_slice())
                .bind(file)
                .execute(tx)
                .await?;
                // Only the final page reader can narrow the proof after all
                // winners are in. An immediate fallback always checks it all.
                let mut refresh = Refresh::new(self, id, topic, Vec::new());
                // Never narrow an earlier required check of this same slot.
                if inserted.rows_affected() == 1
                    && let Some(sample) = sample
                {
                    Arc::make_mut(&mut refresh.samples).insert(file, sample);
                }
                return Ok(refresh);
            }
        }
        self.queue_refresh(tx, topic).await
    }

    // Called only after ensure_binding in the same transaction.
    pub(in crate::db::own) async fn queue_refresh(
        &self,
        tx: &mut SqliteConnection,
        topic: [u8; 20],
    ) -> Result<Refresh> {
        // A required full check supersedes any optional coverage for this
        // topic. Fence a read already in flight in this same transaction.
        sqlx::query("DELETE FROM deferred_piece_checks WHERE info_hash=?")
            .bind(topic.as_slice())
            .execute(&mut *tx)
            .await?;
        let id = sqlx::query_scalar(
            "INSERT OR REPLACE INTO scan_refreshes(run_id,info_hash) VALUES(?,?) RETURNING id",
        )
        .bind(self.id)
        .bind(topic.as_slice())
        .fetch_one(tx)
        .await?;
        Ok(Refresh::new(self, id, topic, Vec::new()))
    }

    pub(crate) async fn refresh_page(
        &self,
        after: Option<i64>,
    ) -> Result<(Option<i64>, Vec<Refresh>)> {
        let mut conn = self.db.pool.acquire().await?;
        ensure_lease(&mut conn, self.id, self.lease).await?;
        let rows = sqlx::query_as::<_, (i64, Vec<u8>, Json<Vec<i32>>)>(
            "SELECT id,info_hash,
                (SELECT json_group_array(file_index) FROM scan_refresh_files f
                 WHERE f.run_id=r.run_id AND f.info_hash=r.info_hash)
             FROM scan_refreshes r WHERE run_id=? AND id>COALESCE(?,0) ORDER BY id LIMIT 32",
        )
        .bind(self.id)
        .bind(after)
        .fetch_all(&mut *conn)
        .await?;
        let last = rows.last().map(|row| row.0);
        let mut page = Vec::with_capacity(rows.len());
        for (id, hash, Json(files)) in rows {
            let topic = hash
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid refresh topic"))?;
            page.push(Refresh::new(self, id, topic, files));
        }
        Ok((last, page))
    }
}

impl Refresh {
    fn new(run: &Discovery, id: i64, topic: [u8; 20], mut files: Vec<i32>) -> Self {
        files.sort_unstable();
        Self {
            topic,
            files: files.into(),
            samples: Default::default(),
            ticket: Some((run.clone(), id)),
        }
    }

    pub(crate) fn inline(topic: [u8; 20]) -> Self {
        Self {
            topic,
            files: Arc::default(),
            samples: Default::default(),
            ticket: None,
        }
    }

    /// Fallback verification still runs on the actor. Do not start the
    /// legacy reset-and-verify sequence for a displaced receipt.
    pub(crate) async fn before_fallback(&self) -> Result<()> {
        if let Some((run, _)) = &self.ticket {
            let mut conn = run.db.pool.acquire().await?;
            self.check(&mut conn).await?;
        }
        Ok(())
    }

    pub(in crate::db::own) async fn check(&self, tx: &mut SqliteConnection) -> Result<()> {
        if let Some((run, id)) = &self.ticket {
            ensure_lease(tx, run.id, run.lease).await?;
            let current: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM scan_refreshes WHERE id=? AND run_id=? AND info_hash=?)",
            )
            .bind(id)
            .bind(run.id)
            .bind(self.topic.as_slice())
            .fetch_one(tx)
            .await?;
            ensure!(current, "scan refresh superseded");
        }
        Ok(())
    }

    // A late completion can neither retire a successor's page nor consume
    // a replacement for the same topic. Topic deletion cascades the receipt.
    pub(crate) async fn acknowledge(self) -> Result<()> {
        if let Some((run, id)) = self.ticket {
            let mut writer = run.db.scan_writer().await?;
            let mut tx = writer.begin().await?;
            ensure_lease(&mut tx, run.id, run.lease).await?;
            sqlx::query("DELETE FROM scan_refreshes WHERE run_id=? AND id=?")
                .bind(run.id)
                .bind(id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        }
        Ok(())
    }
}
