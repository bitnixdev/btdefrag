//! Repair only exact, currently eligible disk-path bindings. The ordered
//! search is read-only. A writer revisits at most PAGE slots, never the
//! library; even a stale page cannot import a new or reassigned location.
use super::{OwnDb, QueryBuilder};
use anyhow::{Context, Result};

#[cfg(test)]
mod tests;

const PAGE: usize = 128;
type Key = (Vec<u8>, i32);
type Missing = (Vec<u8>, i32, i64, i64);

pub(crate) struct Repairs {
    db: OwnDb,
    range: Option<(Key, Key)>,
}

pub(crate) struct Batch {
    db: OwnDb,
    missing: Vec<Missing>,
    end: Key,
}

const ELIGIBLE: &str = " AND tf.disk_path != '' AND mf.paused=0
 AND NOT EXISTS (SELECT 1 FROM torrent_memberships prior
   WHERE prior.info_hash=tf.info_hash AND prior.file_index=tf.file_index)
 AND NOT EXISTS (SELECT 1 FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
   WHERE ds.info_hash=tf.info_hash AND d.state IN ('pending','downloading'))";

impl OwnDb {
    pub(crate) fn membership_repairs(&self) -> Repairs {
        Repairs {
            db: self.clone(),
            range: None,
        }
    }

    pub async fn reconcile_memberships_by_disk_path(&self) -> Result<u64> {
        let mut next = Some(self.membership_repairs());
        let mut total = 0;
        while let Some(read) = next {
            let Some(batch) = read.page().await? else {
                break;
            };
            let (created, more) = batch.commit().await?;
            total += created;
            next = more;
        }
        Ok(total)
    }
}

impl Repairs {
    pub(crate) async fn page(self) -> Result<Option<Batch>> {
        let Self { db, range } = self;
        let (after, end) = match range {
            Some((after, end)) => (Some(after), end),
            None => {
                let last = sqlx::query_as::<_, Key>(
                    "SELECT info_hash,file_index FROM torrent_files
                     ORDER BY info_hash DESC,file_index DESC LIMIT 1",
                )
                .fetch_optional(&db.pool)
                .await?;
                let Some(end) = last else { return Ok(None) };
                (None, end)
            }
        };
        let mut read = QueryBuilder::new(
            "SELECT tf.info_hash,tf.file_index,fl.id,fl.file_id
          FROM torrent_files tf CROSS JOIN file_locations fl ON fl.path=tf.disk_path
          CROSS JOIN managed_files mf ON mf.id=fl.file_id
          WHERE (tf.info_hash,tf.file_index)<=(",
        );
        read.push_bind(&end.0).push(",").push_bind(end.1).push(")");
        if let Some((topic, index)) = after {
            read.push(" AND (tf.info_hash,tf.file_index)>(")
                .push_bind(topic)
                .push(",")
                .push_bind(index)
                .push(")");
        }
        let missing = read
            .push(ELIGIBLE)
            .push(" ORDER BY tf.info_hash,tf.file_index LIMIT ")
            .push_bind(PAGE as i64)
            .build_query_as::<Missing>()
            .fetch_all(&db.pool)
            .await
            .context("find missing disk-path memberships")?;
        Ok((!missing.is_empty()).then_some(Batch { db, missing, end }))
    }
}

impl Batch {
    pub(crate) async fn commit(self) -> Result<(u64, Option<Repairs>)> {
        let Self { db, missing, end } = self;
        let mut insert = QueryBuilder::new("WITH wanted(topic,slot,location,file) AS (");
        insert.push_values(&missing, |mut row, (topic, slot, location, file)| {
            row.push_bind(topic)
                .push_bind(slot)
                .push_bind(location)
                .push_bind(file);
        });
        insert.push(") INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent)
          SELECT fl.file_id,tf.info_hash,tf.file_index,tf.path FROM wanted w
          CROSS JOIN torrent_files tf ON tf.info_hash=w.topic AND tf.file_index=w.slot
          CROSS JOIN file_locations fl ON fl.id=w.location AND fl.file_id=w.file AND fl.path=tf.disk_path
          CROSS JOIN managed_files mf ON mf.id=fl.file_id
          WHERE 1").push(ELIGIBLE).push(" ON CONFLICT(file_id,info_hash,file_index) DO NOTHING");
        let created = {
            let mut writer = db.scan_writer().await?;
            let mut tx = writer.begin().await?;
            let result = insert
                .build()
                .execute(&mut *tx)
                .await
                .context("repair disk-path memberships")?;
            tx.commit().await?;
            result.rows_affected()
        };
        // Advance over skipped rows too. No long-lived read transaction
        // and no chase after new topics beyond the initial horizon.
        let next = if missing.len() == PAGE {
            let (topic, index, _, _) = missing.last().unwrap();
            Some(Repairs {
                db,
                range: Some(((topic.clone(), *index), end)),
            })
        } else {
            None
        };
        Ok((created, next))
    }
}
