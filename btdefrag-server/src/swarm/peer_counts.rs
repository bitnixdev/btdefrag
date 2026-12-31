//! Publish the latest peer count without blocking peer I/O. Seed swarms
//! sample periodically. Download swarms update on individual peer events.
use crate::db::own::OwnDb;
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub(super) struct PublishedPeers {
    latest: Arc<Mutex<i32>>,
    written: Arc<tokio::sync::Mutex<Option<i32>>>,
}

impl PublishedPeers {
    pub(super) fn sample(
        &self,
        db: &OwnDb,
        hash: [u8; 20],
        count: i32,
    ) -> Option<impl Future<Output = ()> + Send + 'static + use<>> {
        // Change the sample and claim the writer in one critical section.
        // A busy writer will pick up the latest count before it retires.
        let mut latest = self.latest.lock().unwrap();
        *latest = count;
        let mut written = self.written.clone().try_lock_owned().ok()?;
        if *written == Some(count) {
            return None;
        }
        let pending = self.latest.clone();
        let db = db.clone();
        Some(async move {
            let mut next = *pending.lock().unwrap();
            loop {
                if *written != Some(next) {
                    match db.update_peer_count(&hash, next).await {
                        Ok(()) => *written = Some(next),
                        Err(error) => log::warn!(
                            "cannot publish peer count for {}: {error:#}",
                            hex::encode(&hash[..6])
                        ),
                    }
                }
                let latest = pending.lock().unwrap();
                if *latest == next {
                    // Release while holding the sample lock. A change after
                    // this point must be able to claim a new writer.
                    drop(written);
                    return;
                }
                next = *latest;
            }
        })
    }

    pub(super) async fn clear(&self, db: &OwnDb, hash: &[u8; 20]) {
        // A private tracker switch supersedes any queued peer events.
        *self.latest.lock().unwrap() = 0;
        let mut written = self.written.lock().await;
        *written = db.update_peer_count(hash, 0).await.ok().map(|()| 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn peer_samples_coalesce_retry_and_order_revocation() -> anyhow::Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let hash = [0u8; 20];
        db.execute_raw(
            "INSERT INTO torrents(info_hash,name,piece_length,total_size,peer_count)
                        VALUES(zeroblob(20),'sample',16,25,7)",
        )
        .await?;
        let reports = PublishedPeers::default();
        let held = db.scan_writer().await?;
        let mut first = Box::pin(reports.sample(&db, hash, 1).unwrap());
        assert!(futures::poll!(&mut first).is_pending());
        for count in [2, 3, 4, 5, 0] {
            assert!(reports.sample(&db, hash, count).is_none());
        }
        drop(held);
        first.await;
        assert_eq!(db.get_torrent_info(&hash).await?.unwrap().peer_count, 0);
        assert!(reports.sample(&db, hash, 0).is_none());
        db.execute_raw(
            "CREATE TRIGGER offline BEFORE UPDATE OF peer_count ON torrents
                        BEGIN SELECT RAISE(ABORT,'offline'); END",
        )
        .await?;
        db.update_peer_count(&hash, 0).await?;
        reports.sample(&db, hash, 3).unwrap().await;
        db.execute_raw("DROP TRIGGER offline").await?;
        reports.sample(&db, hash, 3).unwrap().await;
        assert_eq!(db.get_torrent_info(&hash).await?.unwrap().peer_count, 3);
        assert!(reports.sample(&db, hash, 3).is_none());
        let pending = reports.sample(&db, hash, 5).unwrap();
        tokio::join!(biased; reports.clear(&db, &hash), pending);
        assert_eq!(db.get_torrent_info(&hash).await?.unwrap().peer_count, 0);
        assert!(reports.sample(&db, hash, 0).is_none());
        assert!(reports.sample(&db, hash, 3).is_some());
        Ok(())
    }
}
