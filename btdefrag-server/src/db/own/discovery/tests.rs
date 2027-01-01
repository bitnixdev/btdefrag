mod latency;
mod matches;
mod recovery;
mod retire;
mod retries;
mod reuse;
mod scheduling;

use super::*;
use crate::storage::{
    file_store::FileStore,
    scan::{DirectoryScan, ScanBatch},
};
use futures::TryStreamExt;
use std::{collections::BTreeMap, fs, os::unix::fs::symlink, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn registration_rejects_only_revoked_slots_across_claim_pages() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    for n in 0..67u8 {
        fs::write(root.join(n.to_string()), [n])?;
    }
    let db = OwnDb::connect_in_memory().await?;
    let run = db.discovery(&[root.display().to_string()], false).await?;
    let store = FileStore::new(db.clone());
    let mut input = run.start().1.try_collect::<Vec<_>>().await?;
    input.sort_by(|a, b| a.0.cmp(&b.0));
    let mut files = Vec::new();
    for (path, _, row) in input {
        files.push(store.prepare_observed(&path, None, row).await?);
    }
    let mut tx = db.pool.begin().await?;
    for n in [0, 32, 65] {
        sqlx::query("UPDATE scan_inputs SET generation=generation+1 WHERE path=?")
            .bind(&files[n].path)
            .execute(&mut *tx)
            .await?;
    }
    for n in [31, 63, 66] {
        sqlx::query("INSERT INTO scan_exclusions(run_id,path,subtree) VALUES(?,?,?)")
            .bind(run.id)
            .bind(&files[n].path)
            .bind(n == 63)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    let rows = store.commit_batch(files).await?;
    assert_eq!(rows.len(), 67);
    for (n, row) in rows.into_iter().enumerate() {
        if [0, 31, 32, 63, 65, 66].contains(&n) {
            assert!(
                row.err()
                    .context("registered revoked claim")?
                    .to_string()
                    .contains("superseded or detached")
            );
        } else {
            row?;
        }
    }
    assert_eq!(db.count_managed_files().await?, 61);
    Ok(())
}

#[tokio::test]
async fn alias_guard_matches_exhaustive_path_and_inode_conflicts() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let mut tx = db.pool.begin().await?;
    for id in 1..=3i64 {
        sqlx::query("INSERT INTO managed_files(id,content_sha256,size) VALUES(?,?,1)")
            .bind(id)
            .bind(vec![id as u8; 32])
            .execute(&mut *tx)
            .await?;
    }
    // Original path (now a different inode), two recorded siblings, and
    // an unrelated same-number inode on a different device.
    sqlx::raw_sql("INSERT INTO scan_runs(request) VALUES('root');
        INSERT INTO scan_observations(run_id,path,device,inode,size,mtime_ns) VALUES(1,'new',1,2,1,1);
        INSERT INTO scan_ready(run_id,path,generation,canonical,known_id,hashed,lease)
            VALUES(1,'new',1,'new',2,0,1);").execute(&mut *tx).await?;
    for mask in 0..64 {
        let ids = [mask % 4, (mask / 4) % 4, mask / 16];
        sqlx::query("DELETE FROM file_locations")
            .execute(&mut *tx)
            .await?;
        for ((path, device, inode), id) in
            [("new", 1, 1), ("a", 1, 2), ("b", 1, 2), ("other", 2, 2)]
                .into_iter()
                .zip(ids.into_iter().chain([1]))
        {
            if id != 0 {
                sqlx::query(
                    "INSERT INTO file_locations(file_id,path,inode,device) VALUES(?,?,?,?)",
                )
                .bind(id)
                .bind(path)
                .bind(inode)
                .bind(device)
                .execute(&mut *tx)
                .await?;
            }
        }
        for known in [true, false] {
            sqlx::query("UPDATE scan_inputs SET sha256=?,pieces_root=?")
                .bind(vec![2u8; 32])
                .bind(vec![7u8; 32])
                .execute(&mut *tx)
                .await?;
            sqlx::query("UPDATE scan_ready SET known_id=?,hashed=?")
                .bind(known.then_some(2))
                .bind(!known)
                .execute(&mut *tx)
                .await?;
            let count: i64 =
                sqlx::query_scalar("SELECT count(*) FROM scan_replacements WHERE receipt=1")
                    .fetch_one(&mut *tx)
                    .await?;
            assert_eq!(
                count,
                i64::from(ids.iter().any(|&id| id != 0 && id != 2)),
                "{ids:?} known={known}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn reopen_replays_only_unfinished_directories_and_deduplicates_pages() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let database = temp.path().join("index.db");
    let root = temp.path().join("library");
    let child = root.join("unfinished");
    fs::create_dir_all(&child)?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect(&database).await?;
    let run = db.discovery(&roots, false).await?;
    let root_id = sqlx::query_scalar("SELECT id FROM scan_frontier")
        .fetch_one(&db.pool)
        .await?;
    let mut expected = BTreeMap::new();
    let mut first = Batch::default();
    first.children.push(child.display().to_string());
    for i in 0..(3 * PAGE + 7) {
        let path = child.join(format!("episode-{i:04}"));
        fs::write(&path, vec![13; i])?;
        if i < PAGE {
            first
                .files
                .push((path.display().to_string(), path.metadata()?));
        }
        expected.insert(path, i as u64);
    }
    // Parent committed, one child page durable, process interrupted mid-directory.
    run.persist(
        Batch {
            children: std::mem::take(&mut first.children),
            ..Default::default()
        },
        Some(root_id),
    )
    .await?;
    run.persist(first, None).await?;
    let id = run.id;
    db.pool.close().await;
    fs::write(root.join("not-in-original-walk"), b"new")?;

    let db = OwnDb::connect(&database).await?;
    let run = db.discovery(&roots, false).await?;
    assert_eq!(run.id, id);
    let (totals, input) = run.start();
    let rows: Vec<_> = input.map_ok(|(p, n, _)| (p, n)).try_collect().await?;
    assert_eq!(rows.len(), expected.len());
    assert_eq!(totals.borrow().bytes, expected.values().sum::<u64>());
    assert_eq!(rows.into_iter().collect::<BTreeMap<_, _>>(), expected);
    db.pool.close().await;

    // Completed traversal, no registration yet: don't require another walk.
    fs::rename(&root, temp.path().join("offline"))?;
    let db = OwnDb::connect(&database).await?;
    let run = db.discovery(&roots, false).await?;
    let rows: BTreeMap<_, _> = run
        .start()
        .1
        .map_ok(|(p, n, _)| (p, n))
        .try_collect()
        .await?;
    assert_eq!(rows, expected);
    assert!(run.finish().await?.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scan_observations")
            .fetch_one(&db.pool)
            .await?,
        0
    );
    assert_ne!(db.discovery(&roots, false).await?.id, id);
    Ok(())
}

#[tokio::test]
async fn resume_checkpoints_legacy_observations_then_counts_only_new_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let roots = [dir.path().display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    let run = db.discovery(&roots, false).await?;
    // An interrupted pre-upgrade scan has observations but no checkpoint.
    sqlx::query(
        "INSERT INTO scan_observations(run_id,path,device,inode,size,mtime_ns)
                 VALUES (?1,'first',1,1,7,0),(?1,'second',1,2,0,0)",
    )
    .bind(run.id)
    .execute(&db.pool)
    .await?;
    let restored = run.restored_totals().await?;
    assert_eq!((restored.files, restored.bytes), (2, 7));
    let file = dir.path().join("fixture");
    fs::write(&file, [1; 13])?;
    for paths in [["first", "third"], ["third", "third"], ["fourth", "second"]] {
        let mut batch = Batch::default();
        for path in paths {
            batch.files.push((path.to_owned(), file.metadata()?));
        }
        batch.errors.push("offline".into());
        run.persist(batch, None).await?;
        let expected = sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT count(*),sum(size),max(id) FROM scan_observations WHERE run_id=?",
        )
        .bind(run.id)
        .fetch_one(&db.pool)
        .await?;
        let saved = sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT observed_files,observed_bytes,observed_through FROM scan_runs WHERE id=?",
        )
        .bind(run.id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(saved, expected);
        let totals = run.restored_totals().await?;
        assert_eq!(
            (
                totals.files,
                totals.bytes,
                totals.latest,
                totals.walk_errors
            ),
            (expected.0 as u64, expected.1 as u64, Some(expected.2), 1)
        );
    }
    let resumed = db.discovery(&roots, false).await?;
    assert!(run.restored_totals().await.is_err());
    let totals = resumed.restored_totals().await?;
    assert_eq!((totals.files, totals.bytes), (4, 33));
    Ok(())
}

#[tokio::test]
async fn failed_directory_checkpoint_keeps_committed_pages_available_for_retry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let paths = [dir.path().display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    for i in 0..PAGE + 3 {
        fs::write(dir.path().join(i.to_string()), i.to_le_bytes())?;
    }
    sqlx::query(
        "CREATE TRIGGER interrupt_walk BEFORE UPDATE OF complete ON scan_frontier
        BEGIN SELECT RAISE(ABORT, 'interrupted checkpoint'); END",
    )
    .execute(&db.pool)
    .await?;
    let run = db.discovery(&paths, false).await?;
    let (_, stream) = run.start();
    tokio::pin!(stream);
    // The first page is consumable even though this directory never completes.
    for _ in 0..PAGE {
        assert!(stream.try_next().await?.is_some());
    }
    let error = stream
        .try_next()
        .await
        .err()
        .context("expected failed checkpoint")?;
    assert!(format!("{error:#}").contains("interrupted checkpoint"));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM scan_observations")
            .fetch_one(&db.pool)
            .await?,
        PAGE as i64
    );
    sqlx::query("DROP TRIGGER interrupt_walk")
        .execute(&db.pool)
        .await?;
    let resumed = db.discovery(&paths, false).await?;
    let totals = resumed.restored_totals().await?;
    assert_eq!(totals.files, PAGE as u64);
    assert_eq!(totals.bytes, (PAGE * size_of::<usize>()) as u64);
    let rows: BTreeMap<_, _> = resumed
        .start()
        .1
        .map_ok(|(p, n, _)| (p, n))
        .try_collect()
        .await?;
    assert_eq!(rows.len(), PAGE + 3);
    Ok(())
}

#[tokio::test]
async fn empty_directory_pages_advance_only_after_writer_admission() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for i in 0..PAGE + 1 {
        fs::create_dir(dir.path().join(i.to_string()))?;
    }
    let roots = [dir.path().display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    let run = db.discovery(&roots, false).await?;
    let guard = db.scan_writes.lock().await;
    let (totals, paths) = run.start();
    timeout(Duration::from_secs(5), async {
        while run.walk_step() != DiscoveryStep::WaitingForWriter {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(totals.borrow().pages, 0);
    assert!(!totals.borrow().complete);
    drop(guard);
    assert!(paths.try_collect::<Vec<_>>().await?.is_empty());
    assert_eq!(totals.borrow().files, 0);
    assert_eq!(totals.borrow().pages, PAGE as u64 + 3);
    assert!(totals.borrow().complete);
    let resumed = db.discovery(&roots, false).await?;
    let (new, paths) = resumed.start();
    assert!(paths.try_collect::<Vec<_>>().await?.is_empty());
    assert_eq!(new.borrow().pages, 0);
    assert!(new.borrow().complete);
    Ok(())
}

#[tokio::test]
async fn overlapping_roots_preserve_hidden_policy_links_and_walk_errors() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let child = root.join("albums");
    fs::create_dir(&child)?;
    fs::create_dir(root.join(".cache"))?;
    fs::write(root.join(".cache/cover"), b"cover")?;
    fs::write(child.join(".hidden"), b"index")?;
    fs::write(child.join("track"), b"track")?;
    fs::hard_link(child.join("track"), root.join("alias"))?;
    symlink(root, child.join("cycle"))?;
    symlink(child.join("track"), root.join("link"))?;
    let roots =
        [root, child.as_path(), root, &root.join("absent")].map(|p| p.display().to_string());
    let db = OwnDb::connect_in_memory().await?;
    for (hidden, count) in [(false, 2), (true, 4)] {
        let run = db.discovery(&roots, hidden).await?;
        let paths: Vec<_> = run
            .start()
            .1
            .map_ok(|(path, _, _)| path)
            .try_collect()
            .await?;
        assert_eq!(paths.len(), count, "{paths:?}");
        let errors = run.finish().await?;
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains("absent"));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hardlinks_share_hash_work_but_every_location_is_verified() -> Result<()> {
    use crate::storage::scan::ScanProgress;
    let dir = tempfile::tempdir()?;
    let original = dir.path().join("original");
    let data = vec![0xb7; 512 * 1024 + 13];
    fs::write(&original, &data)?;
    // A byte-identical, separate inode still needs its own proof.
    fs::write(dir.path().join("copy"), &data)?;
    for i in 0..(PAGE + 7) {
        fs::hard_link(&original, dir.path().join(format!("alias-{i}")))?;
    }
    let parent = dir.path().canonicalize()?;
    let mut expected = fs::read_dir(&parent)?
        .map(|e| e.map(|e| e.path().display().to_string()))
        .collect::<std::io::Result<Vec<_>>>()?;
    expected.sort();
    let mount = tempfile::tempdir()?;
    let link = mount.path().join("linked-root");
    symlink(&parent, &link)?;
    for workers in [1, 4, 24] {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let scan = DirectoryScan::new(store.clone()).with_workers(Some(workers));
        let paths = [link.display().to_string()];
        let (progress, mut events) = mpsc::channel(64);
        let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
        let catalog = async {
            while let Some(batch) = rx.recv().await {
                let _ = batch.reply.send(store.commit_batch(batch.files).await);
            }
        };
        let (result, ()) =
            tokio::join!(scan.run(&paths, false, &progress, Some(tx), false), catalog);
        let result = result?;
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(
            result.files_registered + result.files_skipped,
            (PAGE + 9) as u64
        );
        let mut last = None;
        while let Ok(event) = events.try_recv() {
            if let ScanProgress::Registering { rates, .. } = event {
                last = Some(rates);
            }
        }
        let rates = last.context("missing hash totals")?;
        assert_eq!(rates.hashed, 2 * data.len() as u64, "{workers} workers");
        assert_eq!(rates.remaining, 0);
        assert_eq!(rates.processed, (PAGE + 9) as u64 * data.len() as u64);
        let files = db.list_managed_files().await?;
        assert_eq!(files.len(), 1);
        assert_eq!(
            db.file_location_paths_for_id(files[0].0.id).await?,
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn only_digest_owner_waits_for_capacity_while_both_links_age() -> Result<()> {
    use crate::storage::{capacity::IngestCapacity, scan::ScanProgress};
    let root = tempfile::tempdir()?;
    let first = root.path().join("original");
    fs::write(&first, b"content")?;
    fs::hard_link(first, root.path().join("alias"))?;
    let capacity = IngestCapacity::configured(Some(2));
    let held = [capacity.hash().await?, capacity.hash().await?];
    let db = OwnDb::connect_in_memory().await?;
    let scan = DirectoryScan::using(FileStore::new(db), capacity);
    let roots = [root.path().display().to_string()];
    let (progress, mut events) = mpsc::channel(8);
    let (tx, _rx) = mpsc::channel(1);
    let observe = async {
        let mut held = Some(held);
        loop {
            if let ScanProgress::Registering { activity: a, .. } =
                events.recv().await.context("lost progress")?
            {
                if a.active == 2 && a.capacity_waiters == 1 {
                    assert!(a.oldest_job.is_some());
                    drop(held.take());
                }
                if a.registration_complete {
                    assert!(held.is_none());
                    assert_eq!((a.active, a.capacity_waiters, a.oldest_job), (0, 0, None));
                    break;
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let (result, ()) = timeout(Duration::from_secs(10), async {
        tokio::try_join!(scan.run(&roots, false, &progress, Some(tx), false), observe)
    })
    .await??;
    assert_eq!(result.files_registered, 2);
    Ok(())
}

#[tokio::test]
async fn additions_keep_registering_while_catalog_holds_first_edit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let count = PAGE * 3;
    let db = OwnDb::connect_in_memory().await?;
    let store = FileStore::new(db.clone());
    for i in 0..count {
        let path = dir.path().join(i.to_string());
        if i % 2 == 0 {
            fs::write(&path, b"old")?;
            store.register_file(&path).await?;
        }
        fs::write(path, i.to_le_bytes())?;
    }
    let scan = DirectoryScan::new(store.clone());
    let paths = [dir.path().display().to_string()];
    let (progress, mut events) = mpsc::channel(16);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let slot = tx
        .clone()
        .reserve_owned()
        .await
        .map_err(|_| anyhow::anyhow!("closed catalog"))?;
    let catalog = async {
        use crate::storage::scan::ScanProgress;
        use btdefrag_web_types::EditStep;
        loop {
            if let ScanProgress::Registering { activity, .. } =
                events.recv().await.context("no delivery sample")?
                && activity.edits == Some(EditStep::Sending)
            {
                break;
            }
        }
        drop(slot);
        loop {
            if let ScanProgress::Registering { activity, .. } =
                events.recv().await.context("no queued sample")?
                && activity.edits == Some(EditStep::Queued)
            {
                break;
            }
        }
        let batch = rx.recv().await.context("no registration batch")?;
        batch.applying();
        loop {
            let (found, pending, ready): (i64,i64,i64) = sqlx::query_as(
                "SELECT (SELECT count(*) FROM scan_observations), (SELECT count(*) FROM scan_frontier WHERE complete=0),
                (SELECT count(*) FROM scan_ready JOIN scan_inputs USING(path) WHERE sha256 IS NOT NULL)"
            ).fetch_one(&db.pool).await?;
            if pending == 0
                && ready == count as i64 / 2
                && db.count_managed_files().await? == count as u64 / 2 + 1
            {
                assert_eq!(found, count as i64);
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM file_locations")
                .fetch_one(&db.pool)
                .await?,
            count as i64
        );
        // Additions settled out of order. Only the held edit lane counts
        // toward registration, and no in-flight file remains in preparation.
        loop {
            let event = events
                .recv()
                .await
                .context("no blocked registration sample")?;
            if let crate::storage::scan::ScanProgress::Registering { activity, .. } = event
                && activity.preparation_complete
                && activity.edits == Some(EditStep::Applying)
                && activity.pending_registration == count as u64 / 2
            {
                assert_eq!(activity.preparation_bytes, 0);
                assert_eq!(
                    activity.registration_bytes,
                    (count / 2 * size_of::<usize>()) as u64
                );
                let id = activity.run_id.unwrap();
                let lease = activity.lease.unwrap();
                assert!(db.oldest_receipt_ms(id, lease).await?.is_some());
                assert_eq!(db.oldest_receipt_ms(id, lease + 1).await?, None);
                break;
            }
        }
        let mut next = Some(batch);
        while let Some(batch) = next {
            let paths = store.edit_paths(&batch.files).await?;
            let result = store
                .commit_edits(batch.files, &paths)
                .await
                .map(|(rows, _)| rows);
            let _ = batch.reply.send(result);
            next = rx.recv().await;
        }
        Ok::<_, anyhow::Error>(())
    };
    let (result, ()) = timeout(Duration::from_secs(15), async {
        tokio::try_join!(scan.run(&paths, false, &progress, Some(tx), false), catalog)
    })
    .await??;
    assert_eq!(result.files_registered, count as u64, "{:?}", result.errors);
    assert_eq!(result.files_found, count as u64);
    assert!(result.file_paths.is_empty());
    drop(progress);
    let mut drained = false;
    while let Some(sample) = events.recv().await {
        if let crate::storage::scan::ScanProgress::Registering { activity, .. } = sample
            && activity.registration_complete
        {
            assert_eq!(
                (
                    activity.registration_bytes,
                    activity.preparation_bytes,
                    activity.pending_registration
                ),
                (0, 0, 0)
            );
            assert_eq!(
                db.oldest_receipt_ms(activity.run_id.unwrap(), activity.lease.unwrap())
                    .await?,
                None
            );
            assert_eq!((activity.additions, activity.edits), (None, None));
            drained = true;
        }
    }
    assert!(drained);
    Ok(())
}
