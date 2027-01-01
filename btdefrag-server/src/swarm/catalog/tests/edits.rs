use super::*;
use crate::storage::scan::ScanBatch;
use std::{fs, path::Path};

/// Drive the same two receipt lanes as Command::Scan, without final matching
/// repairing any broken intermediate state before the assertions.
async fn register_edit(catalog: &mut SeedCatalog, path: &Path) -> Result<ScanResult> {
    register_roots(catalog, &[path.display().to_string()]).await
}

async fn register_roots(catalog: &mut SeedCatalog, roots: &[String]) -> Result<ScanResult> {
    register_with_mode(catalog, roots, false).await
}

pub(super) async fn register_with_mode(
    catalog: &mut SeedCatalog,
    roots: &[String],
    fast: bool,
) -> Result<ScanResult> {
    let scan = catalog.directory_scan().with_fast_matching(fast);
    let (progress, _) = mpsc::channel(1);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let (result, ()) = tokio::join!(scan.run(roots, false, &progress, Some(tx), false), async {
        while let Some(batch) = rx.recv().await {
            let _ = batch
                .reply
                .send(catalog.commit_scan_batch(batch.files).await);
        }
    });
    result
}

async fn seed(catalog: &mut SeedCatalog, path: &Path, data: &[u8]) -> Result<[u8; 20]> {
    fs::write(path, data)?;
    catalog.register_file(path).await?;
    seed_view(catalog, path, data, b"original").await
}

async fn seed_view(
    catalog: &mut SeedCatalog,
    path: &Path,
    data: &[u8],
    name: &[u8],
) -> Result<[u8; 20]> {
    use serde_bencode::value::Value::{Bytes, Dict, Int};
    let info = Dict(
        [
            (b"name".to_vec(), Bytes(name.to_vec())),
            (b"piece length".to_vec(), Int(16384)),
            (b"length".to_vec(), Int(data.len() as i64)),
            (b"pieces".to_vec(), Bytes(sha1_hash(data).to_vec())),
        ]
        .into(),
    );
    let torrent = path.with_extension("torrent");
    fs::write(
        &torrent,
        serde_bencode::to_bytes(&Dict([(b"info".to_vec(), info)].into()))?,
    )?;
    let (tx, _rx) = mpsc::channel(16);
    let added = catalog
        .add_torrent(&torrent.to_string_lossy(), None, tx)
        .await?;
    assert_eq!(added.pieces_have, 1);
    Ok(hex::decode(added.info_hash)?.try_into().unwrap())
}

#[tokio::test]
async fn early_ranges_skip_shared_edges_and_refresh_the_live_neighbor() -> Result<()> {
    use super::super::scan_match::Reconciliation;
    const P: usize = 16384;
    let mut catalog = test_catalog().await;
    let tmp = TempDir::new()?;
    let mut raw = b"d4:infod5:filesl".to_vec();
    for (i, size) in [P, 7, P - 7, P, 37].into_iter().enumerate() {
        raw.extend(format!("d6:lengthi{size}e4:pathl1:{i}ee").as_bytes());
    }
    raw.extend(b"e4:name1:x12:piece lengthi16384e6:pieces80:");
    for i in 0..4u8 {
        raw.extend(sha1_hash(&vec![i + 1; if i == 3 { 37 } else { P }]));
    }
    raw.extend(b"ee");
    let meta = Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    catalog.register_metainfo(meta, None, None, None).await?;
    let first = tmp.path().join("first");
    fs::create_dir(&first)?;
    fs::write(first.join("renamed"), vec![1; P])?;
    fs::write(first.join("edge"), [2; 7])?;
    fs::write(first.join("short"), [4; 37])?;
    let second = tmp.path().join("second");
    fs::create_dir(&second)?;
    fs::write(second.join("later"), vec![3; P])?;

    for (dir, expected) in [(&first, vec![0, 3]), (&second, vec![0, 2, 3])] {
        let result = register_edit(&mut catalog, dir).await?;
        let run = result.pending.as_ref().unwrap();
        let page = run.match_page().await?.unwrap();
        let mut pass = Reconciliation::early(run.clone(), page.files.clone()).await?;
        let mut evidence = catalog
            .prepare_scan_search(&mut pass)
            .await?
            .unwrap()
            .evaluate()
            .await?;
        if dir == &second {
            // The old tail changed after the worker completed. Neither
            // the newly matched path nor its credit may escape on failure.
            fs::write(first.join("short"), [5; 37])?;
            assert!(evidence.confirm_topic().await.is_err());
            assert_eq!(catalog.db.get_have_piece_indices(&topic).await?, vec![0, 3]);
            assert!(run.match_page().await?.is_some());
            assert!(!catalog.active_swarms[&topic].current_view().serves(2));
            fs::write(first.join("short"), [4; 37])?;
            pass = Reconciliation::early(run.clone(), page.files.clone()).await?;
            evidence = catalog
                .prepare_scan_search(&mut pass)
                .await?
                .unwrap()
                .evaluate()
                .await?;
        }
        let (published, evidence) = catalog
            .publish_early(&mut pass, evidence.confirm_topic().await?)
            .await?;
        assert!(published);
        assert!(!evidence.has_winners());
        assert_eq!(catalog.db.get_have_piece_indices(&topic).await?, expected);
        let view = catalog.active_swarms[&topic].current_view();
        assert!(view.reads(0, &vec![1; P]).await);
        assert!(!view.serves(1));
        assert_eq!(view.reads(2, &vec![3; P]).await, dir == &second);
        assert!(view.reads(3, &[4; 37]).await);
        page.acknowledge().await?;
        result.reconciled().await?;
    }
    // Withdrawal of one independent range leaves both other offers intact.
    catalog
        .unregister(crate::swarm::commands::FileRef::Path(
            first.join("renamed").canonicalize()?,
        ))
        .await?;
    let view = catalog.active_swarms[&topic].current_view();
    assert!(!view.serves(0) && !view.serves(1));
    assert!(view.reads(2, &vec![3; P]).await);
    assert!(view.reads(3, &[4; 37]).await);
    Ok(())
}

#[tokio::test]
async fn staging_masks_all_edit_pages_before_catalog_poll_and_through_restart() -> Result<()> {
    use tokio::time::{Duration, timeout};
    let dir = TempDir::new()?;
    let database = dir.path().join("catalog.db");
    let open = |db| {
        SeedCatalog::new(
            db,
            SwarmRoutes::default(),
            [5; 20],
            None,
            Arc::new(TrackerClient::new()),
        )
    };
    let mut catalog = open(OwnDb::connect(&database).await?);
    let original = dir.path().join("original");
    let hash = seed(&mut catalog, &original, b"original content").await?;
    let edits = dir.path().join("edits");
    fs::create_dir(&edits)?;
    let alias = edits.join("alias");
    fs::hard_link(&original, &alias)?;
    catalog.register_file(&alias).await?;
    let live = catalog.active_swarms[&hash].subscribe();
    let stale = live.borrow().clone();
    assert!(stale.serves(0));
    fs::write(&alias, b"edited hardlink bytes")?;
    for i in 0..70 {
        let file = edits.join(i.to_string());
        fs::write(&file, b"previous")?;
        catalog.register_file(&file).await?;
        fs::write(file, b"changed")?;
    }
    let scan = catalog.directory_scan();
    let (progress, mut events) = mpsc::channel(16);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let work = tokio::spawn(async move {
        scan.run(
            &[edits.display().to_string()],
            false,
            &progress,
            Some(tx),
            false,
        )
        .await
    });
    // Do not poll the edit channel at all until every page is durably staged.
    timeout(Duration::from_secs(10), async {
        while let Some(event) = events.recv().await {
            if let ScanProgress::Registering {
                found: 71,
                rates,
                activity,
                ..
            } = event
                && rates.remaining == 0
                && activity.preparation_complete
                && activity.pending_edits
                && activity.pending_registration == 71
                && !activity.registration_complete
                && activity.discovery_complete
                && !live.borrow().serves(0)
            {
                return;
            }
        }
        panic!("scan ended before the blocked edit was fenced");
    })
    .await?;
    assert_eq!(catalog.db.count_have_pieces(&hash).await?.0, 1);
    // Even publication of a pre-scan snapshot cannot reopen this path.
    catalog.active_swarms[&hash].publish(stale).await;
    assert!(!live.borrow().serves(0));
    let first = rx.recv().await.unwrap();
    drop(first.reply);
    assert!(work.await?.is_err());
    catalog.stop_torrent(&hash).await?;
    drop(catalog);

    let mut resumed = open(OwnDb::connect(&database).await?);
    resumed.start_torrent(&hash).await?;
    assert!(!resumed.active_swarms[&hash].current_view().serves(0));
    let result = register_edit(&mut resumed, &dir.path().join("edits")).await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(resumed.db.count_have_pieces(&hash).await?.0, 0);
    assert!(!resumed.active_swarms.contains_key(&hash));
    Ok(())
}

#[tokio::test]
async fn rollback_remains_fenced_until_original_bytes_are_reverified() -> Result<()> {
    let dir = TempDir::new()?;
    let mut catalog = test_catalog().await;
    let original = dir.path().join("original");
    let data = b"original bytes";
    let hash = seed(&mut catalog, &original, data).await?;
    let live = catalog.active_swarms[&hash].subscribe();
    let old = live.borrow().clone();
    fs::write(&original, b"changed, untrusted bytes")?;
    catalog
        .db
        .execute_raw(
            "CREATE TRIGGER deny_edit BEFORE UPDATE OF have ON torrent_pieces
        WHEN NEW.have=0 BEGIN SELECT RAISE(ABORT,'invalidation fault'); END",
        )
        .await?;
    assert!(register_edit(&mut catalog, &original).await.is_err());
    catalog.db.execute_raw("DROP TRIGGER deny_edit").await?;
    catalog.active_swarms[&hash].publish(old).await;
    assert!(!live.borrow().serves(0));
    let pending = catalog
        .db
        .discovery(&[original.display().to_string()], false)
        .await?;
    assert!(
        pending.finish().await.is_err(),
        "released an unresolved guard"
    );
    fs::write(&original, data)?;
    let result = register_edit(&mut catalog, &original).await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert!(
        catalog.active_swarms[&hash]
            .current_view()
            .reads(0, data)
            .await
    );
    result.reconciled().await?;
    Ok(())
}

#[tokio::test]
async fn unseen_hardlink_edit_survives_rollback_detach_and_overlapping_root_recovery() -> Result<()>
{
    use crate::swarm::command_loop::SeedingLoop;
    use crate::web::ScanTracker;
    use sha2::{Digest, Sha256};
    let tmp = TempDir::new()?;
    let base = tmp.path().canonicalize()?;
    let db_path = base.join("catalog.db");
    let open = |db| {
        SeedCatalog::new(
            db,
            SwarmRoutes::default(),
            [5; 20],
            None,
            Arc::new(TrackerClient::new()),
        )
    };
    let mut catalog = open(OwnDb::connect(&db_path).await?);
    let original = base.join("original");
    let topic = seed(&mut catalog, &original, b"old bytes").await?;
    let live = catalog.active_swarms[&topic].subscribe();
    let replaced = base.join("replaced");
    fs::hard_link(&original, &replaced)?;
    catalog.register_file(&replaced).await?;
    // Database still lists this path under the old inode. It must not
    // inherit the new digest just because it was once a sibling.
    fs::remove_file(&replaced)?;
    fs::write(&replaced, b"independent")?;
    let root = base.join("scan");
    let nested = root.join("nested");
    fs::create_dir_all(&nested)?;
    let removed = root.join("removed");
    fs::write(&removed, b"remove me")?;
    catalog.register_file(&removed).await?;
    let alias = nested.join("new-link");
    fs::hard_link(&original, &alias)?;
    let changed = b"changed via untracked link";
    fs::write(&alias, changed)?;
    let roots = [root.display().to_string(), nested.display().to_string()];
    catalog.db.execute_raw("CREATE TRIGGER fail_alias BEFORE UPDATE OF have ON torrent_pieces WHEN NEW.have=0 BEGIN SELECT RAISE(ABORT,'alias rollback'); END").await?;
    let failed = register_roots(&mut catalog, &roots).await;
    assert!(
        !live.borrow().serves(0),
        "staged edit still offered by original path"
    );
    assert!(
        format!("{:#}", failed.err().expect("edit must cross invalidation"))
            .contains("alias rollback")
    );
    assert_eq!(catalog.db.count_have_pieces(&topic).await?, (1, 1));
    assert!(
        catalog
            .db
            .find_by_sha256(&Sha256::digest(changed))
            .await?
            .is_none()
    );
    catalog.db.execute_raw("DROP TRIGGER fail_alias").await?;
    let removed = removed.display().to_string();
    catalog.detach_all(std::slice::from_ref(&removed)).await?;
    catalog.stop_torrent(&topic).await?;
    drop(catalog);
    let db = OwnDb::connect(&db_path).await?;
    let mut catalog = open(db.clone());
    catalog.start_torrent(&topic).await?;
    assert!(!catalog.active_swarms[&topic].current_view().serves(0));
    let (tx, rx) = mpsc::channel(4);
    let (events, _) = tokio::sync::broadcast::channel(8);
    let tracker = ScanTracker::default();
    let actor = SeedingLoop::new(catalog, rx, events)
        .with_scan_recovery(&db, tracker.clone())
        .await?;
    drop(tx);
    tokio::time::timeout(std::time::Duration::from_secs(10), actor.run()).await?;
    let status = tracker.snapshot().unwrap();
    assert!(status.error.is_none(), "{status:?}");
    assert_eq!(status.files_found, 2);
    assert_eq!(status.rates.unwrap().bytes_hashed, 0);
    assert!(db.interrupted_scans().await?.is_empty());
    assert!(db.find_file_paths_matching(&[removed]).await?.is_empty());
    let managed = db.find_by_sha256(&Sha256::digest(changed)).await?.unwrap();
    let mut paths = db.file_location_paths_for_id(managed.id).await?;
    paths.sort();
    assert_eq!(
        paths,
        [original.display().to_string(), alias.display().to_string()]
    );
    assert_eq!(db.count_have_pieces(&topic).await?, (0, 1));
    assert!(
        db.get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
            .await?
            .files[0]
            .disk_path
            .as_os_str()
            .is_empty()
    );
    Ok(())
}

async fn recover_registration(
    catalog: SeedCatalog,
    db: &OwnDb,
) -> Result<btdefrag_web_types::ScanStatusSummary> {
    let (tx, rx) = mpsc::channel(4);
    let tracker = crate::web::ScanTracker::default();
    let actor = crate::swarm::command_loop::SeedingLoop::new(
        catalog,
        rx,
        tokio::sync::broadcast::channel(8).0,
    )
    .with_scan_recovery(db, tracker.clone())
    .await?;
    drop(tx);
    tokio::time::timeout(std::time::Duration::from_secs(10), actor.run()).await?;
    let status = tracker.snapshot().unwrap();

    Ok(status)
}

#[tokio::test]
async fn retained_edit_rejects_pause_takeover_and_duplicate_delivery() -> Result<()> {
    use crate::db::own::discovery::Discovery;
    use crate::storage::file_store::{FileStore, PreparedFile};
    use futures::TryStreamExt;
    async fn prepare(run: &Discovery, store: &FileStore) -> Result<PreparedFile> {
        let mut rows = run.start().1.try_collect::<Vec<_>>().await?;
        assert_eq!(rows.len(), 1);
        let (path, _, row) = rows.pop().unwrap();
        store.prepare_observed(&path, None, row).await
    }
    let tmp = TempDir::new()?;
    let path = tmp.path().canonicalize()?.join("original");
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    let store = catalog.file_store.clone();
    let data = b"verified bytes";
    let topic = seed(&mut catalog, &path, data).await?;
    let live = catalog.active_swarms[&topic].subscribe();
    let before = live.borrow().clone();
    fs::write(&path, b"pending replacement")?;
    let run = db.discovery(&[path.display().to_string()], false).await?;
    let file = prepare(&run, &store).await?;
    let range = store.stage(std::slice::from_ref(&file)).await?;
    let delayed = prepare(&run, &store).await?;
    let id = db.interrupted_scans().await?.remove(0).run_id();
    assert!(run.pause(id, run.lease()).await?);
    assert!(db.interrupted_scans().await?.is_empty());
    let paused = db.unfinished_scans(None, None).await?.runs.remove(0);
    let blocked = db.cancel_scan(id, paused.lease).await.unwrap_err();
    assert!(blocked.is::<crate::db::own::discovery::CancellationBlocked>());
    let mut current = None;
    for page in [file, delayed] {
        // The receipt still matches the old claim. Only the lease
        // distinguishes the stale delivery from authorized work.
        assert_eq!(run.receipts(range.clone()).await?.len(), 1);
        let error = catalog
            .commit_scan_batch(vec![page])
            .await
            .err()
            .expect("retired lease accepted");
        assert!(error.to_string().contains("superseded"), "{error:#}");
        assert_eq!(run.receipts(range.clone()).await?.len(), 1);
        catalog.active_swarms[&topic].publish(before.clone()).await;
        assert!(!live.borrow().serves(0));
        assert_eq!(db.count_have_pieces(&topic).await?, (1, 1));
        if current.is_none() {
            let saved = db.unfinished_scans(None, None).await?.runs.remove(0);
            current = Some(
                db.saved_scan(id, saved.lease)
                    .await?
                    .unwrap()
                    .reopen()
                    .await?,
            );
        }
    }
    // Restore and publish once under the new lease. A duplicate page
    // has a valid lease and generation but no remaining receipt.
    let current = current.unwrap();
    fs::write(&path, data)?;
    let restored = prepare(&current, &store).await?;
    let range = store.stage(std::slice::from_ref(&restored)).await?;
    let duplicate = prepare(&current, &store).await?;
    catalog
        .commit_scan_batch(vec![restored])
        .await?
        .pop()
        .unwrap()?;
    assert!(current.receipts(range).await?.is_empty());
    assert!(live.borrow().serves(0));
    let error = catalog
        .commit_scan_batch(vec![duplicate])
        .await
        .err()
        .expect("duplicate edit accepted");
    assert!(
        error.to_string().contains("missing edit receipt"),
        "{error:#}"
    );
    assert!(live.borrow().serves(0));
    current.finish().await?;
    Ok(())
}

#[tokio::test]
async fn stale_edit_after_overlapping_recovery_cannot_withdraw_resumed_file() -> Result<()> {
    use futures::TryStreamExt;
    use sha2::{Digest, Sha256};
    for subtree in [false, true] {
        let tmp = TempDir::new()?;
        let base = tmp.path().canonicalize()?;
        let database = base.join("catalog.db");
        let open = |db| {
            SeedCatalog::new(
                db,
                SwarmRoutes::default(),
                [5; 20],
                None,
                Arc::new(TrackerClient::new()),
            )
        };
        let mut catalog = open(OwnDb::connect(&database).await?);
        let original = base.join("original");
        let topic = seed(&mut catalog, &original, b"original bytes").await?;
        let root = base.join("scan");
        let nested = root.join("nested");
        fs::create_dir_all(&nested)?;
        let roots = [root.display().to_string(), nested.display().to_string()];
        let alias = nested.join("alias");
        fs::hard_link(&original, &alias)?;
        let changed = b"interrupted edit";
        fs::write(&alias, changed)?;
        let healthy = root.join("healthy");
        fs::write(&healthy, b"unrelated addition")?;
        let run = catalog.db.discovery(&roots, false).await?;
        let rows = run.start().1.try_collect::<Vec<_>>().await?;
        assert_eq!(rows.len(), 2);
        let mut late = Vec::new();
        for (path, _, observation) in rows {
            if path == alias {
                late.push(
                    catalog
                        .file_store
                        .prepare_observed(&path, None, observation)
                        .await?,
                );
            }
        }
        assert_eq!(late.len(), 1);
        catalog.file_store.stage(&late).await?;
        assert!(!catalog.active_swarms[&topic].current_view().serves(0));
        let selected = original.display().to_string();
        catalog.stop_file(&selected).await?;
        let removed = if subtree { &nested } else { &alias };
        catalog.detach_all(&[removed.display().to_string()]).await?;
        fs::write(&original, b"original bytes")?;
        drop(run);
        drop(catalog);
        let db = OwnDb::connect(&database).await?;
        let status = recover_registration(open(db.clone()), &db).await?;
        assert_eq!(status.phase, "done", "{status:?}");
        assert!(db.interrupted_scans().await?.is_empty());
        assert!(db.is_torrent_file_paused(&topic, 0).await?);
        assert_eq!(db.count_have_pieces(&topic).await?, (0, 1));
        assert_eq!(
            db.find_file_paths_matching(&[healthy.display().to_string()])
                .await?
                .len(),
            1
        );
        let mut catalog = open(db.clone());
        catalog.resume_file(&selected).await?;
        let live = catalog.active_swarms[&topic].subscribe();
        assert!(live.borrow().serves(0));
        // Deliver the saved page to the new owner after the old lease
        // and its receipt are gone. No stale side effects, even in memory.
        assert!(catalog.commit_scan_batch(late).await.is_err());
        assert!(
            live.borrow().serves(0),
            "stale batch masked resumed sharing"
        );
        assert_eq!(db.count_have_pieces(&topic).await?, (1, 1));
        assert!(
            db.find_file_paths_matching(&[alias.display().to_string()])
                .await?
                .is_empty()
        );
        assert!(db.find_by_sha256(&Sha256::digest(changed)).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn pending_stamp_belongs_to_receipt_not_replayed_input() -> Result<()> {
    use futures::TryStreamExt;
    let tmp = TempDir::new()?;
    let base = tmp.path().canonicalize()?;
    let mut catalog = test_catalog().await;
    let original = base.join("original");
    let topic = seed(&mut catalog, &original, b"old bytes").await?;
    let alias = base.join("alias");
    fs::hard_link(&original, &alias)?;
    let roots = [alias.display().to_string()];
    let run = catalog.db.discovery(&roots, false).await?;
    let (_, _, row) = run.start().1.try_collect::<Vec<_>>().await?.pop().unwrap();
    let file = catalog
        .file_store
        .prepare_observed(&alias, None, row)
        .await?;
    catalog.file_store.stage(&[file]).await?;
    let swarm = &catalog.active_swarms[&topic];
    let good = swarm.current_view();
    swarm.publish(good.clone()).await;
    assert!(swarm.current_view().serves(0), "unchanged pending addition");
    // Replay validates the new stamp before it stages a replacement
    // receipt. A refresh in that gap must still see the old evidence.
    fs::write(&alias, b"changed during interruption")?;
    let run = catalog
        .db
        .interrupted_scans()
        .await?
        .remove(0)
        .reopen()
        .await?;
    let (_, _, row) = run.start().1.try_collect::<Vec<_>>().await?.pop().unwrap();
    let _file = catalog
        .file_store
        .prepare_observed(&alias, None, row)
        .await?;
    swarm.publish(good).await;
    assert!(
        !swarm.current_view().serves(0),
        "new input authorized old credit"
    );
    Ok(())
}

#[tokio::test]
async fn rollback_of_late_withdrawal_blocks_live_refresh_and_restart() -> Result<()> {
    enum Replay {
        Same,
        Replaced,
        Removed,
    }
    for replay in [Replay::Same, Replay::Replaced, Replay::Removed] {
        let tmp = TempDir::new()?;
        let base = tmp.path().canonicalize()?;
        let database = base.join("catalog.db");
        let open = |db| {
            SeedCatalog::new(
                db,
                SwarmRoutes::default(),
                [5; 20],
                None,
                Arc::new(TrackerClient::new()),
            )
        };
        let mut catalog = open(OwnDb::connect(&database).await?);
        let original = base.join("original");
        let topic = seed(&mut catalog, &original, b"old bytes").await?;
        let root = base.join("scan");
        fs::create_dir(&root)?;
        let alias = root.join("alias");
        fs::hard_link(&original, &alias)?;
        let stale = catalog.active_swarms[&topic].current_view();
        let live = catalog.active_swarms[&topic].subscribe();
        let path = alias.clone();
        catalog.file_store = catalog.file_store.clone().with_report(move |sample| {
            if sample.stage == "staging" {
                fs::write(&path, b"new longer bytes").unwrap();
            }
        });
        catalog.db.execute_raw("CREATE TRIGGER fail_late BEFORE INSERT ON scan_withdrawals BEGIN SELECT RAISE(ABORT,'late guard fault'); END").await?;
        let failure = register_roots(&mut catalog, &[root.display().to_string()])
            .await
            .err()
            .expect("guard insertion must fail");
        assert!(
            format!("{failure:#}").contains("late guard fault"),
            "{failure:#}"
        );
        assert_eq!(catalog.db.count_have_pieces(&topic).await?, (1, 1));
        assert!(
            !live.borrow().serves(0),
            "rolled back guard left stale alias live"
        );
        catalog.active_swarms[&topic].publish(stale).await;
        assert!(!live.borrow().serves(0), "refresh undid the withdrawal");
        catalog.stop_torrent(&topic).await?;
        drop(catalog);
        let db = OwnDb::connect(&database).await?;
        let mut catalog = open(db.clone());
        catalog.start_torrent(&topic).await?;
        assert!(
            !catalog.active_swarms[&topic].current_view().serves(0),
            "reopened stale alias"
        );
        db.execute_raw("DROP TRIGGER fail_late").await?;
        match replay {
            Replay::Same => {}
            Replay::Removed => {
                catalog.detach_all(&[root.display().to_string()]).await?;
                fs::remove_dir_all(&root)?;
            }
            Replay::Replaced => {
                fs::remove_file(&alias)?;
                fs::write(&alias, b"unrelated replacement")?;
            }
        }
        let status = recover_registration(catalog, &db).await?;
        assert_eq!(status.phase, "done", "{status:?}");
        assert!(db.interrupted_scans().await?.is_empty());
        assert_eq!(
            db.count_have_pieces(&topic).await?,
            (0, 1),
            "old sibling kept stale credit"
        );
        assert_eq!(
            db.find_file_paths_matching(&[alias.display().to_string()])
                .await?
                .is_empty(),
            matches!(replay, Replay::Removed)
        );
    }
    Ok(())
}

#[tokio::test]
async fn interrupted_late_edit_survives_root_replacement_and_detach_until_sibling_returns()
-> Result<()> {
    use btdefrag_web_types::ScanRootIssue;
    let tmp = TempDir::new()?;
    let base = tmp.path().canonicalize()?;
    let database = base.join("catalog.db");
    let open = |db| {
        SeedCatalog::new(
            db,
            SwarmRoutes::default(),
            [5; 20],
            None,
            Arc::new(TrackerClient::new()),
        )
    };
    let original = base.join("original");
    let alias = base.join("alias");
    let mut catalog = open(OwnDb::connect(&database).await?);
    let topic = seed(&mut catalog, &original, b"old bytes").await?;
    fs::hard_link(&original, &alias)?;
    let path = alias.clone();
    catalog.file_store = catalog.file_store.clone().with_report(move |sample| {
        if sample.stage == "staging" {
            fs::write(&path, b"new longer bytes").unwrap();
        }
    });
    let result = register_edit(&mut catalog, &alias).await?;
    assert_eq!(result.retry_registration, 1);
    assert!(!catalog.active_swarms[&topic].current_view().serves(0));
    // Lose all attempt-local state before the catalog sees the rejection.
    drop(result);
    catalog.stop_torrent(&topic).await?;
    drop(catalog);

    fs::remove_file(&alias)?;
    fs::write(&alias, b"unrelated replacement")?;
    let db = OwnDb::connect(&database).await?;
    let status = recover_registration(open(db.clone()), &db).await?;
    assert_eq!(status.phase, "error", "{status:?}");
    let saved = db.unfinished_scans(None, None).await?.runs.remove(0);
    assert_eq!(saved.recovery_issue, Some(ScanRootIssue::Changed));
    assert!(saved.registration_pending);
    let layout = db
        .get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
        .await?;
    let name = original.display().to_string();
    assert!(db.pending_withdrawals(&layout).await?.contains(&name));
    let removed = [alias.display().to_string()];
    let mut catalog = open(db.clone());
    catalog.detach_all(&removed).await?;
    drop(catalog);
    drop(db);

    let offline = base.join("offline");
    fs::rename(&original, &offline)?;
    let db = OwnDb::connect(&database).await?;
    let status = recover_registration(open(db.clone()), &db).await?;
    assert_eq!(status.phase, "error", "{status:?}");
    assert!(db.pending_withdrawals(&layout).await?.contains(&name));
    assert_eq!(db.count_have_pieces(&topic).await?, (1, 1));
    let pending = db.unfinished_scans(None, None).await?.runs.remove(0);
    assert!(pending.registration_pending && pending.id == saved.id && pending.lease > saved.lease);
    drop(db);

    fs::rename(&offline, &original)?;
    let db = OwnDb::connect(&database).await?;
    let status = recover_registration(open(db.clone()), &db).await?;
    assert_eq!(status.phase, "done", "{status:?}");
    assert_eq!(status.files_found, 0);
    assert!(db.find_file_paths_matching(&removed).await?.is_empty());
    assert!(db.unfinished_scans(None, None).await?.runs.is_empty());
    assert!(db.pending_withdrawals(&layout).await?.is_empty());
    assert_eq!(db.count_have_pieces(&topic).await?, (0, 1));
    Ok(())
}

#[tokio::test]
async fn replacement_after_staging_keeps_only_current_work_for_replay() -> Result<()> {
    use sha2::{Digest, Sha256};
    for seeded in [false, true] {
        let tmp = TempDir::new()?;
        let base = tmp.path().canonicalize()?;
        let database = base.join("catalog.db");
        let open = |db| {
            SeedCatalog::new(
                db,
                SwarmRoutes::default(),
                [5; 20],
                None,
                Arc::new(TrackerClient::new()),
            )
        };
        let mut catalog = open(OwnDb::connect(&database).await?);
        let original = base.join("original");
        let root = base.join("scan");
        fs::create_dir(&root)?;
        let link = root.join("late");
        let topic = if seeded {
            let topic = seed(&mut catalog, &original, b"old bytes").await?;
            fs::hard_link(&original, &link)?;
            Some(topic)
        } else {
            fs::write(&link, b"old bytes")?;
            None
        };
        let changed = b"changed after preparation";
        let path = link.clone();
        let once = std::sync::Once::new();
        catalog.file_store = catalog.file_store.clone().with_report(move |sample| {
            if sample.stage == "staging" {
                once.call_once(|| fs::write(&path, changed).unwrap());
            }
        });
        let roots = [link.display().to_string()];
        let result = register_roots(&mut catalog, &roots).await?;
        assert!(
            result
                .errors
                .iter()
                .any(|e| e.contains("changed before registration")),
            "{:?}",
            result.errors
        );
        if let Some(topic) = topic {
            assert!(
                !catalog.active_swarms[&topic].current_view().serves(0),
                "late edit still live"
            );
            catalog.stop_torrent(&topic).await?;
        }
        assert!(result.reconciled().await.is_err(), "retired rejected work");
        assert!(
            catalog
                .db
                .find_file_paths_matching(&roots)
                .await?
                .is_empty()
        );
        drop(catalog);
        let db = OwnDb::connect(&database).await?;
        let mut catalog = open(db.clone());
        if let Some(topic) = topic {
            catalog.start_torrent(&topic).await?;
            assert!(!catalog.active_swarms[&topic].current_view().serves(0));
        }
        let status = recover_registration(catalog, &db).await?;
        assert_eq!(status.phase, "done", "{status:?}");
        assert_eq!(status.rates.unwrap().bytes_hashed, changed.len() as u64);
        let file = db.find_by_sha256(&Sha256::digest(changed)).await?.unwrap();
        assert!(
            db.file_location_paths_for_id(file.id)
                .await?
                .contains(&link.display().to_string())
        );
        assert!(db.interrupted_scans().await?.is_empty());
        if let Some(topic) = topic {
            assert_eq!(db.count_have_pieces(&topic).await?, (0, 1));
        }
    }
    Ok(())
}

#[tokio::test]
async fn removed_only_replay_name_settles_siblings_after_restart() -> Result<()> {
    use crate::swarm::command_loop::SeedingLoop;
    use crate::web::ScanTracker;
    for restored in [false, true] {
        let tmp = TempDir::new()?;
        let base = tmp.path().canonicalize()?;
        let database = base.join("catalog.db");
        let open = |db| {
            SeedCatalog::new(
                db,
                SwarmRoutes::default(),
                [5; 20],
                None,
                Arc::new(TrackerClient::new()),
            )
        };
        let mut catalog = open(OwnDb::connect(&database).await?);
        let original = base.join("original");
        let topic = seed(&mut catalog, &original, b"old bytes").await?;
        let root = base.join("scan");
        fs::create_dir(&root)?;
        let alias = root.join("only");
        fs::hard_link(&original, &alias)?;
        fs::write(&alias, b"new bytes")?;
        let roots = [root.display().to_string()];
        catalog.db.execute_raw("CREATE TRIGGER rollback_removed BEFORE UPDATE OF have ON torrent_pieces WHEN NEW.have=0 BEGIN SELECT RAISE(ABORT,'keep withdrawal'); END").await?;
        let failed = register_roots(&mut catalog, &roots)
            .await
            .err()
            .expect("edit fault");
        assert!(format!("{failed:#}").contains("keep withdrawal"));
        assert!(!catalog.active_swarms[&topic].current_view().serves(0));
        let removed = if restored { &root } else { &alias }.display().to_string();
        catalog.detach_all(&[removed]).await?;
        if restored {
            fs::write(&original, b"old bytes")?;
            // The original mount need not return to settle a fully
            // removed root. Never traverse a replacement to do so.
            fs::rename(&root, base.join("removed-root"))?;
        } else {
            let stale = register_roots(&mut catalog, &roots).await?;
            let current = register_roots(&mut catalog, &roots).await?;
            let stale = catalog
                .begin_reconciliation(stale, &mpsc::channel(1).0)
                .await
                .err()
                .expect("superseded lease");
            assert!(
                format!("{stale:#}").contains("scan lease superseded"),
                "{stale:#}"
            );
            let hidden = base.join("offline");
            fs::rename(&original, &hidden)?;
            let missing = catalog
                .begin_reconciliation(current, &mpsc::channel(1).0)
                .await
                .err()
                .expect("unavailable sibling");
            assert!(
                format!("{missing:#}").contains("verify remaining copy"),
                "{missing:#}"
            );
            fs::rename(&hidden, &original)?;
            // The receipt is excluded, not replayable. A failed settlement
            // must leave both its old bitmap and its guard in place.
            let scan = register_roots(&mut catalog, &roots).await?;
            let failed = catalog
                .begin_reconciliation(scan, &mpsc::channel(1).0)
                .await
                .err()
                .expect("settlement fault");
            assert!(
                format!("{failed:#}").contains("keep withdrawal"),
                "{failed:#}"
            );
            assert_eq!(catalog.db.count_have_pieces(&topic).await?, (1, 1));
        }
        catalog
            .db
            .execute_raw("DROP TRIGGER rollback_removed")
            .await?;
        catalog.stop_torrent(&topic).await?;
        drop(catalog);
        let db = OwnDb::connect(&database).await?;
        let mut catalog = open(db.clone());
        catalog.start_torrent(&topic).await?;
        let live = catalog.active_swarms[&topic].subscribe();
        assert!(!live.borrow().serves(0));
        let (tx, rx) = mpsc::channel(4);
        let tracker = ScanTracker::default();
        let actor = SeedingLoop::new(catalog, rx, tokio::sync::broadcast::channel(8).0)
            .with_scan_recovery(&db, tracker.clone())
            .await?;
        drop(tx);
        tokio::time::timeout(std::time::Duration::from_secs(10), actor.run()).await?;
        let status = tracker.snapshot().unwrap();
        assert!(status.error.is_none(), "{status:?}");
        assert!(db.interrupted_scans().await?.is_empty());
        assert!(
            db.find_file_paths_matching(&[alias.display().to_string()])
                .await?
                .is_empty()
        );
        assert_eq!(
            db.count_have_pieces(&topic).await?,
            (if restored { 1 } else { 0 }, 1)
        );
        let layout = db
            .get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
            .await?;
        assert_eq!(
            layout.files[0].disk_path,
            if restored {
                original
            } else {
                Default::default()
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn direct_edit_overlapping_displaced_link_respects_detach_after_rollback() -> Result<()> {
    use futures::TryStreamExt;
    async fn page(
        catalog: &SeedCatalog,
        roots: &[String],
        reverse: bool,
    ) -> Result<(
        crate::db::own::discovery::Discovery,
        Vec<crate::storage::file_store::PreparedFile>,
    )> {
        let run = catalog.db.discovery(roots, false).await?;
        let mut rows = run.start().1.try_collect::<Vec<_>>().await?;
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        if reverse {
            rows.reverse();
        }
        assert_eq!(rows.len(), 2);
        let mut files = Vec::new();
        for (path, _, observation) in rows {
            files.push(
                catalog
                    .file_store
                    .prepare_observed(&path, None, observation)
                    .await?,
            );
        }
        catalog.file_store.stage(&files).await?;
        Ok((run, files))
    }
    for detached in [false, true] {
        let tmp = TempDir::new()?;
        let base = tmp.path().canonicalize()?;
        let root = base.join("scan");
        fs::create_dir(&root)?;
        let roots = [root.display().to_string()];
        let mut catalog = test_catalog().await;
        let original = root.join("original");
        let alias = root.join("alias");
        let alternate = base.join("alternate");
        let topic = seed(&mut catalog, &original, b"old bytes").await?;
        fs::rename(
            original.with_extension("torrent"),
            base.join("seed.torrent"),
        )?;
        fs::hard_link(&original, &alias)?;
        fs::write(&alias, b"first interrupted edit")?;
        let live = catalog.active_swarms[&topic].subscribe();
        drop(page(&catalog, &roots, false).await?);
        assert!(!live.borrow().serves(0));
        fs::remove_file(&alias)?;
        fs::write(&alias, b"unrelated replacement")?;
        fs::write(&alternate, b"old bytes")?;
        catalog.register_file(&alternate).await?;
        if detached {
            fs::write(&original, b"old bytes")?;
            catalog
                .db
                .update_torrent_file_disk_path(&topic, 0, &alternate.display().to_string())
                .await?;
            catalog
                .detach_paths(&topic, &[alternate.display().to_string()])
                .await?;
            catalog.register_file(&alternate).await?;
        }
        // Alias first: even its successful upsert must roll back when
        // the directly observed sibling changes after staging.
        fs::write(&original, b"second edit")?;
        let (run, files) = page(&catalog, &roots, false).await?;
        fs::write(&original, b"third longer edit")?;
        let error = catalog
            .commit_scan_batch(files)
            .await
            .err()
            .expect("stale direct edit");
        assert!(
            format!("{error:#}").contains("changed before registration"),
            "{error:#}"
        );
        assert_eq!(run.receipts(i64::MIN..=i64::MAX).await?.len(), 2);
        assert!(
            catalog
                .db
                .find_file_paths_matching(&[alias.display().to_string()])
                .await?
                .is_empty()
        );
        assert!(!live.borrow().serves(0));
        assert_eq!(catalog.db.count_have_pieces(&topic).await?, (1, 1));
        let (run, files) = page(&catalog, &roots, true).await?;
        let rows = catalog.commit_scan_batch(files).await?;
        assert_eq!(rows.len(), 2);
        for row in rows {
            row?;
        }
        assert!(run.receipts(i64::MIN..=i64::MAX).await?.is_empty());
        assert_eq!(
            catalog.db.count_have_pieces(&topic).await?,
            (if detached { 0 } else { 1 }, 1),
            "detached={detached}"
        );
        assert_eq!(live.borrow().serves(0), !detached);
        assert_eq!(
            catalog
                .db
                .get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
                .await?
                .files[0]
                .disk_path,
            if detached {
                std::path::PathBuf::new()
            } else {
                alternate
            }
        );
        run.finish().await?;
    }
    Ok(())
}

#[tokio::test]
async fn displaced_copy_requires_fresh_proof_and_survives_outage() -> Result<()> {
    #[derive(Debug, Clone, Copy)]
    enum Replay {
        Restored,
        Outage,
        Alternate,
        Detached,
        Corrupt,
    }
    use Replay::*;
    for replay in [Restored, Outage, Alternate, Detached, Corrupt] {
        let tmp = TempDir::new()?;
        let root = tmp.path().canonicalize()?;
        let db_path = root.join("catalog.db");
        let open = |db| {
            SeedCatalog::new(
                db,
                SwarmRoutes::default(),
                [2; 20],
                None,
                Arc::new(TrackerClient::new()),
            )
        };
        let mut catalog = open(OwnDb::connect(&db_path).await?);
        let original = root.join("original");
        let topic = seed(&mut catalog, &original, b"old bytes").await?;
        let scan = root.join("scan");
        fs::create_dir(&scan)?;
        let link = scan.join("alias");
        fs::hard_link(&original, &link)?;
        fs::write(&link, b"longer changed bytes")?;
        let roots = [scan.display().to_string()];
        catalog.db.execute_raw("CREATE TRIGGER hold_edit BEFORE UPDATE OF have ON torrent_pieces WHEN NEW.have=0 BEGIN SELECT RAISE(ABORT,'hold receipt'); END").await?;
        let failed = register_roots(&mut catalog, &roots)
            .await
            .err()
            .expect("invalidation fault");
        assert!(format!("{failed:#}").contains("hold receipt"));
        catalog.db.execute_raw("DROP TRIGGER hold_edit").await?;
        let alternate = root.join("alternate");
        if matches!(replay, Alternate | Detached | Corrupt) {
            fs::write(&alternate, b"old bytes")?;
            catalog.register_file(&alternate).await?;
            match replay {
                Detached => {
                    // Detach must target a binding actually used by this
                    // topic. Start on the good copy, with original bytes
                    // temporarily available for the detach to reroute to.
                    fs::write(&original, b"old bytes")?;
                    catalog
                        .db
                        .update_torrent_file_disk_path(&topic, 0, &alternate.display().to_string())
                        .await?;
                    catalog
                        .detach_paths(&topic, &[alternate.display().to_string()])
                        .await?;
                    assert_eq!(
                        catalog
                            .db
                            .get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
                            .await?
                            .files[0]
                            .disk_path,
                        original
                    );
                    // A separate registration makes the copy eligible
                    // in the library, not for this topic's pending scan.
                    catalog.register_file(&alternate).await?;
                    assert!(
                        !catalog
                            .db
                            .find_file_paths_matching(&[alternate.display().to_string()])
                            .await?
                            .is_empty()
                    );
                }
                Corrupt => fs::write(&alternate, b"bad bytes")?,
                _ => {}
            }
        }
        catalog.stop_torrent(&topic).await?;
        drop(catalog);
        fs::remove_file(&link)?;
        fs::write(&link, b"unrelated replacement")?;
        let hidden = root.join("offline");
        if matches!(replay, Outage | Alternate) {
            fs::rename(&original, &hidden)?;
        }
        if matches!(replay, Outage) {
            let db = OwnDb::connect(&db_path).await?;
            let status = recover_registration(open(db.clone()), &db).await?;
            assert_eq!(
                status.phase, "error",
                "lost unavailable binding: {status:?}"
            );
            assert_eq!(db.count_have_pieces(&topic).await?, (1, 1));
            assert!(db.unfinished_scans(None, None).await?.runs[0].registration_pending);
            assert!(
                db.find_file_paths_matching(&[link.display().to_string()])
                    .await?
                    .is_empty()
            );
            fs::rename(&hidden, &original)?;
        }
        match replay {
            Restored | Outage => fs::write(&original, b"old bytes")?,
            Detached | Corrupt => fs::write(&original, b"new bytes")?,
            Alternate => {}
        }
        let db = OwnDb::connect(&db_path).await?;
        let mut catalog = open(db.clone());
        catalog.start_torrent(&topic).await?;
        let live = catalog.active_swarms[&topic].subscribe();
        assert!(!live.borrow().serves(0));
        let result = register_roots(&mut catalog, &roots).await?;
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        result.reconciled().await?;
        let expected = match replay {
            Restored | Outage => Some(original),
            Alternate => Some(alternate),
            Detached | Corrupt => None,
        };
        assert_eq!(
            db.count_have_pieces(&topic).await?,
            (if expected.is_some() { 1 } else { 0 }, 1),
            "{replay:?}"
        );
        assert_eq!(live.borrow().serves(0), expected.is_some(), "{replay:?}");
        assert_eq!(
            db.get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
                .await?
                .files[0]
                .disk_path,
            expected.unwrap_or_default(),
            "{replay:?}"
        );
        assert!(db.interrupted_scans().await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn replay_through_replaced_link_keeps_each_previous_inode_withdrawn() -> Result<()> {
    let tmp = TempDir::new()?;
    let database = tmp.path().join("index.db");
    let open = |db| {
        SeedCatalog::new(
            db,
            SwarmRoutes::default(),
            [2; 20],
            None,
            Arc::new(TrackerClient::new()),
        )
    };
    let mut catalog = open(OwnDb::connect(&database).await?);
    let first = tmp.path().join("first");
    let second = tmp.path().join("second");
    let topics = [
        seed(&mut catalog, &first, b"first").await?,
        seed(&mut catalog, &second, b"second seed").await?,
    ];
    let link = tmp.path().join("scanned");
    catalog.db.execute_raw("CREATE TRIGGER rollback_alias BEFORE UPDATE OF have ON torrent_pieces WHEN NEW.have=0 BEGIN SELECT RAISE(ABORT,'keep receipt'); END").await?;
    for (n, path) in [first, second].iter().enumerate() {
        fs::hard_link(path, &link)?;
        fs::write(&link, vec![9; 30 + n])?;
        let err = register_edit(&mut catalog, &link)
            .await
            .err()
            .expect("invalidation fault");
        assert!(format!("{err:#}").contains("keep receipt"), "{err:#}");
        fs::remove_file(&link)?;
        for topic in &topics[..=n] {
            assert!(!catalog.active_swarms[topic].current_view().serves(0));
        }
    }
    catalog
        .db
        .execute_raw("DROP TRIGGER rollback_alias")
        .await?;
    for topic in &topics {
        catalog.stop_torrent(topic).await?;
    }
    drop(catalog);

    // The only scanned name is now an unrelated file. Its bytes cannot
    // reauthorize either old inode, even if it registers successfully.
    fs::write(&link, b"new file")?;
    let mut catalog = open(OwnDb::connect(&database).await?);
    for topic in &topics {
        catalog.start_torrent(topic).await?;
        assert!(
            !catalog.active_swarms[topic].current_view().serves(0),
            "restart unmasked an interrupted edit"
        );
    }
    let result = register_edit(&mut catalog, &link).await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    result.reconciled().await?;
    drop(catalog);
    let db = OwnDb::connect(&database).await?;
    for topic in &topics {
        assert_eq!(db.count_have_pieces(topic).await?, (0, 1));
        assert_eq!(
            db.get_torrent_info(topic).await?.unwrap().state,
            TorrentState::Registered
        );
    }
    assert!(db.interrupted_scans().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn failed_withdrawal_keeps_old_database_atomic_but_closes_the_live_alias() -> Result<()> {
    let dir = TempDir::new()?;
    let mut catalog = test_catalog().await;
    let path = dir.path().join("original");
    let sibling = dir.path().join("alias");
    let hash = seed(&mut catalog, &path, b"old bytes").await?;
    fs::hard_link(&path, &sibling)?;
    catalog.register_file(&sibling).await?;
    let live = catalog.active_swarms[&hash].subscribe();
    assert!(live.borrow().serves(0));
    fs::write(&sibling, b"new longer bytes")?;
    let db = catalog.db.clone();
    db.execute_raw(
        "CREATE TRIGGER fail_withdrawal BEFORE UPDATE OF have ON torrent_pieces
        WHEN NEW.have=0 BEGIN SELECT RAISE(ABORT,'invalidation fault'); END",
    )
    .await?;
    let Err(err) = register_edit(&mut catalog, &sibling).await else {
        panic!("fault ignored")
    };
    assert!(format!("{err:#}").contains("invalidation fault"), "{err:#}");
    assert!(!live.borrow().serves(0));
    assert_eq!(db.count_have_pieces(&hash).await?.0, 1);
    assert_eq!(db.count_managed_files().await?, 1);
    assert_eq!(
        db.get_torrent_layout(&hash, TorrentVersion::V1Only, 16384)
            .await?
            .files[0]
            .disk_path,
        path.canonicalize()?
    );
    assert_eq!(db.interrupted_scans().await?.len(), 1);
    db.execute_raw("DROP TRIGGER fail_withdrawal").await?;
    let result = register_edit(&mut catalog, &sibling).await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(db.count_have_pieces(&hash).await?.0, 0);
    assert!(!catalog.active_swarms.contains_key(&hash));
    assert_eq!(
        db.get_torrent_info(&hash).await?.unwrap().state,
        TorrentState::Registered
    );
    Ok(())
}

#[tokio::test]
async fn resume_checks_every_contributor_but_keeps_independent_pieces() -> Result<()> {
    use crate::storage::file_store::RegisterResult;
    const P: usize = 16384;
    // Piece 0 belongs to the paused file, piece 1 spans all three,
    // and piece 2 belongs to the last file.
    let sizes = [P + 4096, 3072, P + 9216];
    let mut raw = b"d4:infod5:filesl".to_vec();
    let mut bytes = Vec::new();
    for (index, size) in sizes.into_iter().enumerate() {
        raw.extend(format!("d6:lengthi{size}e4:pathl1:{index}ee").as_bytes());
        bytes.extend(vec![1 + index as u8; size]);
    }
    raw.extend(b"e4:name1:x12:piece lengthi16384e6:pieces60:");
    for piece in bytes.chunks(P) {
        raw.extend(sha1_hash(piece));
    }
    raw.extend(b"ee");
    let tmp = TempDir::new()?;
    let root = tmp.path().canonicalize()?;
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    let meta = Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    catalog.register_metainfo(meta, None, None, None).await?;
    for (index, size) in sizes.into_iter().enumerate() {
        let name = index.to_string();
        let path = root.join(&name);
        fs::write(&path, vec![1 + index as u8; size])?;
        let id = match catalog.register_file(&path).await? {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        db.replace_torrent_file_binding(
            &topic,
            index as i32,
            id,
            &path.display().to_string(),
            &name,
        )
        .await?;
    }
    db.mark_pieces_have(&topic, &[0, 1, 2]).await?;
    catalog.start_torrent(&topic).await?;
    let selected = root.join("0");
    let path = selected.display().to_string();
    catalog.stop_file(&path).await?;
    let row = db.get_torrent_info(&topic).await?.unwrap();
    let hidden = root.join("offline");
    for index in [1, 2] {
        let sibling = root.join(index.to_string());
        let plan = db.plan_resume_file(&path).await?;
        let layout = db
            .get_torrent_layout(&topic, row.meta_version, row.piece_length)
            .await?;
        let snapshot_paths = layout
            .files
            .iter()
            .map(|file| (file.file_index, file.disk_path.display().to_string()))
            .collect();
        let layout = layout.with_disk_path(0, selected.clone())?;
        let scope = vec![0, 1];
        let neighbors = plan
            .neighbors(&layout, row.piece_length, Some(&scope))
            .await?;
        assert_eq!(neighbors.len(), 2);
        let (verified_pieces, merkle_leaves) = catalog
            .compute_verified_pieces_in_scope(&topic, &row, &layout, Some(&scope))
            .await?;
        assert_eq!(verified_pieces, scope);
        let update = crate::db::own::ResumeTorrentUpdate {
            info_hash: topic,
            snapshot_paths,
            neighbors,
            scoped_pieces: Some(scope),
            verified_pieces,
            merkle_leaves,
        };
        fs::rename(&sibling, &hidden)?;
        let result = db
            .commit_resume_file(&plan, &[update], |_, indices, _| Ok(indices))
            .await;
        assert!(result.is_err(), "missing sibling {index} accepted");
        assert_eq!(db.get_have_piece_indices(&topic).await?, vec![2]);
        assert!(db.is_torrent_file_paused(&topic, 0).await?);
        fs::rename(&hidden, &sibling)?;
    }
    // Missing before measurement: no proof of piece 1 to publish.
    // The first and last files still supply their independent pieces.
    let middle = root.join("1");
    fs::rename(&middle, &hidden)?;
    catalog.resume_file(&path).await?;
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 2]);
    let view = catalog.active_swarms[&topic].current_view();
    assert!(view.serves(0) && !view.serves(1) && view.serves(2));
    fs::rename(&hidden, &middle)?;
    catalog.stop_file(&path).await?;
    catalog.resume_file(&path).await?;
    assert_eq!(db.get_have_piece_indices(&topic).await?, vec![0, 1, 2]);
    assert!(catalog.active_swarms[&topic].current_view().serves(1));
    Ok(())
}

#[tokio::test]
async fn pause_and_stop_win_between_copy_proof_and_edit_publication() -> Result<()> {
    for pause in [false, true] {
        for remaining in [false, true] {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let mut catalog = test_catalog().await;
            let original = root.join("original");
            let alternate = root.join("alternate");
            let data = b"old bytes";
            let stopped = seed(&mut catalog, &original, data).await?;
            let other = seed_view(&mut catalog, &original, data, b"other").await?;
            let db = catalog.db.clone();
            fs::write(&alternate, data)?;
            catalog.register_file(&alternate).await?;
            let paths = [original.display().to_string()];
            let run = db.discovery(&paths, false).await?;
            let id = db.interrupted_scans().await?.remove(0).run_id();
            fs::write(&original, b"new bytes")?;
            let proofs = if remaining {
                db.verify_remaining(&paths, id).await?
            } else {
                db.verify_scan_alternates(&paths, id).await?
            };
            catalog.stop_torrent(&stopped).await?;
            if pause {
                catalog.stop_file(&paths[0]).await?;
            }
            let mut tx = db.begin_scan_batch().await?;
            let topics = OwnDb::invalidate_edits_in(&mut tx, &paths, &proofs).await?;
            tx.commit().await?;
            catalog.sync_invalidated_swarms(&topics).await;
            run.finish().await?;
            if pause {
                for topic in [stopped, other] {
                    assert!(db.is_torrent_file_paused(&topic, 0).await?);
                    assert_eq!(db.count_have_pieces(&topic).await?, (0, 1));
                    assert!(!catalog.active_swarms.contains_key(&topic));
                }
                catalog.resume_file(&paths[0]).await?;
            }
            for topic in [stopped, other] {
                assert_eq!(db.count_have_pieces(&topic).await?, (1, 1));
                assert_eq!(
                    db.get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
                        .await?
                        .files[0]
                        .disk_path,
                    alternate
                );
            }
            assert_eq!(
                db.get_torrent_info(&stopped).await?.unwrap().state,
                TorrentState::Stopped
            );
            assert!(!catalog.active_swarms.contains_key(&stopped));
            assert!(catalog.active_swarms[&other].current_view().serves(0));
            catalog.start_torrent(&stopped).await?;
            assert!(catalog.active_swarms[&stopped].current_view().serves(0));
        }
    }
    Ok(())
}

#[tokio::test]
async fn resume_rejects_revoked_location_or_membership_with_unchanged_layout() -> Result<()> {
    #[derive(Debug, Clone, Copy)]
    enum Removal {
        Verified,
        Reregistered,
        Requested,
        Scoped,
    }
    use Removal::*;
    for removal in [Verified, Reregistered, Requested, Scoped] {
        let tmp = TempDir::new()?;
        let root = tmp.path().canonicalize()?;
        let original = root.join("original");
        let alternate = root.join("alternate");
        let mut catalog = test_catalog().await;
        let db = catalog.db.clone();
        let data = b"old bytes";
        let first = seed(&mut catalog, &original, data).await?;
        let second = seed_view(&mut catalog, &original, data, b"other").await?;
        fs::write(&alternate, data)?;
        catalog.register_file(&alternate).await?;
        let path = original.display().to_string();
        catalog.stop_file(&path).await?;
        fs::write(&original, b"bad bytes")?;
        let plan = db.plan_resume_file(&path).await?;
        assert_eq!(plan.verified_path, alternate.display().to_string());
        let updates = [first, second].map(|info_hash| crate::db::own::ResumeTorrentUpdate {
            info_hash,
            snapshot_paths: vec![(0, String::new())],
            neighbors: Vec::new(),
            scoped_pieces: Some(vec![0]),
            verified_pieces: vec![0],
            merkle_leaves: None,
        });
        // Both slots stay blank while paused. Neither the disk stamp
        // nor the layout snapshot can detect these changes.
        match removal {
            Verified | Reregistered => {
                assert!(db.unregister_file_by_path(&plan.verified_path).await?);
                if matches!(removal, Reregistered) {
                    catalog.register_file(&alternate).await?;
                }
            }
            Requested => assert!(db.unregister_file_by_path(&path).await?),
            Scoped => {
                catalog
                    .detach_paths(&first, std::slice::from_ref(&plan.verified_path))
                    .await?;
            }
        }
        assert_eq!(fs::read(&alternate)?, data);
        let result = db
            .commit_resume_file(&plan, &updates, |_, indices, _| Ok(indices))
            .await;
        assert!(result.is_err(), "stale resume committed: {removal:?}");
        for topic in [first, second] {
            assert_eq!(db.count_have_pieces(&topic).await?, (0, 1));
            assert!(!catalog.active_swarms.contains_key(&topic));
            assert!(
                db.get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
                    .await?
                    .files[0]
                    .disk_path
                    .as_os_str()
                    .is_empty()
            );
        }
        assert!(db.is_torrent_file_paused(&second, 0).await?);
        if matches!(removal, Verified) {
            assert!(catalog.resume_file(&path).await.is_err());
            catalog.register_file(&alternate).await?;
        }
        catalog.resume_file(&plan.verified_path).await?;
        assert!(catalog.active_swarms[&second].current_view().serves(0));
        assert_eq!(
            catalog.active_swarms.contains_key(&first),
            !matches!(removal, Scoped)
        );
    }
    Ok(())
}

#[tokio::test]
async fn resume_rejects_same_size_overwrite_after_alternate_verification() -> Result<()> {
    let tmp = TempDir::new()?;
    let root = tmp.path().canonicalize()?;
    let original = root.join("original");
    let alternate = root.join("alternate");
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    let topic = seed(&mut catalog, &original, b"old bytes").await?;
    fs::write(&alternate, b"old bytes")?;
    catalog.register_file(&alternate).await?;
    let path = original.display().to_string();
    catalog.stop_file(&path).await?;
    fs::write(&original, b"bad bytes")?;
    let plan = db.plan_resume_file(&path).await?;
    assert_eq!(plan.verified_path, alternate.display().to_string());
    let update = crate::db::own::ResumeTorrentUpdate {
        info_hash: topic,
        snapshot_paths: vec![(0, String::new())],
        neighbors: Vec::new(),
        scoped_pieces: Some(vec![0]),
        verified_pieces: vec![0],
        merkle_leaves: None,
    };
    fs::write(&alternate, b"new bytes")?;
    let failure = db
        .commit_resume_file(&plan, &[update], |_, indices, _| Ok(indices))
        .await
        .expect_err("stale resume restored piece credit");
    assert!(
        failure
            .to_string()
            .contains("changed on disk during resume"),
        "{failure:#}"
    );
    assert!(db.is_torrent_file_paused(&topic, 0).await?);
    assert_eq!(db.count_have_pieces(&topic).await?, (0, 1));
    assert!(catalog.resume_file(&path).await.is_err());
    assert!(!catalog.active_swarms.contains_key(&topic));
    fs::write(&alternate, b"old bytes")?;
    catalog.resume_file(&path).await?;
    assert!(catalog.active_swarms[&topic].current_view().serves(0));
    Ok(())
}

#[tokio::test]
async fn publication_rechecks_detach_per_topic_after_alternate_proof() -> Result<()> {
    for (global, shared) in [(false, false), (false, true), (true, true)] {
        for remaining in [false, true] {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let mut catalog = test_catalog().await;
            let original = root.join("original");
            let alternate = root.join("alternate");
            let data = b"old bytes";
            let first = seed(&mut catalog, &original, data).await?;
            let second = seed_view(&mut catalog, &original, data, b"other").await?;
            // Without another binding, even a scoped detach forgets the
            // location. Its deletion fences every pending scan for that path.
            let keeper = if shared {
                Some(seed_view(&mut catalog, &original, data, b"keeper").await?)
            } else {
                None
            };
            let db = catalog.db.clone();
            fs::write(&alternate, data)?;
            catalog.register_file(&alternate).await?;
            let paths = [original.display().to_string()];
            let run = db.discovery(&paths, false).await?;
            let id = db.interrupted_scans().await?.remove(0).run_id();
            fs::write(&original, b"bad bytes")?;
            let proofs = if remaining {
                db.verify_remaining(&paths, id).await?
            } else {
                db.verify_scan_alternates(&paths, id).await?
            };
            // The proof covers the same physical copy for both topics.
            // Detach reroutes the first topic to the restored original.
            // Re-register without touching the alternate's bytes or stamp.
            fs::write(&original, data)?;
            let removed = [alternate.display().to_string()];
            db.update_torrent_file_disk_path(&first, 0, &removed[0])
                .await?;
            if let Some(topic) = keeper {
                db.update_torrent_file_disk_path(&topic, 0, &removed[0])
                    .await?;
            }
            if global {
                catalog.detach_all(&removed).await?;
            } else {
                catalog.detach_paths(&first, &removed).await?;
            }
            assert_eq!(
                !db.find_file_paths_matching(&removed).await?.is_empty(),
                shared && !global
            );
            catalog.register_file(&alternate).await?;
            for topic in [first, second] {
                assert_eq!(
                    db.get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
                        .await?
                        .files[0]
                        .disk_path,
                    original
                );
                assert_eq!(db.count_have_pieces(&topic).await?, (1, 1));
            }
            fs::write(&original, b"new bytes")?;
            let mut tx = db.begin_scan_batch().await?;
            let topics = OwnDb::invalidate_edits_in(&mut tx, &paths, &proofs).await?;
            tx.commit().await?;
            catalog.sync_invalidated_swarms(&topics).await;
            for topic in [first, second] {
                let allowed = topic == second && shared && !global;
                assert_eq!(
                    db.count_have_pieces(&topic).await?,
                    (if allowed { 1 } else { 0 }, 1),
                    "global={global} shared={shared} remaining={remaining} allowed={allowed}"
                );
                assert_eq!(
                    catalog
                        .active_swarms
                        .get(&topic)
                        .is_some_and(|s| s.current_view().serves(0)),
                    allowed
                );
                let layout = db
                    .get_torrent_layout(&topic, TorrentVersion::V1Only, 16384)
                    .await?;
                if allowed {
                    assert_eq!(layout.files[0].disk_path, alternate);
                } else {
                    assert!(layout.files[0].disk_path.as_os_str().is_empty());
                }
            }
            run.finish().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn same_size_alternate_changed_after_verification_loses_piece_credit() -> Result<()> {
    let dir = TempDir::new()?;
    let mut catalog = test_catalog().await;
    let path = dir.path().join("original");
    let alternate = dir.path().join("alternate");
    let data = b"still good";
    let hash = seed(&mut catalog, &path, data).await?;
    fs::write(&alternate, data)?;
    catalog.register_file(&alternate).await?;
    let paths = [path.canonicalize()?.display().to_string()];
    let db = &catalog.db;
    let proofs = db.verify_alternates(&paths).await?;
    fs::write(&alternate, b"now broken")?;
    let mut tx = db.begin_scan_batch().await?;
    let topics = OwnDb::invalidate_edits_in(&mut tx, &paths, &proofs).await?;
    tx.commit().await?;
    assert_eq!(topics, vec![hash]);
    assert_eq!(db.count_have_pieces(&hash).await?.0, 0);
    assert!(
        db.get_torrent_layout(&hash, TorrentVersion::V1Only, 16384)
            .await?
            .files[0]
            .disk_path
            .as_os_str()
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn attachment_rolls_back_identity_and_invalidations_together() -> Result<()> {
    for tracked in [false, true] {
        let dir = TempDir::new()?;
        let mut catalog = test_catalog().await;
        let original = dir.path().join("original");
        let alias = dir.path().join("alias");
        let addition = dir.path().join("new");
        let topic = seed(&mut catalog, &original, b"old bytes").await?;
        fs::hard_link(&original, &alias)?;
        if tracked {
            catalog.register_file(&alias).await?;
        }
        let live = catalog.active_swarms[&topic].subscribe();
        fs::write(&alias, b"edited hardlink bytes")?;
        fs::write(&addition, b"new")?;
        let db = catalog.db.clone();
        db.execute_raw(
            "CREATE TRIGGER fail_attachment BEFORE UPDATE OF have ON torrent_pieces
        WHEN NEW.have=0 BEGIN SELECT RAISE(ABORT,'attachment fault'); END",
        )
        .await?;
        for fault in [true, false] {
            let files = vec![
                catalog.file_store.prepare(&addition, None).await?,
                catalog.file_store.prepare(&alias, None).await?,
            ];
            let result = catalog.commit_import(files).await;
            assert!(!live.borrow().serves(0));
            assert!(db.interrupted_scans().await?.is_empty());
            if fault {
                let err = result.unwrap_err();
                assert!(format!("{err:#}").contains("attachment fault"), "{err:#}");
                assert_eq!(
                    db.find_managed_files_by_size(9).await?.len(),
                    1 + usize::from(tracked)
                );
                assert_eq!(db.count_managed_files().await?, 1);
                assert_eq!(db.count_have_pieces(&topic).await?.0, 1);
                db.execute_raw("DROP TRIGGER fail_attachment").await?;
            } else {
                result?;
                assert_eq!(db.find_managed_files_by_size(21).await?.len(), 2);
                assert_eq!(db.find_managed_files_by_size(3).await?.len(), 1);
                assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
                assert!(!catalog.active_swarms.contains_key(&topic));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn stale_import_sibling_only_allows_a_purely_additive_page() -> Result<()> {
    let dir = TempDir::new()?;
    let mut catalog = test_catalog().await;
    let original = dir.path().join("original");
    let transient = dir.path().join("gone");
    let addition = dir.path().join("added");
    let topic = seed(&mut catalog, &original, b"initial").await?;
    fs::write(&original, b"replacement")?;
    fs::write(&addition, b"new")?;
    for edit in [true, false] {
        fs::write(&transient, b"transient")?;
        let mut page = vec![
            catalog.file_store.prepare(&addition, None).await?,
            catalog.file_store.prepare(&transient, None).await?,
        ];
        if edit {
            page.push(catalog.file_store.prepare(&original, None).await?);
        }
        fs::remove_file(&transient)?;
        let result = catalog.commit_import(page).await;
        if edit {
            assert!(format!("{:#}", result.unwrap_err()).contains("gone"));
            assert!(!catalog.active_swarms[&topic].current_view().serves(0));
            assert_eq!(catalog.db.count_managed_files().await?, 1);
        } else {
            result?;
            assert_eq!(catalog.db.find_managed_files_by_size(3).await?.len(), 1);
        }
        assert_eq!(catalog.db.count_have_pieces(&topic).await?.0, 1);
        assert_eq!(catalog.db.find_managed_files_by_size(7).await?.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn attachment_keeps_same_page_alternate_and_rejects_unmasked_replacement() -> Result<()> {
    let dir = TempDir::new()?;
    let mut catalog = test_catalog().await;
    let original = dir.path().join("original");
    let alternate = dir.path().join("alternate");
    let data = b"still good";
    let topic = seed(&mut catalog, &original, data).await?;
    fs::write(&alternate, data)?;
    catalog.register_file(&alternate).await?;
    fs::write(&original, b"edited bytes")?;
    let prepare = || async {
        Ok::<_, anyhow::Error>(vec![
            catalog.file_store.prepare(&alternate, None).await?,
            catalog.file_store.prepare(&original, None).await?,
        ])
    };
    let files = prepare().await?;
    let guarded = catalog.file_store.import_edits(&files).await?;
    assert_eq!(
        guarded,
        std::collections::HashSet::from([original.canonicalize()?.display().to_string()])
    );
    assert!(
        catalog
            .file_store
            .commit_import(files, &Default::default())
            .await
            .is_err()
    );
    assert_eq!(catalog.db.count_managed_files().await?, 1);
    catalog.commit_import(prepare().await?).await?;
    let view = catalog.active_swarms[&topic].current_view();
    assert!(view.reads(0, data).await);
    assert_eq!(
        view.source_for(0).unwrap().files[0].disk_path,
        alternate.canonicalize()?
    );
    assert_eq!(catalog.db.count_have_pieces(&topic).await?.0, 1);
    Ok(())
}

#[tokio::test]
async fn edited_path_reopens_only_on_a_verified_alternate() -> Result<()> {
    let dir = TempDir::new()?;
    let mut catalog = test_catalog().await;
    let path = dir.path().join("original");
    let alternate = dir.path().join("alternate");
    let data = b"still good";
    let hash = seed(&mut catalog, &path, data).await?;
    fs::write(&alternate, data)?;
    catalog.register_file(&alternate).await?;
    fs::write(&path, b"replacement bytes")?;
    let result = register_edit(&mut catalog, &path).await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    let view = catalog.active_swarms[&hash].current_view();
    assert!(view.reads(0, data).await);
    assert_eq!(
        view.source_for(0).unwrap().files[0].disk_path,
        alternate.canonicalize()?
    );
    assert_eq!(catalog.db.count_have_pieces(&hash).await?.0, 1);
    Ok(())
}
