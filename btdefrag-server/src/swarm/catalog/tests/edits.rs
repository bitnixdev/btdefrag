use super::*;
use crate::storage::scan::ScanBatch;
use std::{fs, path::Path};

/// Drive the same two receipt lanes as Command::Scan, without final matching
/// repairing any broken intermediate state before the assertions.
async fn register_edit(catalog: &mut SeedCatalog, path: &Path) -> Result<ScanResult> {
    let scan = catalog.directory_scan();
    let roots = [path.display().to_string()];
    let (progress, _) = mpsc::channel(1);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let (result, ()) = tokio::join!(scan.run(&roots, false, &progress, Some(tx), false), async {
        while let Some(batch) = rx.recv().await {
            let _ = batch
                .reply
                .send(catalog.commit_scan_batch(batch.files).await);
        }
    });
    result
}

async fn seed(catalog: &mut SeedCatalog, path: &Path, data: &[u8]) -> Result<[u8; 20]> {
    use serde_bencode::value::Value::{Bytes, Dict, Int};
    fs::write(path, data)?;
    catalog.register_file(path).await?;
    let info = Dict(
        [
            (b"name".to_vec(), Bytes(b"original".to_vec())),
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
                found: 71, rates, ..
            } = event
                && rates.remaining == 0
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
