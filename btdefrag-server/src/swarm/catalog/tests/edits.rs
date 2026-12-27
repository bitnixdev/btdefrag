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
