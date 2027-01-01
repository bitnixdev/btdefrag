//! A large, unbound v1 entry starts three bytes into the torrent. Its
//! first complete piece is zero, the next is useful, the third is wrong.
//! Only that useful piece can be advertised at foreground completion.
use super::*;
use crate::swarm::catalog::scan_match::Reconciliation;
use std::fs::File;
use std::io::{Seek, SeekFrom};

async fn unbound(dir: &Path, bytes: i64, length: i64) -> Result<(SeedCatalog, Vec<String>)> {
    let files = dir.join("files");
    std::fs::create_dir(&files)?;
    let roots = vec![files.display().to_string()];
    let mut file = File::create(files.join("copy"))?;
    file.set_len(bytes as u64)?;
    file.seek(SeekFrom::Start((2 * length - 3) as u64))?;
    let good = vec![77; length as usize];
    file.write_all(&good)?;
    drop(file);
    let catalog = open(dir).await?;
    let db = &catalog.db;
    db.upsert_torrent(
        &TOPIC,
        "unbound",
        length,
        bytes + length,
        &[],
        &[1; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let entries = [3, bytes, length - 3]
        .into_iter()
        .enumerate()
        .map(|(i, size)| TorrentFile {
            file_index: i as i32,
            path: format!("slot-{i}"),
            size,
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    db.insert_torrent_files(&TOPIC, &entries).await?;
    let mut hashes = vec![sha1_hash(&vec![0; length as usize]); (1 + bytes / length) as usize];
    hashes[2] = sha1_hash(&good);
    hashes[3] = hashes[2];
    db.insert_torrent_pieces(&TOPIC, &hashes).await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    Ok((catalog, roots))
}

async fn locate(
    catalog: &mut SeedCatalog,
    roots: &[String],
) -> Result<(Reconciliation, Vec<Value>)> {
    let db = catalog.db.clone();
    let result = edits::register_with_mode(catalog, roots, true).await?;
    let run = result.pending.clone().unwrap();
    let mut pass = catalog
        .begin_reconciliation(result, &mpsc::channel(1).0)
        .await?;
    let search = catalog.prepare_scan_search(&mut pass).await?.unwrap();
    let mut evidence = search.evaluate().await?;
    catalog.apply_search(&mut pass, &mut evidence).await;
    let bound = db
        .get_torrent_layout(&TOPIC, TorrentVersion::V1Only, MIB)
        .await?
        .files[1]
        .disk_path
        .ends_with("copy");
    let required = run.refresh_page(None).await?.1.len() == 1;
    assert!(bound && required);
    assert!(db.get_have_piece_indices(&TOPIC).await?.is_empty());
    let events = vec![
        json!({"state":{"bound":false,"required":false,"pending":false,"sample":false,"other":false,"checked":false}}),
        json!({"action":"locate","args":[],"state":{"bound":bound,"required":required,"pending":false,"sample":false,"other":false,"checked":false}}),
    ];
    Ok((pass, events))
}

async fn resume_background() -> Result<Vec<Value>> {
    let tmp = TempDir::new()?;
    let (mut catalog, roots) = unbound(tmp.path(), 65 * MIB, MIB).await?;
    let db = catalog.db.clone();
    let (pass, mut events) = locate(&mut catalog, &roots).await?;
    let activity = pass.activity.clone();
    let result = catalog
        .finish_scan(pass, Ok(()))
        .await?
        .reconciled()
        .await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    let checked = activity.sample().1.pieces_checked;
    let have = db.get_have_piece_indices(&TOPIC).await?;
    let pending = Deferred::status(&db).await?.is_some();
    let bound = db
        .get_torrent_layout(&TOPIC, TorrentVersion::V1Only, MIB)
        .await?
        .files[1]
        .disk_path
        .ends_with("copy");
    assert_eq!((checked, have.as_slice(), pending), (1, &[2][..], true));
    events.push(json!({"action":"publish","args":[true,true],"state":{
        "bound":bound,"required":false,"pending":pending,"sample":have.contains(&2),"other":have.contains(&3),"checked":false
    }}));
    drop(catalog);
    drop(db);
    let mut catalog = open(tmp.path()).await?;
    finish_background(&mut catalog).await?;
    let have = catalog.db.get_have_piece_indices(&TOPIC).await?;
    assert_eq!(have, (1..65).filter(|i| *i != 3).collect::<Vec<_>>());
    events.push(json!({"action":"verify","args":[true,false],"state":{
        "bound":true,"required":false,"pending":false,"sample":have.contains(&2),"other":have.contains(&3),"checked":true
    }}));
    let layout = catalog
        .db
        .get_torrent_layout(&TOPIC, TorrentVersion::V1Only, MIB)
        .await?;
    let path = layout.files[1].disk_path.display().to_string();
    let removed = catalog.detach_paths(&TOPIC, &[path]).await?;
    assert_eq!(removed.files_detached, 1);
    let layout = catalog
        .db
        .get_torrent_layout(&TOPIC, TorrentVersion::V1Only, MIB)
        .await?;
    let bound = !layout.files[1].disk_path.as_os_str().is_empty();
    let have = catalog.db.get_have_piece_indices(&TOPIC).await?;
    let pending = Deferred::status(&catalog.db).await?.is_some();
    assert!(!bound && have.is_empty() && !pending);
    events.push(json!({"action":"detach","args":[],"state":{
        "bound":bound,"required":false,"pending":pending,"sample":have.contains(&2),"other":have.contains(&3),"checked":false
    }}));
    Ok(events)
}

#[tokio::test]
async fn an_aligned_sample_earns_only_one_piece_until_restart_verification() -> Result<()> {
    resume_background().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_located() -> Result<()> {
    for events in [resume_background().await?, recover().await?] {
        crate::bep::conformance::trace_model("bep_0003_located", 3, events);
    }
    Ok(())
}

#[tokio::test]
async fn failed_handoff_preserves_a_full_file_receipt_for_recovery() -> Result<()> {
    recover().await?;
    Ok(())
}

async fn recover() -> Result<Vec<Value>> {
    let tmp = TempDir::new()?;
    let (mut catalog, roots) = unbound(tmp.path(), 65 * MIB, MIB).await?;
    let (pass, mut events) = locate(&mut catalog, &roots).await?;
    let activity = pass.activity.clone();
    let mut pending = catalog.apply_scan(pass, Ok(()), Ok(0));
    let check = pending.next().await?.unwrap();
    let proof = check
        .evaluate(&catalog, activity.clone())
        .await?
        .unwrap()
        .confirm()
        .await?;
    assert_eq!(activity.sample().1.pieces_checked, 1);
    catalog
        .db
        .execute_raw(
            "CREATE TRIGGER reject_coverage BEFORE INSERT ON deferred_piece_checks
        BEGIN SELECT RAISE(ABORT,'cannot save remaining coverage'); END",
        )
        .await?;
    let Err(error) = catalog.publish_check(&check.refresh, Some(proof)).await else {
        panic!("unexpected commit")
    };
    assert!(format!("{error:#}").contains("cannot save remaining coverage"));
    assert!(catalog.db.get_have_piece_indices(&TOPIC).await?.is_empty());
    assert!(Deferred::status(&catalog.db).await?.is_none());
    catalog
        .db
        .execute_raw("DROP TRIGGER reject_coverage")
        .await?;
    drop(check);
    drop(pending);
    drop(catalog);

    let mut catalog = open(tmp.path()).await?;
    let run = catalog.db.discovery_with_mode(&roots, false, true).await?;
    let refresh = run.refresh_page(None).await?.1.pop().unwrap();
    assert_eq!(refresh.files.as_ref(), &[1]);
    assert!(refresh.samples.is_empty());
    events.push(json!({"action":"publish","args":[false,true],"state":{
        "bound":true,"required":true,"pending":false,"sample":false,"other":false,"checked":false
    }}));
    let proof = catalog
        .final_check(&refresh, activity.clone())
        .await?
        .unwrap()
        .confirm()
        .await?;
    assert_eq!(activity.sample().1.pieces_checked, 66);
    catalog.publish_check(&refresh, Some(proof)).await?;
    refresh.acknowledge().await?;
    let have = catalog.db.get_have_piece_indices(&TOPIC).await?;
    assert_eq!(have, (1..65).filter(|i| *i != 3).collect::<Vec<_>>());
    let pending = Deferred::status(&catalog.db).await?.is_some();
    let required = !run.refresh_page(None).await?.1.is_empty();
    assert!(!pending && !required);
    events.push(json!({"action":"recover","args":[true,false],"state":{
        "bound":true,"required":required,"pending":pending,"sample":have.contains(&2),"other":have.contains(&3),"checked":true
    }}));
    Ok(events)
}

#[tokio::test]
async fn a_resumed_edit_must_not_advertise_the_old_sample() -> Result<()> {
    let tmp = TempDir::new()?;
    let (mut catalog, roots) = unbound(tmp.path(), 65 * MIB, MIB).await?;
    let path = tmp.path().join("files/copy");
    let mut file = File::options().write(true).open(&path)?;
    file.seek(SeekFrom::Start((3 * MIB - 3) as u64))?;
    file.write_all(&vec![77; MIB as usize])?;
    drop(file);
    let result = edits::register_with_mode(&mut catalog, &roots, true).await?;
    reconcile(&mut catalog, result).await?;
    finish_background(&mut catalog).await?;
    assert_eq!(
        catalog.db.get_have_piece_indices(&TOPIC).await?,
        (1..65).collect::<Vec<_>>()
    );

    // Change one byte in the original sample and another in a later
    // piece. Neither can retain credit after this scan restarts.
    let mut file = File::options().write(true).open(&path)?;
    for piece in [2, 25] {
        file.seek(SeekFrom::Start((piece * MIB - 3) as u64))?;
        file.write_all(&[93])?;
    }
    drop(file);
    let edited = edits::register_with_mode(&mut catalog, &roots, true).await?;
    assert!(catalog.db.get_have_piece_indices(&TOPIC).await?.is_empty());
    let run = edited.pending.as_ref().unwrap().progress().0;
    drop(edited);
    drop(catalog);

    let mut catalog = open(tmp.path()).await?;
    let resumed = edits::register_with_mode(&mut catalog, &roots, true).await?;
    assert_eq!(resumed.pending.as_ref().unwrap().progress().0, run);
    reconcile(&mut catalog, resumed).await?;
    let have = catalog.db.get_have_piece_indices(&TOPIC).await?;
    assert_eq!(
        have,
        (1..65).filter(|i| ![2, 25].contains(i)).collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn two_equal_size_hits_still_choose_the_more_complete_copy() -> Result<()> {
    let tmp = TempDir::new()?;
    let (mut catalog, roots) = unbound(tmp.path(), 65 * MIB, MIB).await?;
    let dir = tmp.path().join("files");
    let mut better = File::create(dir.join("stronger"))?;
    better.set_len((65 * MIB) as u64)?;
    better.seek(SeekFrom::Start((2 * MIB - 3) as u64))?;
    better.write_all(&vec![77; (2 * MIB) as usize])?;
    drop(better);
    let result = edits::register_with_mode(&mut catalog, &roots, true).await?;
    let stats = reconcile(&mut catalog, result).await?;
    assert_eq!(stats.candidates_checked, 2);
    assert_eq!(stats.pieces_checked, 66);
    let layout = catalog
        .db
        .get_torrent_layout(&TOPIC, TorrentVersion::V1Only, MIB)
        .await?;
    assert!(layout.files[1].disk_path.ends_with("stronger"));
    assert_eq!(
        catalog.db.get_have_piece_indices(&TOPIC).await?,
        (1..65).collect::<Vec<_>>()
    );
    assert!(Deferred::status(&catalog.db).await?.is_none());
    Ok(())
}

/// Time the foreground separately and require identical final bitmaps.
#[tokio::test]
async fn compare_new_large_matches() -> Result<()> {
    compare_new(false).await
}

/// A second file of the same length fails the aligned nonzero sample.
/// Its presence must not force a full ranking read of the winner.
#[tokio::test]
async fn compare_equal_size_miss() -> Result<()> {
    compare_new(true).await
}

async fn compare_new(with_miss: bool) -> Result<()> {
    let (bytes, length) = if cfg!(debug_assertions) {
        (65 * MIB, MIB)
    } else {
        (512 * MIB, 4 * MIB)
    };
    let mut results = Vec::new();
    for fast in [false, true] {
        let tmp = TempDir::new()?;
        let (mut catalog, roots) = unbound(tmp.path(), bytes, length).await?;
        if with_miss {
            let mut miss = File::create(tmp.path().join("files").join("miss"))?;
            miss.set_len(bytes as u64)?;
            miss.seek(SeekFrom::Start((2 * length - 3) as u64))?;
            miss.write_all(&vec![19; length as usize])?;
        }
        let result = edits::register_with_mode(&mut catalog, &roots, fast).await?;
        let start = tokio::time::Instant::now();
        let stats = reconcile(&mut catalog, result).await?;
        let foreground = start.elapsed();
        assert_eq!(stats.candidates_checked, 1 + u64::from(with_miss));
        if fast {
            assert_eq!(stats.pieces_checked, 1);
            assert_eq!(catalog.db.get_have_piece_indices(&TOPIC).await?, [2]);
            finish_background(&mut catalog).await?;
        } else {
            assert_eq!(stats.pieces_checked, (bytes / length + 1) as u32);
        }
        eprintln!(
            "{} MiB new match, same-size miss={with_miss}, fast={fast}, foreground={foreground:?}, including verification={:?}",
            bytes / MIB,
            start.elapsed()
        );
        assert!(Deferred::status(&catalog.db).await?.is_none());
        let layout = catalog
            .db
            .get_torrent_layout(&TOPIC, TorrentVersion::V1Only, length)
            .await?;
        assert!(layout.files[1].disk_path.ends_with("copy"));
        results.push(catalog.db.get_have_piece_indices(&TOPIC).await?);
    }
    assert_eq!(results[0], results[1]);
    assert_eq!(results[0].len(), (bytes / length - 2) as usize);
    Ok(())
}
