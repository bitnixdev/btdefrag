use super::*;
use crate::db::own::discovery::{Discovery, Refresh};

// A truncated old file, a short neighbor and an incoming exact copy.
// The incoming file's first byte belongs to the neighbor's last piece.
const P: i64 = MIB / 4;
const EDGE: i32 = 260;

async fn observed(db: &OwnDb, run: &Discovery) -> Result<Value> {
    let have = db.get_have_piece_indices(&TOPIC).await?;
    assert!(have.contains(&0));
    assert_eq!(have.contains(&(EDGE + 1)), have.contains(&(EDGE + 2)));
    Ok(json!({
        "required": !run.refresh_page(None).await?.1.is_empty(),
        "pending": Deferred::status(db).await?.is_some(),
        "interior": have.contains(&(EDGE + 1)),
        "edge": have.contains(&EDGE),
        "prior": have.contains(&1),
    }))
}

async fn incoming(edge: bool) -> Result<Vec<Value>> {
    let tmp = TempDir::new()?;
    let root = tmp.path().canonicalize()?;
    let roots = [root.display().to_string()];
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    let head = vec![1; P as usize];
    let near = vec![2; P as usize - 1];
    let mut tail = vec![3; P as usize * 2 + 1];
    let mut joined = near.clone();
    joined.push(tail[0]);
    if !edge {
        tail[0] ^= 1;
    }
    std::fs::write(root.join("old"), head.repeat(2))?;
    std::fs::write(root.join("near"), near)?;
    let mut hashes = vec![sha1_hash(&head); EDGE as usize];
    let last = vec![7; P as usize];
    hashes.extend([
        sha1_hash(&joined),
        sha1_hash(&tail[1..=P as usize]),
        sha1_hash(&tail[1 + P as usize..]),
    ]);
    if edge {
        hashes.extend([[9; 20], [9; 20], sha1_hash(&last)]);
    }
    db.upsert_torrent(
        &TOPIC,
        "incoming",
        P,
        hashes.len() as i64 * P,
        &[],
        &[1; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let mut entries = vec![
        ("old", i64::from(EDGE) * P),
        ("near", P - 1),
        ("new", 2 * P + 1),
    ];
    if edge {
        entries.extend([("gap", 2 * P), ("last", P)]);
    }
    let slots = entries
        .into_iter()
        .enumerate()
        .map(|(i, (name, size))| TorrentFile {
            file_index: i as i32,
            path: name.to_string(),
            size,
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    db.insert_torrent_files(&TOPIC, &slots).await?;
    db.insert_torrent_pieces(&TOPIC, &hashes).await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    let prior = edits::register_with_mode(&mut catalog, &roots, true).await?;
    for (id, path) in &prior.seen_files {
        let slot = slots
            .iter()
            .find(|s| Path::new(path).ends_with(&s.path))
            .unwrap();
        db.replace_torrent_file_binding(&TOPIC, slot.file_index, *id, path, &slot.path)
            .await?;
    }
    db.mark_pieces_have(&TOPIC, &[0]).await?;
    reconcile(&mut catalog, prior).await?;
    let job = Deferred::next(&db).await?.expect("existing coverage");
    let stale = job
        .read(db.clone(), catalog.capacity.clone())
        .await?
        .confirm()
        .await?;

    std::fs::write(root.join("new"), tail)?;
    if edge {
        // Two separated winners must not bridge the hole between them.
        std::fs::write(root.join("last"), last)?;
    }
    let scan = edits::register_with_mode(&mut catalog, &roots, true).await?;
    let run = scan.pending.clone().unwrap();
    let mut events = vec![json!({"state":observed(&db, &run).await?})];
    let mut pass = catalog
        .begin_reconciliation(scan, &mpsc::channel(1).0)
        .await?;
    let search = catalog.prepare_scan_search(&mut pass).await?.unwrap();
    let mut evidence = search.evaluate().await?;
    catalog.apply_search(&mut pass, &mut evidence).await;
    events.push(json!({"action":"bind","args":[],"state":observed(&db, &run).await?}));
    assert!(Deferred::next(&db).await?.is_none());
    assert!(
        stale
            .publish_for(&db, &Refresh::inline(TOPIC))
            .await
            .is_err()
    );
    events.push(json!({"action":"verify","args":[false,edge],"state":observed(&db, &run).await?}));
    db.execute_raw(
        "CREATE TRIGGER no_unrelated_write BEFORE UPDATE OF have ON torrent_pieces
         WHEN OLD.piece_index<260 OR OLD.piece_index IN (263,264)
         BEGIN SELECT RAISE(ABORT,'unrelated piece rewritten'); END",
    )
    .await?;
    let activity = pass.activity.clone();
    let result = catalog.finish_scan(pass, Ok(())).await?;
    db.execute_raw("DROP TRIGGER no_unrelated_write").await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    let (_, progress) = activity.sample();
    let affected = 3 + u32::from(edge);
    assert_eq!(
        (progress.pieces_checked, progress.pieces_total),
        (affected, affected)
    );
    let have = db.get_have_piece_indices(&TOPIC).await?;
    assert_eq!(have.contains(&EDGE), edge);
    assert_eq!(have.contains(&(EDGE + 5)), edge);
    assert!(have.contains(&(EDGE + 1)) && !have.contains(&1));
    events.push(json!({"action":"verify","args":[true,edge],"state":observed(&db, &run).await?}));
    let job = Deferred::next(&db).await?.expect("prior coverage survives");
    let proof = job
        .read(db.clone(), catalog.capacity.clone())
        .await?
        .confirm()
        .await?;
    catalog.publish_background((job, Ok(proof))).await?;
    events.push(json!({"action":"finish","args":[],"state":observed(&db, &run).await?}));
    assert!(db.get_have_piece_indices(&TOPIC).await?.contains(&1));
    assert!(Deferred::status(&db).await?.is_none());
    result.reconciled().await?;
    Ok(events)
}

#[tokio::test]
async fn new_binding_verifies_only_its_own_pieces_and_the_shared_edge() -> Result<()> {
    for edge in [false, true] {
        incoming(edge).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_targeted() -> Result<()> {
    crate::bep::conformance::trace_model("bep_0003_targeted", 3, incoming(true).await?);
    Ok(())
}

/// Measure the next scan, after the background verifier has caught up.
/// Both modes must give the same answer and leave no work outstanding.
#[tokio::test]
async fn adding_a_piece_to_a_verified_library() -> Result<()> {
    use crate::storage::file_store::RegisterResult;
    use std::io::Write;
    let old = if cfg!(debug_assertions) { 4 } else { 2048 };
    let gap = 260;
    let temp = TempDir::new()?;
    let dir = temp.path().canonicalize()?;
    let prior = dir.join("prior");
    let mut data = std::fs::File::create(&prior)?;
    let mut hashes = Vec::new();
    for i in 0..old {
        let bytes = vec![1 + (i % 250) as u8; P as usize];
        hashes.push(sha1_hash(&bytes));
        data.write_all(&bytes)?;
    }
    drop(data);
    hashes.extend(std::iter::repeat_n([9; 20], gap as usize));
    let bytes = vec![255; P as usize];
    hashes.push(sha1_hash(&bytes));
    let incoming = dir.join("incoming");
    std::fs::create_dir(&incoming)?;
    std::fs::write(incoming.join("new"), bytes)?;
    let roots = [incoming.display().to_string()];
    let mut expected = (0..old).collect::<Vec<i32>>();
    for fast in [false, true] {
        let mut catalog = test_catalog().await;
        let db = catalog.db.clone();
        let RegisterResult::Registered(id) = catalog.register_file(&prior).await? else {
            panic!("new library");
        };
        db.upsert_torrent(
            &TOPIC,
            "caught up",
            P,
            hashes.len() as i64 * P,
            &[],
            &[1; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        let slots = [("prior", old), ("gap", gap), ("new", 1)]
            .into_iter()
            .enumerate()
            .map(|(i, (path, len))| TorrentFile {
                file_index: i as i32,
                path: path.to_string(),
                size: i64::from(len) * P,
                disk_path: String::new(),
                is_padding: false,
            })
            .collect::<Vec<_>>();
        db.insert_torrent_files(&TOPIC, &slots).await?;
        db.insert_torrent_pieces(&TOPIC, &hashes).await?;
        db.update_torrent_state(&TOPIC, TorrentState::Stopped)
            .await?;
        db.replace_torrent_file_binding(&TOPIC, 0, id, prior.to_str().unwrap(), "prior")
            .await?;
        db.mark_pieces_have(&TOPIC, &expected).await?;
        let scan = edits::register_with_mode(&mut catalog, &roots, fast).await?;
        let start = tokio::time::Instant::now();
        let stats = reconcile(&mut catalog, scan).await?;
        eprintln!(
            "{} MiB verified plus one new piece, fast={fast}, elapsed={:?}, pieces={}",
            i64::from(old) * P / MIB,
            start.elapsed(),
            stats.pieces_checked
        );
        assert_eq!(
            stats.pieces_checked,
            if fast { 1 } else { hashes.len() as u32 }
        );
        expected.push(old + gap);
        assert_eq!(db.get_have_piece_indices(&TOPIC).await?, expected);
        expected.pop();
        assert!(Deferred::status(&db).await?.is_none());
    }
    Ok(())
}
