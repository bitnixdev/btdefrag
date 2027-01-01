use super::*;
use serde_json::{Value, json};

mod previous;

const TOPIC: [u8; 20] = [71; 20];

async fn fixture() -> Result<SeedCatalog> {
    let catalog = test_catalog().await;
    // The first three bytes after the prefix cannot be authenticated
    // without a neighbor. Two full pieces remain for independent checks.
    let db = &catalog.db;
    db.upsert_torrent(
        &TOPIC,
        "split",
        4,
        12,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let files = [("prefix", 1), ("body", 11)]
        .into_iter()
        .enumerate()
        .map(|(i, (name, size))| TorrentFile {
            file_index: i as i32,
            path: name.into(),
            size,
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    db.insert_torrent_files(&TOPIC, &files).await?;
    db.insert_torrent_pieces(
        &TOPIC,
        &[sha1_hash(b"abcd"), sha1_hash(b"efgh"), sha1_hash(b"ijkl")],
    )
    .await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    Ok(catalog)
}

pub(super) async fn reconcile(
    catalog: &mut SeedCatalog,
    result: ScanResult,
) -> Result<btdefrag_web_types::ScanMatching> {
    let mut pass = catalog
        .begin_reconciliation(result, &mpsc::channel(1).0)
        .await?;
    if let Some(search) = catalog.prepare_scan_search(&mut pass).await? {
        let mut evidence = search.evaluate().await?;
        catalog.apply_search(&mut pass, &mut evidence).await;
    }
    let activity = pass.activity.clone();
    let result = catalog
        .finish_scan(pass, Ok(()))
        .await?
        .reconciled()
        .await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    Ok(activity.sample().1)
}

async fn comparisons() -> Result<Vec<Value>> {
    let mut events = vec![
        json!({"state":{"inspected":false,"selected":false,"verified":false,"credited":false}}),
    ];
    for (fast, bound, exact, sample, verified) in [
        (true, false, true, true, true),
        (true, false, true, true, false),
        (true, false, true, false, true),
        (true, false, false, true, true),
        (true, true, false, false, true),
        (true, true, true, false, true),
        (false, false, false, true, true),
        (false, false, true, false, true),
    ] {
        let mut catalog = fixture().await?;
        let temp = TempDir::new()?;
        let root = temp.path().canonicalize()?;
        let path = root.join("renamed");
        let mut data = b"bcdefghijkl".to_vec();
        if !sample {
            data[3..7].fill(0);
        }
        if !verified {
            data[7..11].fill(0);
        }
        if !exact {
            data.extend(b"tail");
        }
        std::fs::write(&path, data)?;
        std::fs::write(root.join("unrelated"), b"unrelated")?;
        let roots = [root.display().to_string()];
        let result = edits::register_with_mode(&mut catalog, &roots, fast).await?;
        let id = result
            .seen_files
            .iter()
            .find(|(_, p)| p == path.to_str().unwrap())
            .unwrap()
            .0;
        let db = catalog.db.clone();
        if bound {
            db.replace_torrent_file_binding(&TOPIC, 1, id, path.to_str().unwrap(), "body")
                .await?;
            db.execute_raw(
                "CREATE TRIGGER no_rebind BEFORE UPDATE OF disk_path ON torrent_files
                BEGIN SELECT RAISE(ABORT,'existing binding rewritten'); END",
            )
            .await?;
        }
        let stats = reconcile(&mut catalog, result).await?;
        assert_eq!(stats.fast, fast);
        assert_eq!(
            stats.candidates_total,
            if fast { u64::from(exact || bound) } else { 2 }
        );
        assert_eq!(stats.candidates_checked, stats.candidates_total);
        if bound {
            assert_eq!((stats.pieces_checked, stats.pieces_total), (3, 3));
        }
        let selected = !db.get_memberships_for_file(id).await?.is_empty();
        let pieces = db.get_have_piece_indices(&TOPIC).await?;
        let credited = pieces.contains(&2);
        let expected = !fast || bound || (exact && sample);
        assert_eq!(selected, expected);
        assert_eq!(credited, expected && verified);
        assert_eq!(pieces.contains(&1), expected && sample);
        assert!(!pieces.contains(&0));
        events.push(
            json!({"action":"compare","args":[fast,bound,false,exact,sample,verified],
            "state":{"inspected":stats.candidates_total>0,"selected":selected,"verified":verified,"credited":credited}}),
        );
        if fast && !expected {
            assert!(catalog.scan_miss_cache.is_empty());
            let result = edits::register_with_mode(&mut catalog, &roots, false).await?;
            reconcile(&mut catalog, result).await?;
            assert!(db.get_have_piece_indices(&TOPIC).await?.contains(&2));
        }
    }
    Ok(events)
}

#[tokio::test]
async fn fast_misses_preserve_later_recovery_and_hits_require_piece_proofs() -> Result<()> {
    comparisons().await?;
    Ok(())
}

#[tokio::test]
async fn verified_edges_do_not_hide_an_unchecked_interior() -> Result<()> {
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    let root = TempDir::new()?;
    let dir = root.path().canonicalize()?;
    let files = [("left", "a"), ("body", "bcdefghijk"), ("right", "l")];
    db.upsert_torrent(
        &TOPIC,
        "shared",
        4,
        12,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let mut entries = Vec::new();
    for (i, (name, data)) in files.iter().enumerate() {
        std::fs::write(dir.join(name), data)?;
        entries.push(TorrentFile {
            file_index: i as i32,
            path: name.to_string(),
            size: data.len() as i64,
            disk_path: String::new(),
            is_padding: false,
        });
    }
    db.insert_torrent_files(&TOPIC, &entries).await?;
    db.insert_torrent_pieces(
        &TOPIC,
        &[sha1_hash(b"abcd"), sha1_hash(b"efgh"), sha1_hash(b"ijkl")],
    )
    .await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    let roots = [dir.display().to_string()];
    let result = edits::register_with_mode(&mut catalog, &roots, true).await?;
    for entry in &entries {
        let (id, path) = result
            .seen_files
            .iter()
            .find(|(_, path)| std::path::Path::new(path).ends_with(&entry.path))
            .unwrap();
        db.replace_torrent_file_binding(&TOPIC, entry.file_index, *id, path, &entry.path)
            .await?;
    }
    db.mark_pieces_have(&TOPIC, &[0, 2]).await?;
    db.execute_raw(
        "CREATE TRIGGER no_rebind BEFORE UPDATE OF disk_path ON torrent_files
        BEGIN SELECT RAISE(ABORT,'unchanged binding rewritten'); END",
    )
    .await?;
    let stats = reconcile(&mut catalog, result).await?;
    assert_eq!(db.get_have_piece_indices(&TOPIC).await?, [0, 1, 2]);
    assert_eq!(stats.pieces_checked, 3);
    let again = edits::register_with_mode(&mut catalog, &roots, true).await?;
    assert_eq!(reconcile(&mut catalog, again).await?.pieces_checked, 0);
    Ok(())
}

#[tokio::test]
async fn a_disappearing_upgrade_keeps_the_bound_copy_eligible_for_verification() -> Result<()> {
    for removed in [false, true] {
        let mut catalog = fixture().await?;
        let db = catalog.db.clone();
        let temp = TempDir::new()?;
        let root = temp.path().canonicalize()?;
        let incumbent = root.join("bound");
        let challenger = root.join("stronger");
        std::fs::write(&incumbent, b"bcdxxxxijkl")?;
        std::fs::write(&challenger, b"bcdefghijkl")?;
        let result =
            edits::register_with_mode(&mut catalog, &[root.display().to_string()], true).await?;
        let (id, path) = result
            .seen_files
            .iter()
            .find(|(_, p)| p.ends_with("bound"))
            .unwrap();
        db.replace_torrent_file_binding(&TOPIC, 1, *id, path, "body")
            .await?;
        let mut pass = catalog
            .begin_reconciliation(result, &mpsc::channel(1).0)
            .await?;
        let mut evidence = catalog
            .prepare_scan_search(&mut pass)
            .await?
            .unwrap()
            .evaluate()
            .await?;
        if removed {
            std::fs::remove_file(&challenger)?;
        }
        catalog.apply_search(&mut pass, &mut evidence).await;
        let result = catalog
            .finish_scan(pass, Ok(()))
            .await?
            .reconciled()
            .await?;
        assert_eq!(
            result.errors.len(),
            usize::from(removed),
            "{:?}",
            result.errors
        );
        let pieces = db.get_have_piece_indices(&TOPIC).await?;
        if removed {
            assert_eq!(pieces, [2]);
        } else {
            assert_eq!(pieces, [1, 2]);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_scan() -> Result<()> {
    let mut trace = comparisons().await?;
    trace.extend(previous::edited().await?);
    crate::bep::conformance::trace_model("bep_0003_scan", 3, trace);
    Ok(())
}

/// Run with --release -- --nocapture to exercise 2,250 v1 alignments.
/// Time just reconciliation, including SQLite, binding and final verification.
/// The small debug fixture checks the same outcome without a long hash job.
#[tokio::test]
async fn compare_reconciliation_at_scale() -> Result<()> {
    let (targets, files, length) = if cfg!(debug_assertions) {
        (32, 8, 16_384i64)
    } else {
        (2_250, 64, 262_144i64)
    };
    let size = length * 17 / 4;
    let tmp = TempDir::new()?;
    let root = tmp.path().canonicalize()?;
    let roots = [root.display().to_string()];
    // Every candidate has an exact-size target. A size filter alone
    // cannot eliminate any of these probes.
    for i in 0..files {
        std::fs::write(root.join(format!("copy-{i}")), vec![i + 1; size as usize])?;
    }
    let entries = (0..targets)
        .map(|i| TorrentFile {
            file_index: i,
            path: format!("file-{i}"),
            size: if i == 0 { size } else { length * 5 + 117 },
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    let total = entries.iter().map(|f| f.size).sum::<i64>();
    let mut hashes = vec![[99; 20]; (1 + (total - 1) / length) as usize];
    hashes[..4].fill(sha1_hash(&vec![1; length as usize]));
    for fast in [true, false] {
        let mut catalog = test_catalog().await.with_scan_workers(Some(5));
        let db = catalog.db.clone();
        db.upsert_torrent(
            &TOPIC,
            "scale",
            length,
            total,
            &[],
            &[0; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        db.insert_torrent_files(&TOPIC, &entries).await?;
        db.insert_torrent_pieces(&TOPIC, &hashes).await?;
        db.update_torrent_state(&TOPIC, TorrentState::Stopped)
            .await?;
        let result = edits::register_with_mode(&mut catalog, &roots, fast).await?;
        let start = tokio::time::Instant::now();
        let stats = reconcile(&mut catalog, result).await?;
        let elapsed = start.elapsed();
        eprintln!(
            "{targets} targets, {files} files, {length} bytes per piece, fast={fast}, {elapsed:?}"
        );
        assert_eq!(stats.candidates_checked, u64::from(files));
        assert_eq!(stats.pieces_checked as usize, hashes.len());
        assert_eq!(stats.pieces_checked, stats.pieces_total);
        assert_eq!(db.get_have_piece_indices(&TOPIC).await?, [0, 1, 2, 3]);
    }
    Ok(())
}

#[tokio::test]
async fn large_layout_rechecks_bound_paths_once_and_rejects_stale_credit() -> Result<()> {
    use crate::db::own::matching::Rechecked;
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    let temp = TempDir::new()?;
    let root = temp.path().canonicalize()?;
    // Above both early publication limits. The release fixture has the
    // measured file, piece and path counts with scaled-down payloads.
    let (slots, pieces, known) = if cfg!(debug_assertions) {
        (300, 4_800, 2)
    } else {
        (5_907, 103_242, 717)
    };
    let files = (0..slots)
        .map(|i| TorrentFile {
            file_index: i,
            path: format!("file-{i}"),
            // The large unbound slot leaves a gap between known files.
            size: if i == known - 1 {
                i64::from(pieces - (slots - 1) * 16) * 4
            } else {
                64
            },
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    db.upsert_torrent(
        &TOPIC,
        "large",
        4,
        i64::from(pieces) * 4,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    db.insert_torrent_files(&TOPIC, &files).await?;
    let hashes = vec![sha1_hash(b"good"); pieces as usize];
    db.insert_torrent_pieces(&TOPIC, &hashes).await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    // Appended tails require a known binding in fast mode.
    let mut bindings = std::collections::HashMap::new();
    for slot in (0..known - 1).chain([slots - 1]) {
        let path = root.join(format!("copy-{slot}"));
        let mut bytes = b"good".repeat(16);
        if slot == 0 {
            bytes[0..4].fill(0);
        }
        bytes.extend(slot.to_le_bytes());
        std::fs::write(&path, bytes)?;
        bindings.insert(path.display().to_string(), slot);
    }
    let roots = [root.display().to_string()];
    let result = edits::register_with_mode(&mut catalog, &roots, true).await?;
    assert_eq!(result.seen_files.len(), known as usize);
    for (id, path) in &result.seen_files {
        let slot = bindings[path];
        db.replace_torrent_file_binding(&TOPIC, slot, *id, path, &format!("file-{slot}"))
            .await?;
    }
    db.execute_raw(
        "CREATE TRIGGER once_per_topic BEFORE INSERT ON scan_refreshes
        WHEN EXISTS(SELECT 1 FROM scan_refreshes WHERE info_hash=NEW.info_hash)
        BEGIN SELECT RAISE(ABORT,'duplicate verification ticket'); END",
    )
    .await?;
    let capacity = crate::storage::capacity::IngestCapacity::configured(Some(2));
    let stale = Rechecked::evaluate(db.clone(), TOPIC, capacity)
        .await?
        .expect("background layout");
    let start = tokio::time::Instant::now();
    let stats = reconcile(&mut catalog, result).await?;
    eprintln!(
        "{slots} files, {pieces} pieces, {known} bound files, {:?}",
        start.elapsed()
    );
    assert_eq!(stats.candidates_checked, known as u64);
    assert_eq!(stats.pieces_checked, pieces as u32);
    assert_eq!(stats.pieces_total, pieces as u32);
    let expected = (1..(known - 1) * 16)
        .chain(pieces - 16..pieces)
        .collect::<Vec<_>>();
    assert_eq!(db.get_have_piece_indices(&TOPIC).await?, expected);
    assert!(stale.publish(&db).await.is_err());
    Ok(())
}

/// Separate the cost of loading the matching catalog from disk probes.
/// The single scanned copy can belong to just one of these layouts.
#[tokio::test]
async fn compare_many_registered_torrents() -> Result<()> {
    let unrelated = if cfg!(debug_assertions) { 16 } else { 2500 };
    let tmp = TempDir::new()?;
    std::fs::write(tmp.path().join("body"), b"bcdefghijkl")?;
    let roots = [tmp.path().display().to_string()];
    for fast in [false, true] {
        let mut catalog = fixture().await?;
        let db = &catalog.db;
        db.execute_raw(&format!(
            "WITH RECURSIVE ids(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM ids WHERE id<{unrelated})
             INSERT INTO torrents(info_hash,name,piece_length,total_size,state)
             SELECT CAST(printf('%020d',id) AS BLOB),'unrelated',16384,16384,'stopped' FROM ids"
        )).await?;
        db.execute_raw(
            "INSERT INTO torrent_files(info_hash,file_index,path,size)
             SELECT info_hash,0,name,total_size FROM torrents WHERE name='unrelated'",
        )
        .await?;
        db.execute_raw(&format!(
            "INSERT INTO torrent_pieces(info_hash,piece_index,sha1_hash)
             SELECT info_hash,0,X'{}' FROM torrents WHERE name='unrelated'",
            hex::encode(sha1_hash(&[17; 16384]))
        ))
        .await?;
        let scan = edits::register_with_mode(&mut catalog, &roots, fast).await?;
        let mut pass = catalog
            .begin_reconciliation(scan, &mpsc::channel(1).0)
            .await?;
        let now = tokio::time::Instant::now();
        let snapshot = catalog.scan_snapshot(&pass).await?;
        eprintln!(
            "unrelated={unrelated} fast={fast} snapshot={:?}",
            now.elapsed()
        );
        assert!(snapshot.affected(&[TOPIC].into()));
        assert_eq!(snapshot.affected(&[*b"00000000000000000001"].into()), !fast);
        let mut evidence = catalog
            .prepare_snapshot(&mut pass, snapshot)?
            .unwrap()
            .evaluate()
            .await?;
        catalog.apply_search(&mut pass, &mut evidence).await;
        let result = catalog
            .finish_scan(pass, Ok(()))
            .await?
            .reconciled()
            .await?;
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(catalog.db.get_have_piece_indices(&TOPIC).await?, [1, 2]);
    }
    Ok(())
}
