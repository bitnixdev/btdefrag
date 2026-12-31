use super::*;

#[tokio::test]
async fn empty_entries_require_their_own_path_even_when_empty_copies_exist() -> Result<()> {
    let mut catalog = test_catalog().await;
    let dir = TempDir::new()?;
    let root = dir.path().canonicalize()?;
    for name in ["unrelated", "another"] {
        let path = root.join(name);
        std::fs::write(&path, [])?;
        catalog.register_file(&path).await?;
    }
    std::fs::write(root.join("a"), [])?;
    let meta = Metainfo::restore(
        b"d5:filesld6:lengthi0e4:pathl1:aeed6:lengthi0e4:pathl1:bee\
        d6:lengthi5e4:pathl1:ceee4:name7:Example12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste",
        vec![],
        vec![],
    )?;
    let hash = meta.info_hash;
    catalog
        .register_metainfo(meta, None, root.to_str(), None)
        .await?;
    let layout = catalog
        .db
        .get_torrent_layout(&hash, TorrentVersion::V1Only, 16384)
        .await?;
    assert_eq!(layout.files[0].disk_path, root.join("a"));
    assert!(layout.files[1].disk_path.as_os_str().is_empty());
    assert!(catalog.db.find_unresolved_torrent_files().await?.is_empty());
    assert_eq!(catalog.reconcile_memberships().await?, 0);
    let available = catalog.db.get_torrent_inactive_files(&hash).await?;
    assert_eq!(
        available.iter().map(|f| f.file_index).collect::<Vec<_>>(),
        [1, 2]
    );
    Ok(())
}

#[tokio::test]
async fn empty_bindings_never_migrate_to_another_name_during_file_controls() -> Result<()> {
    let mut catalog = test_catalog().await;
    let dir = TempDir::new()?;
    let root = dir.path().canonicalize()?;
    let a = root.join("a");
    let b = root.join("b");
    let other = root.join("unrelated");
    for path in [&a, &b, &other] {
        std::fs::write(path, [])?;
    }
    catalog.register_file(&other).await?;
    let meta = Metainfo::restore(
        b"d5:filesld6:lengthi0e4:pathl1:aeed6:lengthi0e4:pathl1:bee\
        d6:lengthi5e4:pathl1:ceee4:name7:Example12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste",
        vec![],
        vec![],
    )?;
    let hash = meta.info_hash;
    catalog
        .register_metainfo(meta, None, root.to_str(), None)
        .await?;
    let db = catalog.db.clone();
    let layout = || db.get_torrent_layout(&hash, TorrentVersion::V1Only, 16384);
    catalog.stop_file(a.to_str().unwrap()).await?;
    assert!(db.is_torrent_file_paused(&hash, 0).await?);
    assert_eq!(layout().await?.files[0].disk_path, a);
    std::fs::rename(&other, root.join("away"))?;
    assert!(catalog.resume_file(other.to_str().unwrap()).await.is_err());
    std::fs::rename(root.join("away"), &other)?;
    catalog.resume_file(other.to_str().unwrap()).await?;
    assert!(!db.is_torrent_file_paused(&hash, 0).await?);
    let resumed = layout().await?;
    assert_eq!(resumed.files[0].disk_path, a);
    assert_eq!(resumed.files[1].disk_path, b);

    let removed = catalog
        .detach_paths(&hash, &[b.display().to_string()])
        .await?;
    assert_eq!(removed.files_detached, 1);
    let detached = layout().await?;
    assert_eq!(detached.files[0].disk_path, a);
    assert!(detached.files[1].disk_path.as_os_str().is_empty());
    std::fs::write(&a, b"changed")?;
    db.invalidate_edited_paths(&[a.display().to_string()])
        .await?;
    assert_eq!(catalog.reconcile_memberships().await?, 0);
    assert!(
        layout()
            .await?
            .files
            .iter()
            .all(|f| f.disk_path.as_os_str().is_empty())
    );
    assert_eq!(db.get_torrent_inactive_files(&hash).await?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn exact_probes_yield_between_aliases_and_stop_at_the_first_complete_copy() -> Result<()> {
    use crate::storage::resolve::CandidateReads;
    use tokio::time::{Duration, timeout};
    let catalog = test_catalog().await.with_scan_workers(Some(2));
    let capacity = &catalog.capacity;
    let dir = TempDir::new()?;
    let decoy = dir.path().join("decoy");
    let complete = dir.path().join("complete");
    let missing = dir.path().join("missing");
    std::fs::write(&decoy, [4; 16384])?;
    std::fs::write(&complete, [7; 16384])?;
    let proof = Arc::new(CandidateProof::v1(
        16384,
        16384,
        vec![sha1_hash(&[7; 16384])],
    ));
    let failures = Arc::new(CandidateReads::default());
    let first = capacity.hash().await?;
    let second = capacity.hash().await?;
    let mut search = Box::pin(proof.select_reporting(
        0,
        0,
        16384,
        vec![decoy, missing.clone(), complete.clone()],
        capacity,
        failures.clone(),
    ));
    assert!(futures::poll!(&mut search).is_pending());
    let mut queued = Box::pin(capacity.hash());
    assert!(futures::poll!(&mut queued).is_pending());
    drop(first);
    assert!(futures::poll!(&mut search).is_pending());
    let next = timeout(Duration::from_secs(3), queued).await??;
    // Even when the async caller resumes, the second probe cannot
    // begin while the queued digest and its sibling hold both slots.
    assert!(futures::poll!(&mut search).is_pending());
    assert!(!failures.incomplete());
    drop(second);
    let (i, outcome) = timeout(Duration::from_secs(3), search).await??.unwrap();
    assert_eq!(i, 2);
    assert!(outcome.is_complete() && failures.needs_retry());
    assert_eq!(failures.checks(), 3);
    let clean = Arc::new(CandidateReads::default());
    let (i, outcome) = proof
        .select_reporting(
            0,
            0,
            16384,
            vec![complete, missing],
            capacity,
            clean.clone(),
        )
        .await?
        .unwrap();
    assert_eq!(i, 0);
    assert!(outcome.is_complete() && !clean.incomplete());
    assert_eq!(clean.checks(), 1);
    drop(next);
    Ok(())
}

#[tokio::test]
async fn exact_pages_preserve_hint_order_fallback_and_stronger_late_proofs() -> Result<()> {
    use crate::db::own::hints::SeedCandidates;
    let catalog = test_catalog().await;
    let dir = TempDir::new()?;
    let size = 49152;
    let data = vec![7; size];
    let proof = Arc::new(CandidateProof::v1(
        16384,
        size as i64,
        data.chunks(16384).map(sha1_hash).collect(),
    ));
    let root = dir.path().canonicalize()?;
    let path = |n| {
        root.join(format!("alias-{n}"))
            .to_string_lossy()
            .into_owned()
    };
    let mut ids = Vec::new();
    for i in 0..150 {
        let mut bytes = data.clone();
        if i != 143 && i != 76 {
            bytes[16384..].fill(8)
        } else {
            bytes[32768..].fill(8)
        }
        std::fs::write(path(i), bytes)?;
        let id = match catalog
            .file_store
            .register_file(std::path::Path::new(&path(i)))
            .await?
        {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        ids.push(id);
    }
    let mut tx = catalog.db.begin_scan_batch().await?;
    sqlx::query("UPDATE file_locations SET verified_at='2026-01-01'")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let candidates = catalog.managed_candidates();
    let hints = SeedCandidates::from_names(HashMap::from([
        ((ids[0], path(0)), vec!["wrong".into()]),
        ((ids[149], path(149)), vec!["dir/wanted".into()]),
    ]));
    let expected = |i| {
        std::fs::canonicalize(path(i))
            .unwrap()
            .to_string_lossy()
            .into_owned()
    };
    let result = candidates
        .resolve_managed_candidate(&proof, 0, 0, size as i64, Some((&hints, "wanted")))
        .await?
        .unwrap();
    assert_eq!(result.1, expected(76));
    assert_eq!(
        result.2,
        MatchOutcome::Partial {
            verified: 2,
            total: 3
        }
    );
    // Same-sized aliases can change in place between registrations.
    for i in [0, 76, 143, 149] {
        std::fs::write(path(i), &data)?;
    }
    for (target, winner) in [("wanted", 149), ("other", 0)] {
        let hit = candidates
            .resolve_managed_candidate(&proof, 0, 0, size as i64, Some((&hints, target)))
            .await?
            .unwrap();
        assert_eq!(hit.1, expected(winner));
        assert!(hit.2.is_complete());
    }
    let tiny = Arc::new(CandidateProof::v1(131072, 131072, vec![[7; 20]]));
    assert!(
        candidates
            .resolve_managed_candidate(&tiny, 0, 0, size as i64, None)
            .await?
            .is_none()
    );
    let fallback = candidates
        .resolve_managed_candidate(&tiny, 0, 0, size as i64, Some((&hints, "wanted")))
        .await?
        .unwrap();
    assert_eq!(fallback.1, expected(149));
    assert_eq!(fallback.2, MatchOutcome::Unverifiable);
    Ok(())
}

#[tokio::test]
async fn catalog_scans_and_imports_share_hash_capacity_but_hits_and_probes_progress() -> Result<()>
{
    use futures::StreamExt;
    use tokio::time::{Duration, timeout};
    let catalog = test_catalog().await.with_scan_workers(Some(1));
    let root = TempDir::new()?;
    let cached = root.path().join("existing");
    let new = root.path().join("added");
    let import = root.path().join("attachment");
    std::fs::write(&cached, [7; 16384])?;
    std::fs::write(&new, [8; 16384])?;
    std::fs::write(&import, [9; 16384])?;
    catalog.register_file(&cached).await?;
    let slot = catalog.capacity.hash().await?;
    let (progress, _) = tokio::sync::mpsc::channel(1);
    let scan = catalog.directory_scan();
    let limit = Duration::from_secs(4);
    let hit = timeout(
        limit,
        scan.scan_directories(&[cached.display().to_string()], false, &progress),
    )
    .await??;
    assert_eq!(hit.files_skipped, 1);
    let proof = Arc::new(CandidateProof::v1(
        16384,
        32768,
        vec![sha1_hash(&[7; 16384]); 2],
    ));
    let found = timeout(
        limit,
        catalog
            .managed_candidates()
            .resolve_non_exact_batch(&proof, &[(0, 0, 32768)]),
    )
    .await??;
    assert_eq!(found[&0].2.verified_pieces(), 1);

    let dirs = [new.display().to_string()];
    let mut added = Box::pin(scan.scan_directories(&dirs, false, &progress));
    let mut pages = catalog
        .directory_scan()
        .import(vec![import.display().to_string()])?;
    tokio::select! {
        _=&mut added=>panic!("scan bypassed the shared slot"),
        _=pages.next()=>panic!("import bypassed the shared slot"),
        _=tokio::time::sleep(Duration::from_millis(100))=>{}
    }
    drop(slot);
    let (done, page) = timeout(limit, async { tokio::join!(added, pages.next()) }).await?;
    assert_eq!(done?.files_registered, 1);
    assert_eq!(page.unwrap()?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn non_exact_pages_preserve_rank_alias_order_and_cross_size_hits() -> Result<()> {
    let catalog = test_catalog().await;
    let dir = TempDir::new()?;
    let piece = 16384;
    let bytes: Vec<u8> = (1..=7).flat_map(|b| vec![b; piece]).collect();
    let proof = Arc::new(CandidateProof::v1(
        piece as i64,
        bytes.len() as i64,
        bytes.chunks(piece).map(sha1_hash).collect(),
    ));
    let targets = [
        (0, 0, 4 * piece as i64),
        (1, 4 * piece as i64, 3 * piece as i64),
    ];
    // More aliases than one page, followed by distinct contents of the
    // same size and a better match whose size is exact for target 1.
    for i in 0..140 {
        let path = dir.path().join(format!("alias-{i}"));
        std::fs::write(&path, &bytes[..piece])?;
        catalog.file_store.register_file(&path).await?;
    }
    for (label, data) in [
        ("second", &bytes[4 * piece..6 * piece]),
        ("strong", &bytes[..3 * piece]),
        ("strong-copy", &bytes[..3 * piece]),
    ] {
        let path = dir.path().join(label);
        std::fs::write(&path, data)?;
        catalog.file_store.register_file(&path).await?;
    }
    let ordered = catalog
        .db
        .find_managed_files_in_size_range(piece as i64, 4 * piece as i64)
        .await?;
    assert_eq!(ordered.len(), 143);
    let expected = ordered.iter().find(|c| c.size == 3 * piece as i64).unwrap();
    let mut previous = None;
    for workers in [1, 2, 4] {
        let reads = Arc::new(crate::storage::resolve::CandidateReads::default());
        let found = super::super::candidates::resolve(
            &catalog.db,
            &proof,
            &targets,
            workers,
            &catalog.capacity,
            crate::db::own::candidates::Scope::Current,
            reads.clone(),
        )
        .await?;
        assert!(reads.checks() >= ordered.len() as u64);
        assert!(reads.bytes() > 0);
        let work = (reads.checks(), reads.bytes());
        assert_eq!(*previous.get_or_insert(work), work);
        assert_eq!(found.len(), 2);
        assert_eq!(
            found[&0],
            (
                expected.file_id,
                expected.disk_path.clone(),
                MatchOutcome::Partial {
                    verified: 3,
                    total: 4
                }
            )
        );
        assert_eq!(
            PathBuf::from(&found[&1].1),
            dir.path().join("second").canonicalize()?
        );
        assert_eq!(
            found[&1].2,
            MatchOutcome::Partial {
                verified: 2,
                total: 3
            }
        );
    }
    Ok(())
}

/// Warm-cache CPU comparison, not a storage or end-to-end ingest benchmark.
#[tokio::test]
#[ignore = "manual release candidate throughput sweep"]
async fn non_exact_throughput() -> Result<()> {
    let catalog = test_catalog().await;
    let dir = TempDir::new()?;
    let piece = 256 * 1024;
    let size = 4 * 1024 * 1024;
    let bytes = vec![7u8; size + piece];
    let proof = Arc::new(CandidateProof::v1(
        piece as i64,
        bytes.len() as i64,
        bytes.chunks(piece).map(sha1_hash).collect(),
    ));
    let targets = [(0, 0, bytes.len() as i64)];
    let miss = dir.path().join("miss");
    std::fs::write(&miss, vec![9u8; size])?;
    for i in 0..128 {
        let path = dir.path().join(i.to_string());
        std::fs::hard_link(&miss, &path)?;
        catalog.file_store.register_file(&path).await?;
    }
    let hit = dir.path().join("hit");
    std::fs::write(&hit, &bytes[..size])?;
    catalog.file_store.register_file(&hit).await?;
    for workers in [1, 2, 2, 1, 1, 2] {
        let start = std::time::Instant::now();
        let found = super::super::candidates::resolve(
            &catalog.db,
            &proof,
            &targets,
            workers,
            &catalog.capacity,
            crate::db::own::candidates::Scope::Current,
            Arc::default(),
        )
        .await?;
        let seconds = start.elapsed().as_secs_f64();
        assert_eq!(PathBuf::from(&found[&0].1), hit.canonicalize()?);
        assert_eq!(found[&0].2.verified_pieces(), 16);
        eprintln!(
            "workers={workers} candidate_MiB_s={:.1} wall_ms={:.1}",
            129.0 * 4.0 / seconds,
            seconds * 1000.
        );
    }
    Ok(())
}
