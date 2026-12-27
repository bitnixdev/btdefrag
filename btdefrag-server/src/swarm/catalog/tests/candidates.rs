use super::*;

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
    for workers in [1, 2, 4] {
        let found = super::super::candidates::resolve(
            &catalog.db,
            &proof,
            &targets,
            workers,
            crate::db::own::candidates::Scope::Current,
            Arc::default(),
        )
        .await?;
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
