use super::*;
use btdefrag_web_types::{ActivitySnapshot, BrowsePage, LocationState};

#[tokio::test]
async fn browse_inspects_real_paths_rejects_bad_keys_and_keeps_activity_separate()
-> anyhow::Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let root = tempfile::tempdir()?;
    let path = root.path().join("copy.txt");
    std::fs::write(&path, b"copy")?;
    let id = db.upsert_managed_file(&[0xab; 32], 8).await?;
    db.upsert_file_location(id, path.to_str().unwrap(), 1, 1)
        .await?;
    db.upsert_file_location(id, root.path().join("gone").to_str().unwrap(), 2, 1)
        .await?;
    db.upsert_file_location(id, root.path().to_str().unwrap(), 3, 1)
        .await?;
    db.upsert_torrent(
        &[1; 20],
        "offline",
        16,
        0,
        &[],
        &[0; 20],
        6881,
        None,
        Some(&[2; 32]),
        TorrentVersion::Hybrid,
    )
    .await?;
    db.update_torrent_state(&[1; 20], TorrentState::Stopped)
        .await?;
    // A legacy membership can predate the stored layout. It still names the
    // original entry, even when we cannot report piece coverage for it.
    db.insert_torrent_membership(id, &[1; 20], 0, "original.txt")
        .await?;
    for i in 1..=3 {
        db.upsert_pending_magnet(
            &[i; 20],
            "magnet:?xt=urn:btih:example",
            &format!("pending {i}"),
            None,
        )
        .await?;
    }
    let server = TestServer::start(base_state(db, None).await).await;
    for query in [
        "folder=../",
        "folder=/unbounded",
        "state=unknown",
        "results=forged",
        "members=%3Cxx",
        "file=aa",
        "torrent=abc",
        "q=sha256:zzz",
        "has=bogus",
        "within=a%00b",
        "info=xyz",
    ] {
        let response = server
            .client
            .get(server.url(&format!("/api/browse?{query}")))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
    }
    let page: BrowsePage = read_json(
        server
            .client
            .get(server.url("/api/browse?view=files&q=sha256%3AAB"))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert_eq!(page.files.rows.len(), 1);
    let inspector = page.inspector.unwrap();
    assert_eq!(inspector.sources.rows.len(), 1);
    let source = &inspector.sources.rows[0];
    assert_eq!(source.path_in_torrent, "original.txt");
    assert_eq!((source.have_pieces, source.total_pieces), (0, 0));
    assert_eq!(
        inspector
            .paths
            .rows
            .into_iter()
            .map(|p| p.state)
            .collect::<Vec<_>>(),
        [
            LocationState::Present(4),
            LocationState::Missing,
            LocationState::Unavailable
        ]
    );
    let activity: ActivitySnapshot = read_json(
        server
            .client
            .get(server.url("/api/activity"))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert_eq!(
        activity.pending.iter().map(|t| &t.name).collect::<Vec<_>>(),
        ["pending 3"]
    );
    let library: BrowsePage = read_json(
        server
            .client
            .get(server.url("/api/browse"))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert_eq!(library.torrents.rows.len(), 1);
    assert_eq!(library.active.unwrap().name, "offline");
    assert!(library.members.rows.is_empty());
    Ok(())
}

#[tokio::test]
async fn browse_details_resolve_wire_aliases_and_pending_magnets_without_exposing_credentials()
-> anyhow::Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let hash = [0xaa; 20];
    db.upsert_torrent(
        &hash,
        "on disk",
        16384,
        0,
        &[vec![
            "https://user:secret@tracker.invalid/secret/announce?key=secret".into(),
            "https://tracker.invalid/another".into(),
        ]],
        &[0; 20],
        6881,
        None,
        Some(&[0xbb; 32]),
        TorrentVersion::Hybrid,
    )
    .await?;
    db.update_torrent_state(&hash, TorrentState::Registered)
        .await?;
    for n in [0xbb, 0xcc] {
        db.upsert_pending_magnet(
            &[n; 20],
            &format!(
                "magnet:?xt=urn:btih:{}&tr=https%3A%2F%2Ftracker.invalid%2Fsecret",
                hex::encode([n; 20])
            ),
            "still resolving",
            None,
        )
        .await?;
    }
    let mut state = base_state(db, None).await;
    state.extra_trackers = Some(crate::tracker::ExtraTrackers::static_trackers(vec![
        "https://public.invalid/secret/announce?passkey=secret".into(),
        "udp://backup.invalid:443/announce".into(),
    ]));
    let server = TestServer::start(state).await;
    for (n, expected) in [
        (0xaa, "on disk"),
        (0xbb, "on disk"),
        (0xcc, "still resolving"),
        (0xdd, "missing"),
    ] {
        let url = server.url(&format!(
            "/api/browse?torrent={}&info=true",
            hex::encode([n; 20])
        ));
        let raw = server
            .client
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        assert!(!raw.contains("secret") && !raw.contains("tracked_files"));
        assert!(!raw.contains("public.invalid") && !raw.contains("backup.invalid"));
        let page: BrowsePage = serde_json::from_str(&raw)?;
        assert!(page.inspector.is_none());
        assert_eq!(page.torrents.rows.len(), 1);
        if expected == "missing" {
            assert!(page.active.is_none() && page.details.is_none());
            continue;
        }
        let active = page.active.unwrap();
        assert_eq!(active.name, expected);
        let details = page.details.unwrap();
        assert_eq!(details.trackers, ["https://tracker.invalid"]);
        assert_eq!(details.configured_public_trackers, Some(2));
        if n == 0xcc {
            assert_eq!(active.state, "fetching_metadata");
            assert!(details.status_detail.is_some());
        } else {
            assert_eq!(active.info_hash, hex::encode(hash));
            assert_eq!(details.piece_length, 16384);
            assert_eq!(details.staged_pieces, 0);
        }
    }
    Ok(())
}
