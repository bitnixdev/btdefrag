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
