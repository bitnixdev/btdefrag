use super::*;
use btdefrag_web_types::{BrowsePage, DownloadConflict, DownloadFilesRequest};

#[tokio::test]
async fn a_closed_folder_downloads_by_prefix_without_fetching_its_members() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    db.set_setting("default_download_dir", &dir.path().to_string_lossy())
        .await?;
    let meta = crate::torrent::Metainfo::restore(
        b"d5:filesld6:lengthi3e4:pathl4:disc1:aeed6:lengthi5e4:pathl4:disc6:extras1:bee\
        d6:lengthi4e4:pathl5:disc21:ceed6:lengthi6e4:pathl4:disc1:deee\
        4:name6:bundle12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste",
        vec![],
        vec![],
    )?;
    let hash = meta.info_hash;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    let mut state = base_state(db.clone(), None).await;
    state.downloads = Some(Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        None,
    ))));
    let server = TestServer::start(state).await;
    let url = format!("/api/torrents/{}/files/download", hex::encode(hash));
    let root: BrowsePage = read_json(
        server
            .client
            .get(server.url(&format!(
                "/api/browse?torrent={}&prefix=",
                hex::encode(hash)
            )))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert!(root.members.rows.is_empty());
    let folders = root.tree.unwrap().folders;
    assert_eq!(
        (folders[0].prefix.as_str(), folders[0].available),
        ("disc/", 3)
    );
    for invalid in ["", "/", ".", "../", "disc", "disc//", "disc/../", "/disc/"] {
        let response = post_json(
            &server,
            &url,
            &serde_json::json!({
                "file_indices": [2], "prefixes": [invalid]
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{invalid:?}");
    }
    assert!(db.get_active_downloads().await?.is_empty());
    let response = post_json(
        &server,
        &url,
        &serde_json::json!({
            "prefixes": [folders[0].prefix], "excluded_prefixes": ["disc/extras/"]
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let transfers = db.get_torrent_downloading_files(&hash).await?;
    assert_eq!(
        transfers.iter().map(|d| d.file_index).collect::<Vec<_>>(),
        [0, 3]
    );
    let active = db.get_active_downloads().await?;
    for t in transfers {
        let name = if t.file_index == 0 { "a" } else { "d" };
        let output = active.iter().find(|d| d.id == t.download_id).unwrap();
        assert_eq!(
            output.target_path,
            dir.path().join("bundle/disc").join(name).to_string_lossy()
        );
    }
    // Active descendants are skipped. Repeated folder and individual choices
    // all resolve to one new original slot.
    let response = post_json(
        &server,
        &url,
        &serde_json::json!({
            "prefixes": ["disc/", "disc/extras/"], "file_indices": [1,1]
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        db.get_torrent_downloading_files(&hash)
            .await?
            .iter()
            .map(|d| d.file_index)
            .collect::<Vec<_>>(),
        [0, 1, 3]
    );
    let response = post_json(
        &server,
        &url,
        &serde_json::json!({
            "prefixes": ["disc/"]
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test]
async fn selected_slots_start_exactly_once_or_none_start() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    db.set_setting("default_download_dir", &dir.path().to_string_lossy())
        .await?;
    let meta = crate::torrent::Metainfo::restore(
        b"d5:filesld6:lengthi3e4:pathl1:aeed6:lengthi5e4:pathl1:bee\
        d6:lengthi4e4:pathl1:ceed6:lengthi6e4:pathl1:deee\
        4:name6:bundle12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste",
        vec![],
        vec![],
    )?;
    let hash = meta.info_hash;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    let linked = db.upsert_managed_file(&[0xab; 32], 6).await?;
    db.upsert_file_location(linked, dir.path().join("local").to_str().unwrap(), 1, 1)
        .await?;
    db.insert_torrent_membership(linked, &hash, 3, "d").await?;

    let mut state = base_state(db.clone(), None).await;
    state.downloads = Some(Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        None,
    ))));
    let mut events = state.events.subscribe();
    let server = TestServer::start(state).await;
    let url = format!("/api/torrents/{}/files/download", hex::encode(hash));
    for (file_indices, expected) in [
        (vec![], StatusCode::BAD_REQUEST),
        (vec![0, -1], StatusCode::BAD_REQUEST),
        (vec![0, 4], StatusCode::NOT_FOUND),
        (vec![0, 3], StatusCode::CONFLICT),
    ] {
        let response = post_json(
            &server,
            &url,
            &DownloadFilesRequest {
                file_indices,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(response.status(), expected);
        assert!(!read_json::<ActionOutcome>(response).await.ok);
        assert!(db.get_active_downloads().await?.is_empty());
    }
    assert!(events.is_empty());

    // Two clients submit the same non-contiguous selection. One wins,
    // the other must see a conflict, even though they race the same targets.
    let selection = DownloadFilesRequest {
        file_indices: vec![2, 0, 2],
        ..Default::default()
    };
    let (first, second) = tokio::join!(
        post_json(&server, &url, &selection),
        post_json(&server, &url, &selection)
    );
    let (started, stale) = if first.status().is_success() {
        (first, second)
    } else {
        (second, first)
    };
    let outcome: ActionOutcome = read_json(started).await;
    assert!(outcome.ok, "{}", outcome.message);
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    let conflict: DownloadConflict = read_json(stale).await;
    assert!(!conflict.ok);
    assert_eq!(conflict.unavailable_indices, [0, 2]);
    assert!(matches!(events.try_recv(), Ok(StateEvent::DataChanged)));
    assert!(events.is_empty());

    let mixed = post_json(
        &server,
        &url,
        &DownloadFilesRequest {
            file_indices: vec![3, 0, 1, 3],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(mixed.status(), StatusCode::CONFLICT);
    let conflict: DownloadConflict = read_json(mixed).await;
    assert_eq!(conflict.unavailable_indices, [0, 3]);
    let transfers = db.get_torrent_downloading_files(&hash).await?;
    assert_eq!(
        transfers.iter().map(|d| d.file_index).collect::<Vec<_>>(),
        [0, 2]
    );

    let browse = server.url(&format!("/api/browse?torrent={}", hex::encode(hash)));
    let page: BrowsePage = read_json(
        server
            .client
            .get(&browse)
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert!(page.availability.is_none());
    let rows = page.members.rows;
    assert_eq!(rows.len(), 4);
    for row in rows {
        match row.index {
            0 | 2 => {
                let download = row.download.unwrap();
                let transfer = transfers
                    .iter()
                    .find(|d| d.file_index == row.index)
                    .unwrap();
                assert_eq!(download.id, transfer.download_id);
                assert_eq!(download.target_size, transfer.total_size);
                assert_eq!(
                    download.target_path,
                    dir.path().join("bundle").join(row.path).to_string_lossy()
                );
            }
            1 | 3 => {
                assert!(row.download.is_none());
                assert_eq!(row.file.is_some(), row.index == 3);
            }
            other => panic!("unexpected file index {other}"),
        }
    }
    for (subset, expected) in [
        ("available", &[1][..]),
        ("linked", &[3][..]),
        ("downloading", &[0, 2][..]),
        ("unbound", &[0, 1, 2][..]),
        ("downloading&within=c", &[2][..]),
    ] {
        let page: BrowsePage = read_json(
            server
                .client
                .get(format!("{browse}&info=true&subset={subset}"))
                .send()
                .await?
                .error_for_status()?,
        )
        .await;
        assert_eq!(
            page.availability,
            Some(btdefrag_web_types::BrowseAvailability {
                linked: 1,
                downloading: 2,
                available: 1
            })
        );
        assert_eq!(
            page.members
                .rows
                .iter()
                .map(|m| m.index)
                .collect::<Vec<_>>(),
            expected,
            "{subset}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn invalid_or_overlapping_paths_do_not_create_a_partial_tree() -> anyhow::Result<()> {
    use super::super::api::download_targets;

    let dir = tempfile::tempdir()?;
    for (a, b) in [
        ("a/b", "../other"),
        ("a", "/outside"),
        ("a", "a"),
        ("a", "a/b"),
        ("a/b", "a"),
    ] {
        let result =
            download_targets(dir.path(), "bundle", vec![(0, a.into()), (1, b.into())]).await;
        assert!(result.is_err(), "{a}, {b}");
        assert!(!dir.path().join("bundle").exists());
    }

    #[cfg(unix)]
    {
        let outside = tempfile::tempdir()?;
        std::os::unix::fs::symlink(outside.path(), dir.path().join("bundle"))?;
        let result = download_targets(dir.path(), "bundle", vec![(0, "sub/child".into())]).await;
        assert!(result.is_err());
        assert!(!outside.path().join("sub").exists());
    }
    Ok(())
}
