use super::*;
use btdefrag_web_types::{ActivitySnapshot, BrowsePage, LocationState};

#[tokio::test]
async fn torrent_inspectors_share_live_peer_details_and_retire_closed_sockets() -> anyhow::Result<()>
{
    use crate::{
        bep::bep_0003::{
            handshake::Handshake,
            messages::{PeerCodec, PeerMessage},
        },
        swarm::{
            catalog::SeedCatalog,
            inbound::{InboundPeers, SwarmRoutes},
        },
        torrent::Metainfo,
    };
    use futures::{SinkExt, StreamExt};
    use sha1::{Digest, Sha1};
    use tokio_util::{codec::Framed, sync::CancellationToken};
    let db = OwnDb::connect_in_memory().await?;
    let routes = SwarmRoutes::default();
    let tracker = Arc::new(TrackerClient::new());
    let mut catalog = SeedCatalog::new(db.clone(), routes.clone(), [1; 20], None, tracker.clone());
    let mut state = base_state(db.clone(), None).await;
    state.downloads = Some(Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        tracker,
        routes.clone(),
        [1; 20],
        None,
    ))));
    let server = TestServer::start(state).await;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("view.torrent");
    let raw = [
        b"d4:infod6:lengthi4e4:name1:a12:piece lengthi16384e6:pieces20:".as_slice(),
        &Sha1::digest(b"data"),
        b"ee",
    ]
    .concat();
    let hash = Metainfo::parse(&raw)?.info_hash;
    std::fs::write(&path, raw)?;
    std::fs::write(dir.path().join("a"), b"data")?;
    let (tx, _rx) = mpsc::channel(32);
    catalog
        .add_torrent(path.to_str().unwrap(), dir.path().to_str(), tx)
        .await?;
    let read = |path: String| {
        let request = server.client.get(server.url(&path));
        async move {
            let response = request.send().await?.error_for_status()?;
            Ok::<_, anyhow::Error>(read_json::<serde_json::Value>(response).await)
        }
    };
    let id = hex::encode(hash);
    let live = || read(format!("/api/torrents/{id}/swarm"));
    let mut empty = live().await?;
    assert_eq!(empty["peers"], serde_json::json!([]));
    assert_eq!(empty["availability"], 0.0);
    let initial = empty.as_object_mut().unwrap().remove("history");
    assert_eq!(
        initial,
        Some(serde_json::json!({
            "uploaded": 0, "downloaded": 0,
            "last_download_at": null, "last_upload_at": null, "last_seeder_seen_at": null,
        }))
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let task = tokio::spawn(InboundPeers::new(listener, [1; 20], routes, cancel.clone()).run());
    let mut history = tokio::time::timeout(Duration::from_secs(5), async {
        let mut socket = TcpStream::connect(addr).await?;
        let remote = socket.local_addr()?.to_string();
        Handshake::new(hash, [2; 20]).write(&mut socket).await?;
        Handshake::read(&mut socket).await?;
        let mut framed = Framed::new(socket, PeerCodec::default());
        assert_eq!(framed.next().await.unwrap()?, PeerMessage::HaveAll);
        framed.send(PeerMessage::HaveAll).await?;
        framed
            .send(PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:mde1:v11:Example 1.0e".to_vec(),
            })
            .await?;
        let mut connected = loop {
            let s = live().await?;
            if s["peers"][0]["client"] == "Example 1.0"
                && s["history"]["last_seeder_seen_at"].is_string()
            {
                break s;
            }
            tokio::task::yield_now().await;
        };
        assert_eq!(connected["peers"][0]["address"], remote);
        assert_eq!(connected["seeders"], 1);
        assert_eq!(connected["availability"], 1.0);
        let update: btdefrag_web_types::SwarmUpdate = serde_json::from_value(connected.clone())?;
        assert_eq!(update.swarm.seeders, 1);
        assert!(update.history.unwrap().last_seeder_seen_at.is_some());
        let history = connected
            .as_object_mut()
            .unwrap()
            .remove("history")
            .unwrap();
        assert!(history["last_upload_at"].is_null() && history["last_download_at"].is_null());
        let detail = read(format!("/api/torrents/{id}")).await?;
        let browse = read(format!("/api/browse?torrent={id}&info=true")).await?;
        assert_eq!(detail["peer_count"], 1);
        assert_eq!(browse["active"]["peer_count"], 1);
        assert_eq!(connected, detail["swarm"]);
        assert_eq!(connected, browse["details"]["swarm"]);
        assert_eq!(
            detail["last_seeder_seen_at"],
            history["last_seeder_seen_at"]
        );
        assert_eq!(browse["details"]["history"], history);
        let closed = read(format!("/api/browse?torrent={id}")).await?;
        assert!(!closed.to_string().contains(&remote));
        drop(framed);
        loop {
            let mut now = live().await?;
            assert_eq!(
                now.as_object_mut().unwrap().remove("history").unwrap(),
                history
            );
            if now == empty {
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(history)
    })
    .await??;
    // Lifetime activity can change independently of the connection list.
    let mut transfer = crate::db::own::TorrentActivity::default();
    transfer
        .downloaded
        .record(4, "2027-01-01T00:00:01Z".parse()?);
    transfer
        .uploaded
        .record(11, "2027-01-01T00:00:02Z".parse()?);
    transfer.save(&db, &hash, &mut Default::default()).await?;
    history["downloaded"] = 4.into();
    history["uploaded"] = 11.into();
    history["last_download_at"] = "2027-01-01T00:00:01.000Z".into();
    history["last_upload_at"] = "2027-01-01T00:00:02.000Z".into();
    assert_eq!(live().await?["history"], history);
    catalog.stop_torrent(&hash).await?;
    assert!(live().await?.is_null());
    let stopped = read(format!("/api/torrents/{id}")).await?;
    assert!(stopped["swarm"].is_null());
    for (field, value) in history.as_object().unwrap() {
        assert_eq!(&stopped[field], value, "{field}");
    }
    let browse = read(format!("/api/browse?torrent={id}&info=true")).await?;
    assert_eq!(browse["details"]["history"], history);
    cancel.cancel();
    task.await??;
    Ok(())
}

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
        "prefix=/absolute/",
        "prefix=missing-slash",
        "prefix=dir/../",
        "prefix=dir//",
        "prefix=dir%00/",
        "prefix=a/&members=%3Eb/",
        "prefix=a/&members=%3Ea/b/c/",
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
