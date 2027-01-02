mod browse;
mod downloads;
mod ingest;
mod openapi;
mod uploads;

use std::sync::Arc;
use std::time::Duration;

use btdefrag_web_types::{
    ActionOutcome, AddMagnetOutcome, AddMagnetRequest, DashboardSnapshot, ScanDirectoryRequest,
    TorrentDetailSnapshot, TrackerListSettingsOutcome, TrackerListSettingsSnapshot,
    UpdateTrackerListSettingsRequest, UploadTorrentOutcome,
};
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast, mpsc};

use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::db::own::{OwnDb, TorrentState};
use crate::storage::layout::TorrentFile;
use crate::swarm::catalog::DetachResult;
use crate::swarm::commands::{Command, CommandQueue, FileRef};
use crate::swarm::downloads::Downloads;
use crate::tracker::TrackerClient;

use super::events::{EventTx, StateEvent};
use super::{AppState, ScanTracker, routes_with_scans};

struct TestServer {
    addr: std::net::SocketAddr,
    client: Client,
    events: EventTx,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start(state: AppState) -> Self {
        Self::with_scans(state, ScanTracker::default()).await
    }

    async fn with_scans(state: AppState, tracker: ScanTracker) -> Self {
        let events = state.events.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = routes_with_scans(state, tracker);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            addr,
            client: Client::new(),
            events,
            task,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    async fn raw_get(&self, target: &str) -> String {
        let mut stream = TcpStream::connect(self.addr).await.unwrap();
        let req = format!(
            "GET {target} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            self.addr
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut buf = String::new();
        stream.read_to_string(&mut buf).await.unwrap();
        buf
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn post_json<T: serde::Serialize>(
    server: &TestServer,
    path: &str,
    body: &T,
) -> reqwest::Response {
    server
        .client
        .post(server.url(path))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(body).unwrap())
        .send()
        .await
        .unwrap()
}

async fn read_json<T: DeserializeOwned>(resp: reqwest::Response) -> T {
    let bytes = resp.bytes().await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn base_state(db: OwnDb, ui_dir: Option<std::path::PathBuf>) -> AppState {
    let (events, _) = broadcast::channel(4);
    AppState {
        db,
        events,
        command_tx: None,
        downloads: None,
        pending_magnets: None,
        extra_trackers: None,
        ui_dir,
    }
}

#[tokio::test]
async fn unfinished_runs_page_independently_of_the_live_scan_and_survive_reopen()
-> anyhow::Result<()> {
    use btdefrag_web_types::{LibraryPage, ScanRootIssue, ScanRunPage};
    let dir = tempfile::tempdir()?;
    let database = dir.path().join("own.db");
    let db = OwnDb::connect(&database).await?;
    let mut ids = Vec::new();
    for i in 0..10 {
        let root = dir.path().join(format!("dir-{i}"));
        std::fs::create_dir(&root)?;
        let run = db
            .discovery(&[root.display().to_string()], i % 2 == 0)
            .await?;
        ids.push(run.progress().0);
    }
    let mut pending = db.interrupted_scans().await?;
    let stale = pending.remove(0);
    let first = pending.remove(0);
    std::fs::remove_dir(dir.path().join("dir-1"))?;
    assert!(first.reopen().await.is_err());
    let replacement = db
        .discovery(&[dir.path().join("dir-0").display().to_string()], true)
        .await?;
    std::fs::remove_dir(dir.path().join("dir-0"))?;
    assert!(stale.reopen().await.is_err());
    assert_eq!(replacement.progress().0, ids[0]);
    let filtered = db.unfinished_scans(None, Some(ids[1])).await?;
    assert_eq!(filtered.runs[0].recovery_issue, None);
    assert_eq!(filtered.runs[1].id, ids[2]);
    drop((replacement, pending, db));
    let db = OwnDb::connect(&database).await?;
    let server = TestServer::start(base_state(db, None).await).await;
    let dashboard: DashboardSnapshot = read_json(
        server
            .client
            .get(server.url("/api/dashboard"))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    let library: LibraryPage = read_json(
        server
            .client
            .get(server.url("/api/library"))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert!(dashboard.scan.is_none());
    assert_eq!(dashboard.unfinished_scans, library.unfinished_scans);
    let mut page: ScanRunPage = read_json(
        server
            .client
            .get(server.url("/api/scans"))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert_eq!(page, dashboard.unfinished_scans);
    assert_eq!(
        page.runs[1].recovery_issue,
        Some(ScanRootIssue::Unavailable)
    );
    let mut seen = Vec::new();
    loop {
        assert!(page.runs.len() <= 4);
        for run in page.runs {
            assert_eq!(run.include_dotfiles, seen.len() % 2 == 0);
            assert!(
                run.discovery_pending && !run.registration_pending && !run.verification_pending
            );
            seen.push(run.id);
        }
        let Some(after) = page.next else { break };
        assert_eq!(seen.last(), Some(&after));
        page = read_json(
            server
                .client
                .get(server.url(&format!("/api/scans?after={after}")))
                .send()
                .await?
                .error_for_status()?,
        )
        .await;
        let dashboard: DashboardSnapshot = read_json(
            server
                .client
                .get(server.url(&format!("/api/dashboard?compact=true&scan_after={after}")))
                .send()
                .await?
                .error_for_status()?,
        )
        .await;
        let library: LibraryPage = read_json(
            server
                .client
                .get(server.url(&format!("/api/library?q=music&scan_after={after}")))
                .send()
                .await?
                .error_for_status()?,
        )
        .await;
        assert_eq!(page, dashboard.unfinished_scans);
        assert_eq!(page, library.unfinished_scans);
    }
    assert_eq!(seen, ids);
    Ok(())
}

#[tokio::test]
async fn pause_scan_during_progress_backpressure_keeps_verified_sharing_live() -> anyhow::Result<()>
{
    use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
    use sha1::{Digest, Sha1};
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    std::fs::write(root.join("existing"), [1; 16384])?;
    let db = OwnDb::connect_in_memory().await?;
    let routes = SwarmRoutes::default();
    let mut catalog = SeedCatalog::new(
        db.clone(),
        routes.clone(),
        [1; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .http_seeding(true);
    let mut raw = b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    raw.extend(Sha1::digest([1; 16384]));
    raw.extend(b"ee");
    let meta = crate::torrent::Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    catalog.register_metainfo(meta, None, None, None).await?;
    let paths = vec![root.display().to_string()];
    catalog.attach_paths(&topic, &paths).await?;
    assert!(routes.http_seed(&topic).await.is_some());
    std::fs::write(root.join("new"), [3; 8192])?;
    let mut state = base_state(db.clone(), None).await;
    let (tx, rx) = CommandQueue::channel(8);
    state.command_tx = Some(tx.clone());
    let actor = SeedingLoop::new(catalog, rx, state.events.clone());
    let task = tokio::spawn(actor.run());
    let server = TestServer::start(state).await;
    // Hold the registration-complete sample behind Walking + the initial tick.
    let (progress_tx, progress) = mpsc::channel(2);
    let (reply, done) = tokio::sync::oneshot::channel();
    tx.send(Command::Scan {
        paths,
        include_dotfiles: false,
        fast: false,
        include_paths: false,
        progress_tx,
        reply,
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while db.count_managed_files().await.unwrap() != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let active = db.unfinished_scans(None, None).await?.runs.remove(0);
    let endpoint = |lease| server.url(&format!("/api/scans/{}/pause?lease={lease}", active.id));
    assert_eq!(
        server
            .client
            .post(endpoint(active.lease + 1))
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    server
        .client
        .post(endpoint(active.lease))
        .send()
        .await?
        .error_for_status()?;
    let err = tokio::time::timeout(Duration::from_secs(3), done)
        .await??
        .err()
        .unwrap();
    assert_eq!(
        err.downcast_ref::<crate::storage::scan::ScanStop>(),
        Some(&crate::storage::scan::ScanStop::Pause)
    );
    assert!(db.unfinished_scans(None, None).await?.runs[0].paused);
    assert!(db.interrupted_scans().await?.is_empty());
    assert!(routes.http_seed(&topic).await.is_some());
    assert_eq!(db.count_have_pieces(&topic).await?.0, 1);
    assert_eq!(
        server
            .client
            .post(endpoint(active.lease))
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let paused = db.unfinished_scans(None, None).await?.runs.remove(0);
    let cancel = |lease| server.url(&format!("/api/scans/{}/cancel?lease={lease}", paused.id));
    assert_eq!(
        server
            .client
            .post(cancel(active.lease))
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    server
        .client
        .post(cancel(paused.lease))
        .send()
        .await?
        .error_for_status()?;
    assert!(db.unfinished_scans(None, None).await?.runs.is_empty());
    assert!(db.saved_scan(paused.id, paused.lease).await?.is_none());
    assert_eq!(db.count_managed_files().await?, 2);
    assert!(routes.http_seed(&topic).await.is_some());
    drop((progress, server, tx));
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    Ok(())
}

#[tokio::test]
async fn resume_scan_validates_every_root_without_rewalking_or_recreating_a_run()
-> anyhow::Result<()> {
    use crate::swarm::{catalog::SeedCatalog, command_loop::SeedingLoop, inbound::SwarmRoutes};
    use futures::TryStreamExt;
    let dir = tempfile::tempdir()?;
    let first = dir.path().join("one");
    let second = dir.path().join("two");
    let offline = dir.path().join("offline");
    std::fs::create_dir(&first)?;
    std::fs::create_dir(&second)?;
    std::fs::write(first.join(".hidden"), b"first")?;
    std::fs::write(second.join("file"), b"second")?;
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    let db = OwnDb::new(pool.clone());
    let run = db
        .discovery(
            &[first.display().to_string(), second.display().to_string()],
            true,
        )
        .await?;
    assert_eq!(run.start().1.try_collect::<Vec<_>>().await?.len(), 2);
    sqlx::query("UPDATE scan_observations SET failures=4,terminal_error='offline'")
        .execute(&pool)
        .await?;
    std::fs::write(first.join("late"), b"not in saved walk")?;
    std::fs::rename(&second, &offline)?;
    std::fs::create_dir(&second)?;
    let checkpoint = db.unfinished_scans(None, None).await?.runs.remove(0);
    let mut state = base_state(db.clone(), None).await;
    let (tx, rx) = CommandQueue::channel(8);
    state.command_tx = Some(tx);
    let actor = SeedingLoop::new(
        SeedCatalog::new(
            db.clone(),
            SwarmRoutes::default(),
            [2; 20],
            None,
            Arc::new(TrackerClient::new()),
        ),
        rx,
        state.events.clone(),
    );
    let task = tokio::spawn(actor.run());
    let server = TestServer::start(state).await;
    let endpoint = |lease| {
        server.url(&format!(
            "/api/scans/{}/resume?lease={lease}&retry_reads=true",
            checkpoint.id
        ))
    };
    assert_eq!(
        server
            .client
            .post(endpoint(checkpoint.lease + 1))
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    for phase in ["error", "done"] {
        server
            .client
            .post(endpoint(checkpoint.lease))
            .send()
            .await?
            .error_for_status()?;
        let status = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let dash: DashboardSnapshot = read_json(
                    server
                        .client
                        .get(server.url("/api/dashboard"))
                        .send()
                        .await
                        .unwrap()
                        .error_for_status()
                        .unwrap(),
                )
                .await;
                if let Some(scan) = dash.scan
                    && !scan.active
                {
                    break scan;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        assert_eq!(status.phase, phase, "{status:?}");
        assert_eq!(status.pipeline.unwrap().run_id, Some(checkpoint.id));
        if phase == "error" {
            assert!(db.unfinished_scans(None, None).await?.runs[0].exhausted_reads);
            assert_eq!(db.count_managed_files().await?, 0);
            assert_eq!(
                db.unfinished_scans(None, None).await?.runs[0].recovery_issue,
                Some(btdefrag_web_types::ScanRootIssue::Changed)
            );
            std::fs::remove_dir(&second)?;
            std::fs::rename(&offline, &second)?;
        } else {
            assert_eq!(status.files_registered, 2);
        }
    }
    assert!(db.interrupted_scans().await?.is_empty());
    assert_eq!(
        server
            .client
            .post(endpoint(checkpoint.lease))
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    drop(server);
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    Ok(())
}

#[tokio::test]
async fn dashboard_empty_and_populated() {
    let db = OwnDb::connect_in_memory().await.unwrap();
    let server = TestServer::start(base_state(db.clone(), None).await).await;

    let empty: DashboardSnapshot = read_json(
        server
            .client
            .get(server.url("/api/dashboard"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(empty.stats.managed_files, 0);
    assert_eq!(empty.stats.tracked_torrents, 0);
    assert_eq!(empty.stats.seeding_torrents, 0);
    assert_eq!(empty.stats.active_downloads, 0);
    assert_eq!(empty.stats.paused_files, 0);
    assert!(empty.torrents.is_empty());
    assert!(empty.files.is_empty());
    assert!(empty.downloads.is_empty());

    let hash = [0x11u8; 20];
    let hex_hash = hex::encode(hash);
    db.upsert_torrent(
        &hash,
        "alpha",
        16384,
        32768,
        &[vec!["http://tracker.example/announce".to_string()]],
        &[0u8; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await
    .unwrap();
    db.insert_torrent_pieces(&hash, &[[1u8; 20], [2u8; 20]])
        .await
        .unwrap();
    db.mark_pieces_have(&hash, &[0]).await.unwrap();
    db.update_torrent_state(&hash, TorrentState::Seeding)
        .await
        .unwrap();
    let mf = db.upsert_managed_file(&[0xaa; 32], 1234).await.unwrap();
    db.upsert_file_location(mf, "/data/alpha.bin", 1, 1)
        .await
        .unwrap();
    db.insert_torrent_membership(mf, &hash, 0, "alpha.bin")
        .await
        .unwrap();

    let populated: DashboardSnapshot = read_json(
        server
            .client
            .get(server.url("/api/dashboard"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(populated.stats.managed_files, 1);
    assert_eq!(populated.stats.tracked_torrents, 1);
    assert_eq!(populated.stats.seeding_torrents, 1);
    assert_eq!(populated.stats.active_downloads, 0);
    assert_eq!(populated.stats.paused_files, 0);
    assert_eq!(populated.torrents.len(), 1);
    assert_eq!(populated.torrents[0].info_hash, hex_hash);
    assert_eq!(populated.torrents[0].have_pieces, 1);
    assert_eq!(populated.torrents[0].total_pieces, 2);
    assert_eq!(populated.torrents[0].contributing_files, 1);
    assert_eq!(populated.files.len(), 1);
    assert_eq!(populated.files[0].id, mf);
    assert_eq!(populated.files[0].sha256, "aa".repeat(32));
    assert_eq!(populated.files[0].size, 1234);
    assert!(!populated.files[0].paused);
    assert_eq!(populated.files[0].paths, vec!["/data/alpha.bin"]);
    assert_eq!(populated.files[0].torrents[0].info_hash, hex_hash);
    assert_eq!(populated.files[0].torrents[0].state, "seeding");
    assert!(populated.downloads.is_empty());
}

#[tokio::test]
async fn file_identity_spans_locations_and_swarms_without_inferring_disk_state_from_pieces()
-> anyhow::Result<()> {
    use btdefrag_web_types::{FileDetailSnapshot, LocationState};
    let db = OwnDb::connect_in_memory().await?;
    let server = TestServer::start(base_state(db.clone(), None).await).await;
    let dir = tempfile::tempdir()?;
    let id = db.upsert_managed_file(&[0xab; 32], 32768).await?;
    for (i, size) in [Some(32768), Some(512), Some(0), None]
        .into_iter()
        .enumerate()
    {
        let path = dir.path().join(format!("{i}.bin"));
        if let Some(len) = size {
            std::fs::write(&path, vec![1u8; len])?;
        }
        db.upsert_file_location(id, path.to_str().unwrap(), 100 + i as i64, 1)
            .await?;
    }
    let loose = db.upsert_managed_file(&[0xcd; 32], 128).await?;
    db.upsert_file_location(loose, "/media/unmatched.bin", 300, 1)
        .await?;
    for (topic, count) in [(1u8, 1usize), (2, 2)] {
        let hash = [topic; 20];
        db.upsert_torrent(
            &hash,
            &format!("release-{topic}"),
            16384,
            32768,
            &[],
            &[0; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        db.insert_torrent_files(
            &hash,
            &[TorrentFile {
                file_index: 0,
                path: "video.bin".into(),
                size: 32768,
                disk_path: dir.path().join("0.bin").display().to_string(),
                is_padding: false,
            }],
        )
        .await?;
        db.insert_torrent_membership(id, &hash, 0, "video.bin")
            .await?;
        db.insert_torrent_pieces(&hash, &[[1; 20], [2; 20]]).await?;
        db.mark_pieces_have(&hash, &[0, 1][..count]).await?;
        db.update_peer_count(&hash, i32::from(topic)).await?;
        db.add_torrent_uploaded(&hash, u32::from(topic) * 1024)
            .await?;
    }
    let library: btdefrag_web_types::LibraryPage = read_json(
        server
            .client
            .get(server.url("/api/library?folder=/media/"))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert!(
        matches!(&library.entries[..],[btdefrag_web_types::LibraryEntry::File{sha256,swarms:0,..}] if sha256==&"cd".repeat(32))
    );
    let detail: FileDetailSnapshot = read_json(
        server
            .client
            .get(server.url(&format!("/api/files/{}", "AB".repeat(32))))
            .send()
            .await?
            .error_for_status()?,
    )
    .await;
    assert_eq!(detail.file.sha256, "ab".repeat(32));
    assert_eq!(
        detail
            .file
            .torrents
            .iter()
            .map(|t| (
                t.info_hash.clone(),
                t.have_pieces,
                t.total_pieces,
                t.peer_count,
                t.uploaded
            ))
            .collect::<Vec<_>>(),
        [
            ("01".repeat(20), 1, 2, 1, 1024),
            ("02".repeat(20), 2, 2, 2, 2048)
        ]
    );
    assert_eq!(detail.locations.len(), 4);
    for expected in [
        LocationState::Present(32768),
        LocationState::Present(512),
        LocationState::Present(0),
        LocationState::Missing,
    ] {
        assert!(detail.locations.iter().any(|l| l.state == expected));
    }
    for (hash, status) in [
        ("ab".repeat(20), StatusCode::BAD_REQUEST),
        ("zz".repeat(32), StatusCode::BAD_REQUEST),
        ("ef".repeat(32), StatusCode::NOT_FOUND),
    ] {
        assert_eq!(
            server
                .client
                .get(server.url(&format!("/api/files/{hash}")))
                .send()
                .await?
                .status(),
            status
        );
    }
    Ok(())
}

#[tokio::test]
async fn torrent_detail_v2_alignment_and_errors() {
    let db = OwnDb::connect_in_memory().await.unwrap();
    let server = TestServer::start(base_state(db.clone(), None).await).await;

    // Invalid hash -> 400
    let bad = server
        .client
        .get(server.url("/api/torrents/not-a-hash"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    let outcome: ActionOutcome = read_json(bad).await;
    assert!(!outcome.ok);

    // Missing torrent -> 404
    let missing_hash = hex::encode([0x99u8; 20]);
    let missing = server
        .client
        .get(server.url(&format!("/api/torrents/{missing_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    // V2 torrent: file 0 is 100 bytes (piece 0), file 1 must align to piece 1 (offset 16384).
    let hash = [0x22u8; 20];
    let hex_hash = hex::encode(hash);
    let piece_len = 16384i64;
    db.upsert_torrent(
        &hash,
        "v2-pack",
        piece_len,
        200,
        &[
            vec!["http://t1.example".to_string()],
            vec!["http://t2.example".to_string()],
        ],
        &[0u8; 20],
        6881,
        None,
        Some(&[0x33u8; 32]),
        TorrentVersion::V2Only,
    )
    .await
    .unwrap();
    db.insert_torrent_files(
        &hash,
        &[
            TorrentFile {
                file_index: 0,
                path: "first.bin".to_string(),
                size: 100,
                disk_path: "/data/first.bin".to_string(),
                is_padding: false,
            },
            TorrentFile {
                file_index: 1,
                path: "second.bin".to_string(),
                size: 100,
                disk_path: "/data/second.bin".to_string(),
                is_padding: false,
            },
            TorrentFile {
                file_index: 2,
                path: "available.bin".to_string(),
                size: 50,
                disk_path: String::new(),
                is_padding: false,
            },
        ],
    )
    .await
    .unwrap();
    db.insert_torrent_pieces(&hash, &[[1u8; 20], [2u8; 20], [3u8; 20]])
        .await
        .unwrap();
    // Mark piece 1 (belonging to file 1 after v2 alignment) as have=1.
    db.mark_pieces_have(&hash, &[1]).await.unwrap();

    let mf0 = db.upsert_managed_file(&[0x01; 32], 100).await.unwrap();
    let mf1 = db.upsert_managed_file(&[0x02; 32], 100).await.unwrap();
    db.upsert_file_location(mf0, "/data/first.bin", 1, 1)
        .await
        .unwrap();
    db.upsert_file_location(mf1, "/data/second.bin", 2, 1)
        .await
        .unwrap();
    db.insert_torrent_membership(mf0, &hash, 0, "first.bin")
        .await
        .unwrap();
    db.insert_torrent_membership(mf1, &hash, 1, "second.bin")
        .await
        .unwrap();

    let detail: TorrentDetailSnapshot = read_json(
        server
            .client
            .get(server.url(&format!("/api/torrents/{hex_hash}")))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(
        detail.trackers,
        vec!["http://t1.example", "http://t2.example"]
    );
    assert_eq!(detail.have_pieces, 1);
    assert_eq!(detail.total_pieces, 3);
    assert_eq!(detail.tracked_files.len(), 2);
    assert_eq!(detail.tracked_files[0].file_id, mf0);
    assert_eq!(detail.tracked_files[0].file_index, 0);
    assert_eq!(detail.tracked_files[0].have_pieces, 0);
    assert_eq!(detail.tracked_files[0].total_pieces, 1);
    assert_eq!(detail.tracked_files[1].file_id, mf1);
    assert_eq!(detail.tracked_files[1].file_index, 1);
    assert_eq!(detail.tracked_files[1].have_pieces, 1);
    assert_eq!(detail.tracked_files[1].total_pieces, 1);
    assert_eq!(detail.inactive_files.len(), 1);
    assert_eq!(detail.inactive_files[0].file_index, 2);
}

#[tokio::test]
async fn scan_only_reads_and_invalidations_preserve_legacy_clients() -> anyhow::Result<()> {
    let tracker = ScanTracker::default();
    let db = OwnDb::connect_in_memory().await?;
    let server = TestServer::with_scans(base_state(db, None).await, tracker.clone()).await;
    let status = || server.client.get(server.url("/api/scans/status")).send();
    assert!(
        read_json::<Option<btdefrag_web_types::ScanStatusSummary>>(
            status().await?.error_for_status()?
        )
        .await
        .is_none()
    );
    tracker.try_start("/incoming".into()).unwrap();
    let mut old = server.client.get(server.url("/api/events")).send().await?;
    let mut new = server
        .client
        .get(server.url("/api/events?scan_progress=true"))
        .send()
        .await?;
    server.events.send(StateEvent::ScanProgress)?;
    for (response, kind) in [(&mut old, "data_changed"), (&mut new, "scan_progress")] {
        let bytes = tokio::time::timeout(Duration::from_secs(2), response.chunk())
            .await??
            .unwrap();
        assert_eq!(bytes, format!("event: {kind}\ndata: {{}}\n\n"));
    }
    let scan: btdefrag_web_types::ScanStatusSummary =
        read_json(status().await?.error_for_status()?).await;
    assert!(scan.active);
    assert_eq!(scan.path, "/incoming");
    server.events.send(StateEvent::DataChanged)?;
    let bytes = tokio::time::timeout(Duration::from_secs(2), new.chunk())
        .await??
        .unwrap();
    assert!(bytes.starts_with(b"event: data_changed"));
    Ok(())
}

#[tokio::test]
async fn events_sse_emits_data_changed_and_survives_lag() {
    let db = OwnDb::connect_in_memory().await.unwrap();
    let server = TestServer::start(base_state(db, None).await).await;

    let mut resp = server
        .client
        .get(server.url("/api/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(reqwest::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/event-stream"
    );
    assert_eq!(
        resp.headers()
            .get(reqwest::header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap(),
        "no-cache"
    );

    // Yield briefly so the server task subscribes to the broadcast channel.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 1. Overflow channel capacity (4) to force RecvError::Lagged.
    for _ in 0..16 {
        let _ = server.events.send(StateEvent::DataChanged);
    }

    let first_chunk = tokio::time::timeout(Duration::from_secs(2), resp.chunk())
        .await
        .expect("timed out waiting for SSE lag event")
        .unwrap()
        .expect("stream closed on lag instead of emitting data_changed");
    assert_eq!(
        std::str::from_utf8(&first_chunk).unwrap(),
        "event: data_changed\ndata: {}\n\n"
    );

    // 2. Verify stream stays open and emits subsequent normal events.
    let _ = server.events.send(StateEvent::DataChanged);
    let next_chunk = tokio::time::timeout(Duration::from_secs(2), resp.chunk())
        .await
        .expect("timed out waiting for follow-up SSE event")
        .unwrap()
        .expect("stream closed after lag");
    assert!(
        std::str::from_utf8(&next_chunk)
            .unwrap()
            .contains("event: data_changed\ndata: {}\n\n")
    );
}

#[tokio::test]
async fn mutations_handle_unavailable_and_success_and_errors() {
    let db = OwnDb::connect_in_memory().await.unwrap();
    let hash = [0x44u8; 20];
    let hex_hash = hex::encode(hash);
    let mf = db.upsert_managed_file(&[0x55; 32], 10).await.unwrap();
    db.upsert_file_location(mf, "/data/a.bin", 1, 1)
        .await
        .unwrap();
    let mf_no_paths = db.upsert_managed_file(&[0x66; 32], 10).await.unwrap();

    // Unavailable command_tx and downloads -> 503 on all 4 mutations.
    let unavail = TestServer::start(base_state(db.clone(), None).await).await;
    for (method, path) in [
        ("POST", format!("/api/files/{mf}/detach")),
        ("DELETE", format!("/api/files/{mf}")),
        (
            "POST",
            format!("/api/torrents/{hex_hash}/files/{mf}/detach"),
        ),
        ("POST", format!("/api/torrents/{hex_hash}/files/0/download")),
    ] {
        let req = match method {
            "POST" => unavail.client.post(unavail.url(&path)),
            "DELETE" => unavail.client.delete(unavail.url(&path)),
            _ => unreachable!(),
        };
        let resp = req.send().await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{method} {path}"
        );
        let body: ActionOutcome = read_json(resp).await;
        assert!(!body.ok);
    }

    // With command_tx wired -> test success, missing file (404), empty paths (400), bad hash (400).
    let (cmd_tx, mut cmd_rx) = CommandQueue::channel(8);
    let (events, _) = broadcast::channel(8);
    let mut events_rx = events.subscribe();
    let state = AppState {
        db: db.clone(),
        events,
        command_tx: Some(cmd_tx),
        downloads: None,
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    };
    let server = TestServer::start(state).await;

    let responder = tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            match cmd {
                Command::DetachPaths {
                    info_hash,
                    paths,
                    reply,
                } => {
                    assert_eq!(paths, vec!["/data/a.bin"]);
                    let count = if info_hash.is_some() { 1 } else { 2 };
                    let _ = reply.send(Ok(DetachResult {
                        files_detached: count,
                        pieces_have: 0,
                        pieces_total: 0,
                        state: "registered".to_string(),
                    }));
                }
                Command::UnregisterFile { file, reply } => match file {
                    FileRef::Id(id) if id == mf => {
                        let _ = reply.send(Ok((true, format!("id {id}"))));
                    }
                    FileRef::Id(id) => {
                        let _ = reply.send(Ok((false, format!("id {id}"))));
                    }
                    _ => {}
                },
                _ => panic!("unexpected command"),
            }
        }
    });

    // POST /api/files/{id}/detach success
    let r = server
        .client
        .post(server.url(&format!("/api/files/{mf}/detach")))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let body: ActionOutcome = read_json(r).await;
    assert!(body.ok);
    assert!(events_rx.try_recv().is_ok());

    // Missing file -> 404
    let r = server
        .client
        .post(server.url("/api/files/999999/detach"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    // File with no paths -> 400
    let r = server
        .client
        .post(server.url(&format!("/api/files/{mf_no_paths}/detach")))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // POST /api/torrents/{hash}/files/{id}/detach bad hash -> 400
    let r = server
        .client
        .post(server.url(&format!("/api/torrents/bad/files/{mf}/detach")))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // POST /api/torrents/{hash}/files/{id}/detach success
    let r = server
        .client
        .post(server.url(&format!("/api/torrents/{hex_hash}/files/{mf}/detach")))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert!(read_json::<ActionOutcome>(r).await.ok);

    // DELETE /api/files/{id} success and missing -> 404
    let r = server
        .client
        .delete(server.url(&format!("/api/files/{mf}")))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert!(read_json::<ActionOutcome>(r).await.ok);

    let r = server
        .client
        .delete(server.url("/api/files/999999"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    drop(server);
    responder.await.unwrap();
}

#[tokio::test]
async fn authenticated_files_are_downloadable_while_catalog_is_busy() -> anyhow::Result<()> {
    use crate::swarm::{
        catalog::SeedCatalog, command_loop::SeedingLoop, commands::RegistrationGate,
    };
    use tokio::sync::oneshot;
    let dir = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    db.set_setting("default_download_dir", &dir.path().to_string_lossy())
        .await?;
    let trackers = Arc::new(TrackerClient::new());
    let mut state = base_state(db.clone(), None).await;
    let (tx, rx) = CommandQueue::channel(8);
    let mut events = state.events.subscribe();
    let catalog = SeedCatalog::new(
        db.clone(),
        Default::default(),
        [1; 20],
        None,
        trackers.clone(),
    );
    let actor = tokio::spawn(SeedingLoop::new(catalog, rx, state.events.clone()).run());
    state.downloads = Some(Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        trackers,
        Default::default(),
        [1; 20],
        None,
    ))));
    let server = TestServer::start(state).await;

    // Hold an earlier command at its first progress send. No local matching
    // can run until the permit is released.
    let (progress_tx, _progress) = mpsc::channel(1);
    let held = progress_tx.clone().reserve_owned().await.unwrap();
    let (reply, _blocked) = tx.manifest_reply().await;
    tx.send(Command::AddTorrent {
        torrent_path: dir.path().join("absent.torrent").display().to_string(),
        data_directory: None,
        progress_tx,
        reply,
    })
    .await
    .unwrap();

    let info = b"d5:filesld6:lengthi3e4:pathl1:aeed6:lengthi5e4:pathl1:beee\
        4:name6:bundle12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste";
    let meta = crate::torrent::Metainfo::restore(info, vec![], vec![])?;
    let hash = meta.info_hash;
    let hex = hex::encode(hash);
    db.upsert_pending_magnet(
        &hash,
        &format!("magnet:?xt=urn:btih:{hex}"),
        "pending",
        None,
    )
    .await?;
    let (reply, mut matching) = tx.manifest_reply().await;
    tx.send(Command::RegisterMetainfo {
        meta: Box::new(meta),
        data_directory: None,
        preferred_topic: None,
        gate: RegistrationGate::new(),
        reply,
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), events.recv()).await??;
    let path = format!("/api/torrents/{hex}");
    for phase in [TorrentState::Registered, TorrentState::Verifying] {
        if phase == TorrentState::Verifying {
            db.update_torrent_state(&hash, phase).await?;
        }
        let detail: TorrentDetailSnapshot =
            read_json(server.client.get(server.url(&path)).send().await?).await;
        assert_eq!(detail.state, phase.as_str());
        assert_eq!(
            (detail.total_size, detail.piece_length, detail.total_pieces),
            (8, 16384, 1)
        );
        assert_eq!(detail.inactive_files.len(), 2);
        assert_eq!(detail.inactive_files[1].path_in_torrent, "b");
        let dashboard: DashboardSnapshot = read_json(
            server
                .client
                .get(server.url("/api/dashboard"))
                .send()
                .await?,
        )
        .await;
        assert_eq!(dashboard.torrents.len(), 1);
        assert_eq!(dashboard.torrents[0].state, phase.as_str());
    }
    let outcome: ActionOutcome = read_json(
        server
            .client
            .post(server.url(&format!("{path}/files/1/download")))
            .send()
            .await?,
    )
    .await;
    assert!(outcome.ok, "{}", outcome.message);
    let downloads = db.get_torrent_downloading_files(&hash).await?;
    assert_eq!(downloads.len(), 1);
    assert_eq!(downloads[0].file_index, 1);
    assert!(matches!(
        matching.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), matching).await???;
    drop(tx);
    actor.await?;
    Ok(())
}

#[tokio::test]
async fn download_dir_precedence_prefers_torrent_over_default() {
    let dir = tempfile::TempDir::new().unwrap();
    let db_path = dir.path().join("test.db");
    let default_dir = dir.path().join("default");
    let specific_dir = dir.path().join("specific");
    std::fs::create_dir_all(&default_dir).unwrap();
    std::fs::create_dir_all(&specific_dir).unwrap();

    let db = OwnDb::connect(&db_path).await.unwrap();
    let hash_default = [0x77u8; 20];
    let hash_specific = [0x88u8; 20];

    for (hash, name) in [
        (hash_default, "use-default"),
        (hash_specific, "use-specific"),
    ] {
        db.upsert_torrent(
            &hash,
            name,
            16384,
            100,
            &[],
            &[0u8; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();
        db.insert_torrent_files(
            &hash,
            &[TorrentFile {
                file_index: 0,
                path: "sub/file.bin".to_string(),
                size: 100,
                disk_path: String::new(),
                is_padding: false,
            }],
        )
        .await
        .unwrap();
    }

    // Set torrent-specific download_dir via a separate SQLite connection on the same file.
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db_path.display()))
        .await
        .unwrap();
    sqlx::query("UPDATE torrents SET download_dir = ?1 WHERE info_hash = ?2")
        .bind(specific_dir.to_string_lossy().as_ref())
        .bind(&hash_specific[..])
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let downloads = Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [0; 20],
        std::num::NonZeroU16::new(6881),
    )));
    let (events, _) = broadcast::channel(4);
    let server = TestServer::start(AppState {
        db: db.clone(),
        events,
        command_tx: None,
        downloads: Some(downloads),
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    // Invalid hash -> 400
    let r = server
        .client
        .post(server.url("/api/torrents/bad/files/0/download"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // No default_download_dir and no torrent-specific dir -> 400
    let r = server
        .client
        .post(server.url(&format!(
            "/api/torrents/{}/files/0/download",
            hex::encode(hash_default)
        )))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let body: ActionOutcome = read_json(r).await;
    assert!(!body.ok);
    assert!(body.message.contains("download directory"));

    // Configure default_download_dir; torrent-specific must still win for hash_specific.
    db.set_setting("default_download_dir", &default_dir.to_string_lossy())
        .await
        .unwrap();

    // start_downloads_from_db will fail because our synthetic row has no info_dict,
    // which happens AFTER resolving download_dir and creating the parent directory.
    let _ = server
        .client
        .post(server.url(&format!(
            "/api/torrents/{}/files/0/download",
            hex::encode(hash_specific)
        )))
        .send()
        .await
        .unwrap();
    assert!(specific_dir.join("use-specific").join("sub").is_dir());
    assert!(!default_dir.join("use-specific").exists());

    let _ = server
        .client
        .post(server.url(&format!(
            "/api/torrents/{}/files/0/download",
            hex::encode(hash_default)
        )))
        .send()
        .await
        .unwrap();
    assert!(default_dir.join("use-default").join("sub").is_dir());
}

#[tokio::test]
async fn asset_serving_ui_dir_unbundled_and_security() {
    let db = OwnDb::connect_in_memory().await.unwrap();

    // 1. Old routes always return 404 even when UI is unbundled.
    let unbundled = TestServer::start(base_state(db.clone(), None).await).await;
    for old_route in ["/api/stats", "/api/torrents", "/api/files"] {
        let resp = unbundled
            .client
            .get(unbundled.url(old_route))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{old_route}");
    }

    // Only assert 503 when build did not embed BTDEFRAG_UI_DIST.
    if option_env!("BTDEFRAG_UI_DIST").is_none() {
        let resp = unbundled
            .client
            .get(unbundled.url("/"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = resp.text().await.unwrap();
        assert!(body.contains("BTDEFRAG_UI_DIST"));
    }

    // 2. --ui-dir serving with SPA fallback, MIME types, ETag 304, traversal rejection.
    let dir = tempfile::TempDir::new().unwrap();
    let ui_root = dir.path().join("dist");
    std::fs::create_dir_all(ui_root.join("snippets/foo")).unwrap();
    std::fs::write(ui_root.join("index.html"), "<html>ui</html>").unwrap();
    std::fs::write(ui_root.join("app.js"), "export default 1;").unwrap();
    std::fs::write(ui_root.join("app_bg.wasm"), b"\0asm\x01\0\0\0").unwrap();
    std::fs::write(ui_root.join("snippets/foo/bar.js"), "export const x = 2;").unwrap();
    std::fs::write(ui_root.join("Inter-Regular.ttf"), b"fontdata").unwrap();
    let outside_secret = dir.path().join("secret.txt");
    std::fs::write(&outside_secret, "top-secret").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside_secret, ui_root.join("escape.txt")).unwrap();

    let server = TestServer::start(base_state(db, Some(ui_root)).await).await;

    // Every bookmarked page must survive a direct load.
    for path in [
        "/",
        "/files",
        "/files/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "/torrents",
        "/torrents/0123456789abcdef0123456789abcdef01234567",
    ] {
        let resp = server.client.get(server.url(path)).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(
            resp.headers().get(reqwest::header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        assert_eq!(
            resp.headers().get(reqwest::header::CACHE_CONTROL).unwrap(),
            "no-cache"
        );
        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_eq!(resp.text().await.unwrap(), "<html>ui</html>");

        let reval = server
            .client
            .get(server.url(path))
            .header(reqwest::header::IF_NONE_MATCH, &etag)
            .send()
            .await
            .unwrap();
        assert_eq!(reval.status(), StatusCode::NOT_MODIFIED);
    }

    // MIME types & Cache-Control: no-cache
    for (path, expected_mime) in [
        ("/app.js", "application/javascript; charset=utf-8"),
        ("/app_bg.wasm", "application/wasm"),
        (
            "/snippets/foo/bar.js",
            "application/javascript; charset=utf-8",
        ),
        ("/Inter-Regular.ttf", "font/ttf"),
    ] {
        let resp = server.client.get(server.url(path)).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(
            resp.headers().get(reqwest::header::CONTENT_TYPE).unwrap(),
            expected_mime,
            "{path}"
        );
        assert_eq!(
            resp.headers().get(reqwest::header::CACHE_CONTROL).unwrap(),
            "no-cache",
            "{path}"
        );
    }

    // Path traversal & escaping symlink rejected with 400 or 404.
    for target in [
        "/snippets/../../secret.txt",
        "/snippets/..%2f..%2fsecret.txt",
        "/%2fetc/passwd",
        "/snippets%5c..%5csecret.txt",
        "/escape.txt",
    ] {
        let raw = server.raw_get(target).await;
        let status_line = raw.lines().next().unwrap_or("");
        assert!(
            status_line.contains("400") || status_line.contains("404"),
            "expected 400/404 for {target}, got: {status_line}"
        );
        assert!(!raw.contains("top-secret"), "leaked secret for {target}");
    }

    // Unknown static file -> 404
    let missing = server
        .client
        .get(server.url("/does-not-exist.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn dashboard_and_detail_recover_superseded_downloads_on_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("legacy.db");
    let db = OwnDb::connect(&path).await?;
    for topic in 1..=4 {
        let hash = [topic; 20];
        db.upsert_torrent(
            &hash,
            "release",
            16384,
            100,
            &[],
            &[0; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        db.insert_torrent_files(
            &hash,
            &[TorrentFile {
                file_index: 0,
                path: "release.iso".into(),
                size: 100,
                disk_path: String::new(),
                is_padding: false,
            }],
        )
        .await?;
    }
    // Older binaries created a fresh row on retry. Same filename and size
    // across other sources must not hide their independent downloads.
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", path.display())).await?;
    for (topic, state, verified) in [
        (1u8, "failed", 0),
        (2, "cancelled", 91),
        (3, "downloading", 11),
        (4, "downloading", 21),
        (2, "downloading", 78),
    ] {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO downloads(target_path,target_size,state,bytes_verified)
            VALUES ('/data/release.iso',100,?,?) RETURNING id",
        )
        .bind(state)
        .bind(verified)
        .fetch_one(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO download_sources(download_id,info_hash,file_index,file_offset_in_torrent)
            VALUES (?,?,0,0)",
        )
        .bind(id)
        .bind([topic; 20].as_slice())
        .execute(&pool)
        .await?;
    }
    drop(db);
    let db = OwnDb::connect(&path).await?;
    let mut state = base_state(db.clone(), None).await;
    state.downloads = Some(Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [0; 20],
        std::num::NonZeroU16::new(6881),
    ))));
    let server = TestServer::start(state).await;
    for stale in ["cancelled", "failed"] {
        sqlx::query("UPDATE downloads SET state=? WHERE id=2")
            .bind(stale)
            .execute(&pool)
            .await?;
        let dashboard: DashboardSnapshot = read_json(
            server
                .client
                .get(server.url("/api/dashboard"))
                .send()
                .await?
                .error_for_status()?,
        )
        .await;
        let mut ids: Vec<_> = dashboard.downloads.iter().map(|d| d.download_id).collect();
        ids.sort_unstable();
        assert_eq!(ids, [1, 3, 4, 5]);
        assert_eq!(dashboard.stats.active_downloads, 3);
        let detail: TorrentDetailSnapshot = read_json(
            server
                .client
                .get(server.url(&format!("/api/torrents/{}", hex::encode([2; 20]))))
                .send()
                .await?
                .error_for_status()?,
        )
        .await;
        assert_eq!(detail.downloading_files.len(), 1);
        assert_eq!(detail.downloading_files[0].download_id, 5);
        assert_eq!(detail.downloading_files[0].bytes_verified, 78);
        assert!(detail.inactive_files.is_empty());
    }
    assert_eq!(db.get_active_downloads().await?.len(), 5);
    // Cancelling the replacement must not make the failed attempt resumable again.
    assert!(db.cancel_resumable_download(5).await?);
    let fresh = db
        .create_download(
            "/data/release.iso",
            100,
            &[crate::db::own::DownloadInput {
                info_hash: [2; 20],
                file_index: 0,
                file_offset: 0,
                torrent: None,
                direct: None,
            }],
        )
        .await?;
    assert!(fresh > 5);
    Ok(())
}

#[tokio::test]
async fn dashboard_and_detail_report_paused_files_and_downloads() {
    let dir = tempfile::TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");
    let db = OwnDb::connect(&db_path).await.unwrap();

    let hash = [0x51u8; 20];
    let hex_hash = hex::encode(hash);
    db.upsert_torrent(
        &hash,
        "beta",
        16384,
        100,
        &[],
        &[0u8; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await
    .unwrap();
    db.insert_torrent_files(
        &hash,
        &[
            TorrentFile {
                file_index: 0,
                path: "paused.bin".to_string(),
                size: 50,
                disk_path: "/data/paused.bin".to_string(),
                is_padding: false,
            },
            TorrentFile {
                file_index: 1,
                path: "incoming.bin".to_string(),
                size: 50,
                disk_path: String::new(),
                is_padding: false,
            },
        ],
    )
    .await
    .unwrap();
    let mf = db.upsert_managed_file(&[0x52; 32], 50).await.unwrap();
    db.upsert_file_location(mf, "/data/paused.bin", 1, 1)
        .await
        .unwrap();
    db.insert_torrent_membership(mf, &hash, 0, "paused.bin")
        .await
        .unwrap();

    // Mark file paused and insert a downloading row + source row.
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db_path.display()))
        .await
        .unwrap();
    sqlx::query("UPDATE managed_files SET paused = 1 WHERE id = ?1")
        .bind(mf)
        .execute(&pool)
        .await
        .unwrap();
    let dl_id: i64 = sqlx::query_scalar(
        "INSERT INTO downloads (target_path, target_size, state, bytes_downloaded, bytes_verified)
         VALUES ('/tmp/incoming.bin', 50, 'downloading', 20, 10) RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO download_sources (download_id, info_hash, file_index, file_offset_in_torrent)
         VALUES (?1, ?2, 1, 50)",
    )
    .bind(dl_id)
    .bind(&hash[..])
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    let downloads = Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [0; 20],
        std::num::NonZeroU16::new(6881),
    )));
    let (events, _) = broadcast::channel(4);
    let server = TestServer::start(AppState {
        db,
        events,
        command_tx: None,
        downloads: Some(downloads),
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    let dash: DashboardSnapshot = read_json(
        server
            .client
            .get(server.url("/api/dashboard"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(dash.stats.paused_files, 1);
    assert_eq!(dash.stats.active_downloads, 1);
    assert!(dash.files[0].paused);
    assert_eq!(dash.downloads.len(), 1);
    assert_eq!(dash.downloads[0].download_id, dl_id);
    assert_eq!(dash.downloads[0].state, "downloading");
    assert_eq!(dash.downloads[0].bytes_downloaded, 20);
    assert_eq!(dash.downloads[0].bytes_verified, 10);
    let progress = dash.torrents[0].download_progress.as_ref().unwrap();
    assert_eq!((progress.bytes_verified, progress.total_bytes), (10, 50));
    assert_eq!(dash.downloads[0].peers_connected, 0);

    let detail: TorrentDetailSnapshot = read_json(
        server
            .client
            .get(server.url(&format!("/api/torrents/{hex_hash}")))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(detail.tracked_files.len(), 1);
    assert!(detail.tracked_files[0].paused);
    assert_eq!(detail.downloading_files.len(), 1);
    assert_eq!(detail.downloading_files[0].download_id, dl_id);
    assert_eq!(detail.downloading_files[0].state, "downloading");
    assert_eq!(detail.downloading_files[0].peers_connected, 0);
}

#[tokio::test]
async fn transfer_control_routes_handle_validation_unavailable_and_dispatch() {
    use sha1::{Digest, Sha1};

    let dir = tempfile::TempDir::new().unwrap();
    let db_path = dir.path().join("ctrl.db");
    let db = OwnDb::connect(&db_path).await.unwrap();
    let hash = [0x61u8; 20];
    let hex_hash = hex::encode(hash);
    let mf = db.upsert_managed_file(&[0x62; 32], 12).await.unwrap();
    db.upsert_file_location(mf, "/data/share.bin", 1, 1)
        .await
        .unwrap();
    let mf_no_paths = db.upsert_managed_file(&[0x63; 32], 12).await.unwrap();

    // Unavailable services -> 503 across new mutation endpoints.
    let unavail = TestServer::start(base_state(db.clone(), None).await).await;
    let r = post_json(
        &unavail,
        "/api/torrents/magnet",
        &AddMagnetRequest {
            uri: "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_string(),
            data_directory: None,
        },
    )
    .await;
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!read_json::<AddMagnetOutcome>(r).await.ok);

    let r = unavail
        .client
        .post(unavail.url("/api/torrents/upload"))
        .body(vec![1u8, 2, 3])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!read_json::<UploadTorrentOutcome>(r).await.ok);

    for path in [
        format!("/api/torrents/{hex_hash}/start"),
        format!("/api/torrents/{hex_hash}/stop"),
        format!("/api/files/{mf}/pause"),
        format!("/api/files/{mf}/resume"),
        "/api/downloads/1/cancel".to_string(),
    ] {
        let r = unavail
            .client
            .post(unavail.url(&path))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert!(!read_json::<ActionOutcome>(r).await.ok);
    }

    // Wire command_tx + downloads to verify validation, error mapping, and dispatch.
    let (cmd_tx, mut cmd_rx) = CommandQueue::channel(16);
    let downloads = Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [0; 20],
        std::num::NonZeroU16::new(6881),
    )));
    let (events, _) = broadcast::channel(16);
    let mut events_rx = events.subscribe();
    let pending_magnets = Arc::new(crate::swarm::pending_magnets::PendingMagnets::new(
        db.clone(),
        crate::swarm::magnet::MagnetLookup::new(
            Default::default(),
            Arc::new(TrackerClient::new()),
            [0; 20],
            std::num::NonZeroU16::new(6881),
        ),
        cmd_tx.clone(),
        events.clone(),
    ));
    let server = TestServer::start(AppState {
        db: db.clone(),
        events,
        command_tx: Some(cmd_tx),
        downloads: Some(downloads),
        pending_magnets: Some(pending_magnets),
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    let piece_hash: [u8; 20] = Sha1::digest(b"hello world!").into();
    let info = [
        b"d6:lengthi12e4:name9:hello.bin12:piece lengthi16384e6:pieces20:".as_slice(),
        &piece_hash,
        b"e",
    ]
    .concat();
    let expected_ih = hex::encode(Sha1::digest(&info));
    let torrent_bytes = [b"d4:info".as_slice(), &info, b"e"].concat();
    let expected_ih_for_task = expected_ih.clone();

    let responder = tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            match cmd {
                Command::AddTorrent {
                    torrent_path,
                    data_directory,
                    progress_tx,
                    reply,
                } => {
                    assert!(std::path::Path::new(&torrent_path).is_file());
                    assert_eq!(data_directory.as_deref(), Some("/custom/data"));
                    let _ = progress_tx.try_send(Default::default());
                    let _ = reply.send(Ok(crate::swarm::catalog::AddTorrentResult {
                        info_hash: expected_ih_for_task.clone(),
                        name: "hello.bin".to_string(),
                        pieces_total: 1,
                        pieces_have: 0,
                        state: "registered".to_string(),
                    }));
                }
                Command::StartTorrent { info_hash, reply } => {
                    assert_eq!(info_hash, hash);
                    let _ = reply.send(Ok(()));
                }
                Command::StopTorrent { info_hash, reply } => {
                    assert_eq!(info_hash, hash);
                    let _ = reply.send(Ok(()));
                }
                Command::StopFile { disk_path, reply } => {
                    assert_eq!(disk_path, "/data/share.bin");
                    let _ = reply.send(Ok(vec![hex_hash.clone()]));
                }
                Command::ResumeFile { disk_path, reply } => {
                    assert_eq!(disk_path, "/data/share.bin");
                    let _ = reply.send(Ok(vec![hex_hash.clone()]));
                }
                _ => panic!("unexpected command"),
            }
        }
    });

    // POST /api/torrents/magnet validation errors -> 400
    for uri in [
        "",
        "   ",
        "http://example.com/file.torrent",
        "magnet:?xt=urn:btih:not-valid",
    ] {
        let r = post_json(
            &server,
            "/api/torrents/magnet",
            &AddMagnetRequest {
                uri: uri.to_string(),
                data_directory: None,
            },
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "uri={uri:?}");
        assert!(!read_json::<AddMagnetOutcome>(r).await.ok);
    }

    // Valid magnet returns immediately in fetching_metadata state, surfaces on dashboard + detail,
    // and can be cancelled via DELETE /api/magnets/{hash}.
    db.set_setting("default_download_dir", "/configured/data")
        .await
        .unwrap();
    let magnet_hash = "0123456789abcdef0123456789abcdef01234567";
    let r = post_json(
        &server,
        "/api/torrents/magnet",
        &AddMagnetRequest {
            uri: format!(
                "magnet:?xt=urn:btih:{magnet_hash}&dn=Async+Test&tr=https://secret@tracker.test/pass/announce?k=1"
            ),
            data_directory: None,
        },
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let body: AddMagnetOutcome = read_json(r).await;
    assert!(body.ok);
    assert_eq!(body.info_hash.as_deref(), Some(magnet_hash));
    assert_eq!(body.state.as_deref(), Some("fetching_metadata"));
    let pending = db
        .get_pending_magnet(&hex::decode(magnet_hash).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.data_directory.as_deref(), Some("/configured/data"));

    let dash: DashboardSnapshot = read_json(
        server
            .client
            .get(server.url("/api/dashboard"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(dash.stats.resolving_magnets, 1);
    assert!(dash.torrents.iter().any(|t| t.info_hash == magnet_hash
        && t.state == "fetching_metadata"
        && t.name == "Async Test"));

    let detail: TorrentDetailSnapshot = read_json(
        server
            .client
            .get(server.url(&format!("/api/torrents/{magnet_hash}")))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(detail.state, "fetching_metadata");
    assert_eq!(detail.trackers, vec!["https://tracker.test".to_owned()]);

    let del = server
        .client
        .delete(server.url(&format!("/api/magnets/{magnet_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
    assert!(read_json::<ActionOutcome>(del).await.ok);

    let missing = server
        .client
        .get(server.url(&format!("/api/torrents/{magnet_hash}")))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    // Registered torrent with credential-bearing tracker URLs redacts passkeys in detail API,
    // and a hybrid torrent stored under v1 hash is also reachable via its truncated v2 wire hash.
    use serde_bencode::value::Value::{Bytes as BBytes, Dict as BDict, Int as BInt, List as BList};
    use sha2::Sha256;
    let payload = [0x42u8; 16384];
    let root = Sha256::digest(payload).to_vec();
    let v1_piece = Sha1::digest(payload).to_vec();
    let leaf = BDict(
        [
            (b"length".to_vec(), BInt(16384)),
            (b"pieces root".to_vec(), BBytes(root)),
        ]
        .into(),
    );
    let mut tree = std::collections::HashMap::new();
    tree.insert(b"secret.bin".to_vec(), BDict([(Vec::new(), leaf)].into()));
    let hybrid_info = serde_bencode::to_bytes(&BDict(
        [
            (b"file tree".to_vec(), BDict(tree)),
            (
                b"files".to_vec(),
                BList(vec![BDict(
                    [
                        (b"length".to_vec(), BInt(16384)),
                        (
                            b"path".to_vec(),
                            BList(vec![BBytes(b"secret.bin".to_vec())]),
                        ),
                    ]
                    .into(),
                )]),
            ),
            (b"meta version".to_vec(), BInt(2)),
            (b"name".to_vec(), BBytes(b"hybrid-secret".to_vec())),
            (b"piece length".to_vec(), BInt(16384)),
            (b"pieces".to_vec(), BBytes(v1_piece)),
        ]
        .into(),
    ))
    .unwrap();
    let hybrid_meta = crate::torrent::Metainfo::restore(
        &hybrid_info,
        Vec::new(),
        vec![vec![
            "https://user:secret@private.tracker.test:8443/passkey123/announce?k=xyz".to_string(),
        ]],
    )
    .unwrap();
    let v1_hash = hybrid_meta.info_hash;
    let v2_wire_hex = hex::encode(&hybrid_meta.v2().unwrap().identity_bytes()[..20]);
    db.register_torrent(&hybrid_meta, &[1; 20], None)
        .await
        .unwrap();
    db.update_torrent_state(&v1_hash, TorrentState::Registered)
        .await
        .unwrap();
    db.add_torrent_uploaded(&v1_hash, 37).await.unwrap();
    let history = db
        .torrent_history(&hex::decode(&v2_wire_hex).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(history.uploaded, 37);
    let hybrid_detail: TorrentDetailSnapshot = read_json(
        server
            .client
            .get(server.url(&format!("/api/torrents/{v2_wire_hex}")))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(hybrid_detail.info_hash, hex::encode(v1_hash));
    assert_eq!(hybrid_detail.uploaded, history.uploaded);
    assert_eq!(hybrid_detail.last_upload_at, history.last_upload_at);
    assert!(hybrid_detail.last_upload_at.is_some());
    assert_eq!(hybrid_detail.name, "hybrid-secret");
    assert_eq!(
        hybrid_detail.trackers,
        vec!["https://private.tracker.test:8443".to_owned()]
    );

    // POST /api/torrents/upload: empty -> 400, garbage -> 400, valid bencode -> 200
    let r = server
        .client
        .post(server.url("/api/torrents/upload"))
        .body(Vec::<u8>::new())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert!(!read_json::<UploadTorrentOutcome>(r).await.ok);

    let r = server
        .client
        .post(server.url("/api/torrents/upload"))
        .body(b"not a torrent".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert!(!read_json::<UploadTorrentOutcome>(r).await.ok);

    let r = server
        .client
        .post(server.url("/api/torrents/upload?data_directory=/custom/data"))
        .body(torrent_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let up: UploadTorrentOutcome = read_json(r).await;
    assert!(up.ok);
    assert_eq!(up.info_hash.as_deref(), Some(expected_ih.as_str()));
    assert_eq!(up.name.as_deref(), Some("hello.bin"));
    assert_eq!(up.state.as_deref(), Some("registered"));
    assert_eq!(up.pieces_have, Some(0));
    assert_eq!(up.pieces_total, Some(1));
    assert!(events_rx.try_recv().is_ok());

    // Start/Stop torrent: bad hash -> 400, valid -> 200
    for suffix in ["start", "stop"] {
        let r = server
            .client
            .post(server.url(&format!("/api/torrents/bad/{suffix}")))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);

        let r = server
            .client
            .post(server.url(&format!("/api/torrents/{}/{suffix}", hex::encode(hash))))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert!(read_json::<ActionOutcome>(r).await.ok);
        assert!(events_rx.try_recv().is_ok());
    }

    // Pause/Resume file: missing -> 404, no paths -> 400, valid -> 200
    for suffix in ["pause", "resume"] {
        let r = server
            .client
            .post(server.url(&format!("/api/files/999999/{suffix}")))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);

        let r = server
            .client
            .post(server.url(&format!("/api/files/{mf_no_paths}/{suffix}")))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);

        let r = server
            .client
            .post(server.url(&format!("/api/files/{mf}/{suffix}")))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert!(read_json::<ActionOutcome>(r).await.ok);
        assert!(events_rx.try_recv().is_ok());
    }

    // Cancel download: missing -> 404, pending (resumable) row -> 200
    let r = server
        .client
        .post(server.url("/api/downloads/999999/cancel"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db_path.display()))
        .await
        .unwrap();
    let dl_id: i64 = sqlx::query_scalar(
        "INSERT INTO downloads (target_path, target_size, state, bytes_downloaded, bytes_verified)
         VALUES ('/tmp/cancel-me.bin', 100, 'pending', 0, 0) RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    pool.close().await;

    let r = server
        .client
        .post(server.url(&format!("/api/downloads/{dl_id}/cancel")))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert!(read_json::<ActionOutcome>(r).await.ok);
    assert!(events_rx.try_recv().is_ok());

    drop(server);
    responder.await.unwrap();
}

#[tokio::test]
async fn upload_torrent_closed_command_receiver_returns_503_without_hanging() {
    use sha1::{Digest, Sha1};

    let db = OwnDb::connect_in_memory().await.unwrap();
    let (cmd_tx, cmd_rx) = CommandQueue::channel(1);
    drop(cmd_rx);
    let (events, _) = broadcast::channel(4);
    let server = TestServer::start(AppState {
        db,
        events,
        command_tx: Some(cmd_tx),
        downloads: None,
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    let piece_hash: [u8; 20] = Sha1::digest(b"hello world!").into();
    let info = [
        b"d6:lengthi12e4:name9:hello.bin12:piece lengthi16384e6:pieces20:".as_slice(),
        &piece_hash,
        b"e",
    ]
    .concat();
    let torrent_bytes = [b"d4:info".as_slice(), &info, b"e"].concat();

    let resp = tokio::time::timeout(
        Duration::from_secs(2),
        server
            .client
            .post(server.url("/api/torrents/upload"))
            .body(torrent_bytes)
            .send(),
    )
    .await
    .expect("upload_torrent hung with closed command receiver")
    .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: UploadTorrentOutcome = read_json(resp).await;
    assert!(!body.ok);
}

#[tokio::test]
async fn transfer_control_maps_catalog_errors_to_http_statuses() {
    use crate::swarm::catalog::CatalogError;
    use sha1::{Digest, Sha1};

    let db = OwnDb::connect_in_memory().await.unwrap();
    let (cmd_tx, mut cmd_rx) = CommandQueue::channel(8);
    let (events, _) = broadcast::channel(4);
    let server = TestServer::start(AppState {
        db,
        events,
        command_tx: Some(cmd_tx),
        downloads: None,
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    let missing_hash = [0x10u8; 20];
    let conflict_hash = [0x20u8; 20];
    let internal_hash = [0x30u8; 20];

    let responder = tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            match cmd {
                Command::StartTorrent { info_hash, reply } => {
                    let err = if info_hash == missing_hash {
                        CatalogError::not_found("torrent not found").into()
                    } else if info_hash == conflict_hash {
                        CatalogError::conflict("torrent already actively seeding").into()
                    } else {
                        anyhow::anyhow!("boom")
                    };
                    let _ = reply.send(Err(err));
                }
                Command::StopTorrent { info_hash, reply } => {
                    let err = if info_hash == missing_hash {
                        CatalogError::not_found("torrent not found").into()
                    } else if info_hash == conflict_hash {
                        CatalogError::conflict("torrent not actively seeding").into()
                    } else {
                        anyhow::anyhow!("boom")
                    };
                    let _ = reply.send(Err(err));
                }
                Command::AddTorrent { reply, .. } => {
                    let _ =
                        reply.send(Err(CatalogError::conflict("torrent already seeding").into()));
                }
                _ => panic!("unexpected command"),
            }
        }
    });

    for action in ["start", "stop"] {
        let r = server
            .client
            .post(server.url(&format!(
                "/api/torrents/{}/{action}",
                hex::encode(missing_hash)
            )))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "{action} missing");

        let r = server
            .client
            .post(server.url(&format!(
                "/api/torrents/{}/{action}",
                hex::encode(conflict_hash)
            )))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CONFLICT, "{action} conflict");

        let r = server
            .client
            .post(server.url(&format!(
                "/api/torrents/{}/{action}",
                hex::encode(internal_hash)
            )))
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "{action} internal"
        );
    }

    let piece_hash: [u8; 20] = Sha1::digest(b"hello world!").into();
    let info = [
        b"d6:lengthi12e4:name9:hello.bin12:piece lengthi16384e6:pieces20:".as_slice(),
        &piece_hash,
        b"e",
    ]
    .concat();
    let torrent_bytes = [b"d4:info".as_slice(), &info, b"e"].concat();
    let r = server
        .client
        .post(server.url("/api/torrents/upload"))
        .body(torrent_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::CONFLICT);
    let up: UploadTorrentOutcome = read_json(r).await;
    assert!(!up.ok);

    drop(server);
    responder.await.unwrap();
}

#[tokio::test]
async fn cancelled_download_restores_file_to_inactive_while_live_download_excludes_it() {
    let dir = tempfile::TempDir::new().unwrap();
    let db_path = dir.path().join("cancel-inactive.db");
    let db = OwnDb::connect(&db_path).await.unwrap();
    let hash = [0x81u8; 20];
    let hex_hash = hex::encode(hash);
    db.upsert_torrent(
        &hash,
        "requeue-test",
        16_384,
        200,
        &[],
        &[0; 20],
        0,
        None,
        None,
        crate::bep::bep_0052::metainfo::TorrentVersion::V1Only,
    )
    .await
    .unwrap();
    db.insert_torrent_files(
        &hash,
        &[
            TorrentFile {
                file_index: 0,
                path: "cancel-me.bin".into(),
                size: 100,
                disk_path: String::new(),
                is_padding: false,
            },
            TorrentFile {
                file_index: 1,
                path: "still-live.bin".into(),
                size: 100,
                disk_path: String::new(),
                is_padding: false,
            },
        ],
    )
    .await
    .unwrap();

    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db_path.display()))
        .await
        .unwrap();
    let dl_cancelled: i64 = sqlx::query_scalar(
        "INSERT INTO downloads (target_path, target_size, state, bytes_downloaded, bytes_verified)
         VALUES ('/tmp/cancel-me.bin', 100, 'cancelled', 0, 0) RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO download_sources (download_id, info_hash, file_index, file_offset_in_torrent)
         VALUES (?1, ?2, 0, 0)",
    )
    .bind(dl_cancelled)
    .bind(&hash[..])
    .execute(&pool)
    .await
    .unwrap();
    let dl_live: i64 = sqlx::query_scalar(
        "INSERT INTO downloads (target_path, target_size, state, bytes_downloaded, bytes_verified)
         VALUES ('/tmp/still-live.bin', 100, 'downloading', 10, 0) RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO download_sources (download_id, info_hash, file_index, file_offset_in_torrent)
         VALUES (?1, ?2, 1, 100)",
    )
    .bind(dl_live)
    .bind(&hash[..])
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    let server = TestServer::start(base_state(db, None).await).await;
    let detail: TorrentDetailSnapshot = read_json(
        server
            .client
            .get(server.url(&format!("/api/torrents/{hex_hash}")))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;

    assert_eq!(detail.inactive_files.len(), 1);
    assert_eq!(detail.inactive_files[0].file_index, 0);
    assert_eq!(detail.inactive_files[0].path_in_torrent, "cancel-me.bin");
    assert_eq!(detail.downloading_files.len(), 1);
    assert_eq!(detail.downloading_files[0].file_index, 1);
}

#[tokio::test]
async fn resume_modified_managed_file_returns_conflict() {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::TempDir::new().unwrap();
    let file_path = dir.path().join("tracked.bin");
    std::fs::write(&file_path, b"original bytes").unwrap();
    let canonical = tokio::fs::canonicalize(&file_path).await.unwrap();
    let meta = std::fs::metadata(&canonical).unwrap();
    let digest: [u8; 32] = Sha256::digest(b"original bytes").into();

    let db = OwnDb::connect(&dir.path().join("resume-conflict.db"))
        .await
        .unwrap();
    let file_id = db
        .upsert_managed_file(&digest, meta.len() as i64)
        .await
        .unwrap();
    db.upsert_file_location(
        file_id,
        canonical.to_string_lossy().as_ref(),
        meta.ino() as i64,
        meta.dev() as i64,
    )
    .await
    .unwrap();

    // Pause, then modify disk bytes before resuming.
    let catalog = crate::swarm::catalog::SeedCatalog::new(
        db.clone(),
        crate::swarm::inbound::SwarmRoutes::default(),
        [0x77; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let (cmd_tx, cmd_rx) = CommandQueue::channel(8);
    let (events, _) = broadcast::channel(8);
    let actor = tokio::spawn(
        crate::swarm::command_loop::SeedingLoop::new(catalog, cmd_rx, events.clone()).run(),
    );

    let server = TestServer::start(AppState {
        db,
        events,
        command_tx: Some(cmd_tx),
        downloads: None,
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    let pause_resp = server
        .client
        .post(server.url(&format!("/api/files/{file_id}/pause")))
        .send()
        .await
        .unwrap();
    assert_eq!(pause_resp.status(), StatusCode::OK);

    std::fs::write(&canonical, b"tampered bytes").unwrap();

    let resume_resp = server
        .client
        .post(server.url(&format!("/api/files/{file_id}/resume")))
        .send()
        .await
        .unwrap();
    assert_eq!(resume_resp.status(), StatusCode::CONFLICT);
    let outcome: ActionOutcome = read_json(resume_resp).await;
    assert!(!outcome.ok);
    assert!(outcome.message.contains("missing or modified"));

    drop(server);
    actor.await.unwrap();
}

#[tokio::test]
async fn tracker_list_settings_get_put_refresh_and_validation() {
    let db = OwnDb::connect_in_memory().await.unwrap();
    let (events, mut rx) = broadcast::channel(8);

    let list_url = "https://lists.example/best.txt";
    let feed = Arc::new(
        crate::tracker::extra::FakeTrackerListFeed::default().with_body(
            list_url,
            "udp://t1.example:1337/announce\nhttps://t2.example/announce\n",
        ),
    );
    let extra =
        crate::tracker::ExtraTrackers::new(feed.clone(), Some(db.clone()), Some(events.clone()));

    let server = TestServer::start(AppState {
        db: db.clone(),
        events,
        command_tx: None,
        downloads: None,
        pending_magnets: None,
        extra_trackers: Some(extra),
        ui_dir: None,
    })
    .await;

    let initial: TrackerListSettingsSnapshot = read_json(
        server
            .client
            .get(server.url("/api/settings/trackers"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert!(initial.urls.is_empty());
    assert_eq!(initial.active_tracker_count, 0);

    // Invalid URL scheme is rejected with 400.
    let bad = server
        .client
        .put(server.url("/api/settings/trackers"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(
            serde_json::to_vec(&UpdateTrackerListSettingsRequest {
                urls: vec!["udp://not-http.example:6969/announce".to_owned()],
            })
            .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    let bad_outcome: ActionOutcome = read_json(bad).await;
    assert!(!bad_outcome.ok);

    // Valid PUT persists, fetches trackers, and broadcasts DataChanged.
    let put = server
        .client
        .put(server.url("/api/settings/trackers"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(
            serde_json::to_vec(&UpdateTrackerListSettingsRequest {
                urls: vec![list_url.to_owned()],
            })
            .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);
    let put_outcome: TrackerListSettingsOutcome = read_json(put).await;
    assert!(put_outcome.ok);
    assert!(put_outcome.message.contains("2 tracker(s)"));
    assert_eq!(put_outcome.settings.urls, vec![list_url]);
    assert_eq!(put_outcome.settings.active_tracker_count, 2);
    assert!(rx.try_recv().is_ok());

    let updated: TrackerListSettingsSnapshot = read_json(
        server
            .client
            .get(server.url("/api/settings/trackers"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(updated.urls, vec![list_url]);
    assert_eq!(updated.active_tracker_count, 2);
    assert_eq!(
        updated.trackers,
        vec![
            "udp://t1.example:1337/announce",
            "https://t2.example/announce"
        ]
    );
    assert_eq!(updated.sources.len(), 1);
    assert_eq!(updated.sources[0].tracker_count, 2);
    assert!(updated.sources[0].last_error.is_none());

    // Update feed and trigger manual refresh.
    feed.set_body(list_url, "udp://t3.example:6969/announce\n");
    let refresh = server
        .client
        .post(server.url("/api/settings/trackers/refresh"))
        .send()
        .await
        .unwrap();
    assert_eq!(refresh.status(), StatusCode::OK);
    let refresh_outcome: TrackerListSettingsOutcome = read_json(refresh).await;
    assert!(refresh_outcome.ok);
    assert!(refresh_outcome.message.contains("1 tracker(s)"));
    assert_eq!(
        refresh_outcome.settings.trackers,
        vec!["udp://t3.example:6969/announce"]
    );

    let after: TrackerListSettingsSnapshot = read_json(
        server
            .client
            .get(server.url("/api/settings/trackers"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(after.trackers, vec!["udp://t3.example:6969/announce"]);
}

#[tokio::test]
async fn scan_directory_api_matches_partial_v1_and_v2_and_dashboard_hides_unmatched_files() {
    use crate::bep::bep_0052::merkle::merkle_root;
    use crate::swarm::catalog::SeedCatalog;
    use crate::swarm::command_loop::SeedingLoop;
    use crate::swarm::inbound::SwarmRoutes;
    use serde_bencode::value::Value;
    use sha1::{Digest, Sha1};
    use std::collections::HashMap;

    const PIECE_LEN: usize = 16_384;

    let db = OwnDb::connect_in_memory().await.unwrap();
    let (events, _) = broadcast::channel(16);
    let (cmd_tx, cmd_rx) = CommandQueue::channel(16);

    let catalog = SeedCatalog::new(
        db.clone(),
        SwarmRoutes::new(None),
        [7u8; 20],
        None,
        Arc::new(TrackerClient::new()),
    );
    let loop_task = tokio::spawn(SeedingLoop::new(catalog, cmd_rx, events.clone()).run());

    let server = TestServer::start(AppState {
        db: db.clone(),
        events: events.clone(),
        command_tx: Some(cmd_tx.clone()),
        downloads: None,
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();

    // Validation errors on POST /api/scan.
    let empty_resp = post_json(
        &server,
        "/api/scan",
        &ScanDirectoryRequest {
            path: "   ".to_owned(),
            include_dotfiles: false,
            fast: false,
        },
    )
    .await;
    assert_eq!(empty_resp.status(), StatusCode::BAD_REQUEST);

    let missing_resp = post_json(
        &server,
        "/api/scan",
        &ScanDirectoryRequest {
            path: tmp.path().join("does-not-exist").display().to_string(),
            include_dotfiles: false,
            fast: false,
        },
    )
    .await;
    assert_eq!(missing_resp.status(), StatusCode::BAD_REQUEST);

    let plain_file = tmp.path().join("not_a_dir.txt");
    std::fs::write(&plain_file, b"hi").unwrap();
    let not_dir_resp = post_json(
        &server,
        "/api/scan",
        &ScanDirectoryRequest {
            path: plain_file.display().to_string(),
            include_dotfiles: false,
            fast: false,
        },
    )
    .await;
    assert_eq!(not_dir_resp.status(), StatusCode::BAD_REQUEST);

    // Build and upload a v1 torrent (3 pieces) and a v2 torrent (3 pieces).
    let mut v1_real = vec![0xA1u8; PIECE_LEN];
    v1_real.extend_from_slice(&[0xB2u8; PIECE_LEN]);
    v1_real.extend_from_slice(&[0xC3u8; PIECE_LEN]);
    let v1_pieces: Vec<u8> = v1_real
        .chunks(PIECE_LEN)
        .flat_map(|c| Sha1::digest(c))
        .collect();
    let mut v1_info = HashMap::new();
    v1_info.insert(b"name".to_vec(), Value::Bytes(b"v1-pack.bin".to_vec()));
    v1_info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
    v1_info.insert(b"length".to_vec(), Value::Int(v1_real.len() as i64));
    v1_info.insert(b"pieces".to_vec(), Value::Bytes(v1_pieces));
    let mut v1_dict = HashMap::new();
    v1_dict.insert(b"info".to_vec(), Value::Dict(v1_info));
    let v1_bytes = serde_bencode::to_bytes(&Value::Dict(v1_dict)).unwrap();

    let mut v2_real = vec![0xD4u8; PIECE_LEN];
    v2_real.extend_from_slice(&[0xE5u8; PIECE_LEN]);
    v2_real.extend_from_slice(&[0xF6u8; PIECE_LEN]);
    let v2_root = merkle_root(&v2_real);
    let v2_layer = [
        merkle_root(&v2_real[..PIECE_LEN]),
        merkle_root(&v2_real[PIECE_LEN..2 * PIECE_LEN]),
        merkle_root(&v2_real[2 * PIECE_LEN..]),
    ]
    .concat();
    let mut v2_leaf = HashMap::new();
    v2_leaf.insert(b"length".to_vec(), Value::Int(v2_real.len() as i64));
    v2_leaf.insert(b"pieces root".to_vec(), Value::Bytes(v2_root.to_vec()));
    let mut v2_entry = HashMap::new();
    v2_entry.insert(Vec::new(), Value::Dict(v2_leaf));
    let mut v2_tree = HashMap::new();
    v2_tree.insert(b"v2-pack.bin".to_vec(), Value::Dict(v2_entry));
    let mut v2_info = HashMap::new();
    v2_info.insert(b"name".to_vec(), Value::Bytes(b"v2-pack.bin".to_vec()));
    v2_info.insert(b"meta version".to_vec(), Value::Int(2));
    v2_info.insert(b"piece length".to_vec(), Value::Int(PIECE_LEN as i64));
    v2_info.insert(b"file tree".to_vec(), Value::Dict(v2_tree));
    let mut v2_layers = HashMap::new();
    v2_layers.insert(v2_root.to_vec(), Value::Bytes(v2_layer));
    let mut v2_dict = HashMap::new();
    v2_dict.insert(b"info".to_vec(), Value::Dict(v2_info));
    v2_dict.insert(b"piece layers".to_vec(), Value::Dict(v2_layers));
    let v2_bytes = serde_bencode::to_bytes(&Value::Dict(v2_dict)).unwrap();

    let v1_up: UploadTorrentOutcome = read_json(
        server
            .client
            .post(server.url("/api/torrents/upload"))
            .body(v1_bytes)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert!(v1_up.ok);
    let v1_hash = v1_up.info_hash.unwrap();

    let v2_up: UploadTorrentOutcome = read_json(
        server
            .client
            .post(server.url("/api/torrents/upload"))
            .body(v2_bytes)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert!(v2_up.ok);
    let v2_hash = v2_up.info_hash.unwrap();

    // Create a scan directory with:
    // - 1 unrelated file (must be counted in managed_files, NOT returned in dashboard.files)
    // - 1 renamed swiss-cheese v1 file (only piece 1 intact -> 1/3)
    // - 1 renamed complete v2 file (3/3)
    let scan_dir = tmp.path().join("library");
    std::fs::create_dir_all(&scan_dir).unwrap();
    std::fs::write(scan_dir.join("unmatched_notes.txt"), b"no torrent here").unwrap();

    let mut v1_swiss = vec![0u8; 3 * PIECE_LEN];
    v1_swiss[PIECE_LEN..2 * PIECE_LEN].copy_from_slice(&[0xB2u8; PIECE_LEN]);
    std::fs::write(scan_dir.join("partial_legacy.part"), &v1_swiss).unwrap();
    std::fs::write(scan_dir.join("completely_renamed_v2.dat"), &v2_real).unwrap();

    let scan = async |body: serde_json::Value| {
        let response = post_json(&server, "/api/scan", &body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let outcome: ActionOutcome = read_json(response).await;
        assert!(outcome.ok);
        for _ in 0..100 {
            let dash: DashboardSnapshot = read_json(
                server
                    .client
                    .get(server.url("/api/dashboard"))
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap(),
            )
            .await;
            if dash
                .scan
                .as_ref()
                .is_some_and(|s| !s.active && s.phase == "done")
            {
                return dash;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("scan did not finish in time");
    };

    // The v2 root matches. The v1 sample misses its damaged first piece.
    let first = scan(serde_json::json!({"path":scan_dir, "fast":true})).await;
    let state = first.scan.as_ref().unwrap();
    assert!(state.pipeline.as_ref().unwrap().matching.unwrap().fast);
    assert_eq!(state.files_registered, 3);
    assert_eq!(first.stats.managed_files, 3);
    assert_eq!(first.stats.matched_files, 1);
    assert_eq!(first.files[0].torrents[0].info_hash, v2_hash);

    // Older clients omit the mode. Recover the later piece on the same
    // unchanged paths without having to repeat registration hashing.
    let dash = scan(serde_json::json!({"path":scan_dir})).await;
    let scan_state = dash.scan.as_ref().unwrap();
    let pipeline = scan_state.pipeline.as_ref().unwrap();
    assert!(pipeline.run_id.is_some());
    let matching = pipeline.matching.unwrap();
    assert!(!matching.fast);
    assert_eq!(matching.step, btdefrag_web_types::MatchStep::Finishing);
    assert!(matching.attempt >= 1);
    assert!(
        pipeline.discovery_complete
            && pipeline.preparation_complete
            && pipeline.registration_complete
            && pipeline.reconciliation_complete
    );
    assert_eq!(
        (
            pipeline.prepared,
            pipeline.pending_registration,
            pipeline.active_jobs
        ),
        (3, 0, 0)
    );
    assert_eq!(scan_state.files_found, 3);
    assert_eq!(scan_state.files_skipped, 3);
    assert!(scan_state.error.is_none());

    // Stats track all 3 scanned files, while dashboard.files exposes ONLY the 2 torrent-matched files!
    assert_eq!(dash.stats.managed_files, 3);
    assert_eq!(dash.stats.matched_files, 2);
    assert_eq!(dash.files.len(), 2);
    assert!(
        !dash
            .files
            .iter()
            .any(|f| f.paths.iter().any(|p| p.contains("unmatched_notes.txt"))),
        "unmatched scanned files must not clutter dashboard matched files"
    );

    let v1_file = dash
        .files
        .iter()
        .find(|f| f.torrents.iter().any(|t| t.info_hash == v1_hash))
        .expect("expected matched v1 swiss-cheese file");
    assert_eq!(v1_file.torrents[0].meta_version, "v1");
    assert_eq!(v1_file.torrents[0].have_pieces, 1);
    assert_eq!(v1_file.torrents[0].total_pieces, 3);

    let v2_file = dash
        .files
        .iter()
        .find(|f| f.torrents.iter().any(|t| t.info_hash == v2_hash))
        .expect("expected matched v2 file");
    assert_eq!(v2_file.torrents[0].meta_version, "v2");
    assert_eq!(v2_file.torrents[0].have_pieces, 3);
    assert_eq!(v2_file.torrents[0].total_pieces, 3);

    // Torrent detail also reports version and full torrent file piece total.
    let v1_detail: TorrentDetailSnapshot = read_json(
        server
            .client
            .get(server.url(&format!("/api/torrents/{v1_hash}")))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap(),
    )
    .await;
    assert_eq!(v1_detail.meta_version, "v1");
    assert_eq!(v1_detail.tracked_files.len(), 1);
    assert_eq!(v1_detail.tracked_files[0].have_pieces, 1);
    assert_eq!(v1_detail.tracked_files[0].total_pieces, 3);
    assert_eq!(v1_detail.tracked_files[0].size, (3 * PIECE_LEN) as i64);

    drop(cmd_tx);
    loop_task.abort();
}

#[tokio::test]
async fn scan_directory_closed_command_channel_transitions_to_error_and_unblocks() {
    let db = OwnDb::connect_in_memory().await.unwrap();
    let (events, _) = broadcast::channel(16);
    let (cmd_tx, cmd_rx) = CommandQueue::channel(4);
    // Drop receiver so command_tx.send fails immediately.
    drop(cmd_rx);

    let server = TestServer::start(AppState {
        db: db.clone(),
        events,
        command_tx: Some(cmd_tx),
        downloads: None,
        pending_magnets: None,
        extra_trackers: None,
        ui_dir: None,
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let resp = post_json(
        &server,
        "/api/scan",
        &ScanDirectoryRequest {
            path: tmp.path().display().to_string(),
            include_dotfiles: false,
            fast: false,
        },
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);

    // Wait for background task to observe closed channel and terminate with error.
    let mut final_scan = None;
    for _ in 0..80 {
        let dash: DashboardSnapshot = read_json(
            server
                .client
                .get(server.url("/api/dashboard"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap(),
        )
        .await;
        if let Some(scan) = dash.scan
            && !scan.active
        {
            final_scan = Some(scan);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let scan = final_scan.expect("scan must not stay stuck active on closed channel");
    assert_eq!(scan.phase, "error");
    assert!(scan.error.is_some());

    // Subsequent scan request must NOT be blocked with 409 Conflict.
    let second = post_json(
        &server,
        "/api/scan",
        &ScanDirectoryRequest {
            path: tmp.path().display().to_string(),
            include_dotfiles: false,
            fast: false,
        },
    )
    .await;
    assert_eq!(second.status(), StatusCode::OK);
}
