use std::sync::Arc;
use std::time::Duration;

use btdefrag_web_types::{ActionOutcome, DashboardSnapshot, TorrentDetailSnapshot};
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast, mpsc};

use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::db::own::{OwnDb, TorrentState};
use crate::storage::layout::TorrentFile;
use crate::swarm::catalog::DetachResult;
use crate::swarm::commands::{Command, FileRef};
use crate::swarm::downloads::Downloads;
use crate::tracker::TrackerClient;

use super::events::{EventTx, StateEvent};
use super::{AppState, routes};

struct TestServer {
    addr: std::net::SocketAddr,
    client: Client,
    events: EventTx,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start(state: AppState) -> Self {
        let events = state.events.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = routes(state);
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
        ui_dir,
    }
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
    assert!(empty.torrents.is_empty());
    assert!(empty.files.is_empty());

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
    assert_eq!(populated.torrents.len(), 1);
    assert_eq!(populated.torrents[0].info_hash, hex_hash);
    assert_eq!(populated.torrents[0].have_pieces, 1);
    assert_eq!(populated.torrents[0].total_pieces, 2);
    assert_eq!(populated.torrents[0].contributing_files, 1);
    assert_eq!(populated.files.len(), 1);
    assert_eq!(populated.files[0].id, mf);
    assert_eq!(populated.files[0].size, 1234);
    assert_eq!(populated.files[0].paths, vec!["/data/alpha.bin"]);
    assert_eq!(populated.files[0].torrents[0].info_hash, hex_hash);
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
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<Command>(8);
    let (events, _) = broadcast::channel(8);
    let mut events_rx = events.subscribe();
    let state = AppState {
        db: db.clone(),
        events,
        command_tx: Some(cmd_tx),
        downloads: None,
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

    // start_download_from_db will fail because our synthetic row has no info_dict,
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

    // SPA index fallback on / and /torrents/{hash}
    for path in ["/", "/torrents/0123456789abcdef0123456789abcdef01234567"] {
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
