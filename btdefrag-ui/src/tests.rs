use std::sync::Arc;

use btdefrag_web_types::{
    ActionOutcome, ContributingFileDetail, DashboardSnapshot, DashboardStats, DownloadSummary,
    DownloadingFileDetail, FileTorrentRef, InactiveFileDetail, ManagedFileSummary,
    ScanStatusSummary, TorrentDetailSnapshot, TorrentSummary, TrackerListSettingsSnapshot,
    TrackerListSourceStatus,
};
use rune::{FileHandle, HistoryAction, HistoryRequest, Runtime};
use serde_json::Value;

use super::*;
use crate::backend::{BackendError, FakeBackend, FakeRequest};
use crate::domain::{
    ActionKey, ActionKind, ByteSize, DashboardViewData, DownloadId, DownloadStatus, FileId,
    FileIndex, InfoHashHex, ProgressRatio, TorrentDetailViewData, TorrentStatus, TransferFilter,
    parse_http_error_message, upload_torrent_path,
};
use crate::state::AddComposer;

fn sample_hash() -> &'static str {
    "0123456789abcdef0123456789abcdef01234567"
}

fn other_hash() -> &'static str {
    "fedcba9876543210fedcba9876543210fedcba98"
}

fn sample_dashboard() -> Arc<DashboardViewData> {
    sample_dashboard_with_downloads(Vec::new())
}

fn sample_dashboard_with_downloads(downloads: Vec<DownloadSummary>) -> Arc<DashboardViewData> {
    let active_downloads = downloads
        .iter()
        .filter(|d| DownloadStatus::parse(&d.state).is_active())
        .count() as u64;
    DashboardViewData::from_wire(DashboardSnapshot {
        unfinished_scans: Default::default(),
        stats: DashboardStats {
            managed_files: 2,
            matched_files: 1,
            tracked_torrents: 2,
            seeding_torrents: 1,
            active_downloads,
            paused_files: 1,
            resolving_magnets: 0,
        },
        torrents: vec![
            TorrentSummary {
                info_hash: sample_hash().to_owned(),
                name: "linux-iso".to_owned(),
                state: "seeding".to_owned(),
                meta_version: "v1".to_owned(),
                have_pieces: 100,
                staged_pieces: 0,
                total_pieces: 100,
                uploaded: 5 * 1024 * 1024,
                peer_count: 3,
                contributing_files: 1,
                downloading_files: 1,
                download_progress: Some(btdefrag_web_types::DownloadProgress {
                    bytes_verified: 1024,
                    total_bytes: 4096,
                }),
                status_detail: None,
            },
            TorrentSummary {
                info_hash: other_hash().to_owned(),
                name: "docs-pack".to_owned(),
                state: "registered".to_owned(),
                meta_version: "v2".to_owned(),
                have_pieces: 2,
                staged_pieces: 0,
                total_pieces: 4,
                uploaded: 0,
                peer_count: 0,
                contributing_files: 0,
                downloading_files: 0,
                download_progress: None,
                status_detail: None,
            },
        ],
        files: vec![
            ManagedFileSummary {
                sha256: "ab".repeat(32),
                id: 7,
                size: 2048,
                paused: false,
                paths: vec!["/srv/media/linux.iso".to_owned()],
                torrents: vec![FileTorrentRef {
                    peer_count: 2,
                    uploaded: 256,
                    info_hash: sample_hash().to_owned(),
                    name: "linux-iso".to_owned(),
                    state: "seeding".to_owned(),
                    meta_version: "v1".to_owned(),
                    file_index: 0,
                    path_in_torrent: "linux.iso".to_owned(),
                    torrent_file_size: 2048,
                    have_pieces: 100,
                    total_pieces: 100,
                }],
            },
            ManagedFileSummary {
                sha256: "cd".repeat(32),
                id: 8,
                size: 512,
                paused: true,
                paths: Vec::new(),
                torrents: Vec::new(),
            },
        ],
        downloads,
        scan: None,
    })
}

fn sample_download(id: i64, state: &str) -> DownloadSummary {
    DownloadSummary {
        sha256: None,
        download_id: id,
        target_path: "/srv/downloads/ubuntu.iso".to_owned(),
        target_size: 4096,
        state: state.to_owned(),
        bytes_downloaded: 2048,
        bytes_verified: 1024,
        progress_pct: 25.0,
        source_count: 2,
        peers_connected: 4,
    }
}

fn empty_dashboard() -> Arc<DashboardViewData> {
    DashboardViewData::from_wire(DashboardSnapshot {
        unfinished_scans: Default::default(),
        stats: DashboardStats {
            managed_files: 0,
            matched_files: 0,
            tracked_torrents: 0,
            seeding_torrents: 0,
            active_downloads: 0,
            paused_files: 0,
            resolving_magnets: 0,
        },
        torrents: Vec::new(),
        files: Vec::new(),
        downloads: Vec::new(),
        scan: None,
    })
}

#[test]
fn live_pieces_display_without_enabling_seed_controls() {
    let wire = serde_json::json!({
        "info_hash":sample_hash(), "name":"linux-iso", "state":"registered",
        "have_pieces":0, "staged_pieces":4344, "total_pieces":4886,
        "uploaded":0, "peer_count":22, "contributing_files":0, "downloading_files":1
    });
    let summary = serde_json::from_value::<TorrentSummary>(wire).unwrap();
    let item = crate::domain::TorrentSummaryItem::from(summary);
    assert_eq!(item.pieces.to_string(), "4344/4886");
    assert!(!item.can_start());
}

fn sample_torrent(downloading: bool) -> Arc<TorrentDetailViewData> {
    TorrentDetailViewData::from_wire(TorrentDetailSnapshot {
        info_hash: sample_hash().to_owned(),
        name: "linux-iso".to_owned(),
        state: "seeding".to_owned(),
        meta_version: "v1".to_owned(),
        have_pieces: 10,
        staged_pieces: 0,
        total_pieces: 20,
        uploaded: 4096,
        peer_count: 2,
        piece_length: 1024,
        total_size: 20480,
        trackers: vec!["https://tracker.example/announce".to_owned()],
        tracked_files: vec![ContributingFileDetail {
            sha256: "ab".repeat(32),
            file_id: 7,
            file_index: 0,
            path_in_torrent: "iso/linux.iso".to_owned(),
            size: 10240,
            have_pieces: 10,
            total_pieces: 10,
            paused: false,
            disk_paths: vec!["/srv/media/linux.iso".to_owned()],
        }],
        downloading_files: if downloading {
            vec![DownloadingFileDetail {
                download_id: 42,
                file_index: 1,
                path_in_torrent: "iso/sha256.txt".to_owned(),
                size: 1000,
                state: "downloading".to_owned(),
                bytes_downloaded: 750,
                bytes_verified: 500,
                total_size: 1000,
                peers_connected: 3,
            }]
        } else {
            Vec::new()
        },
        inactive_files: vec![InactiveFileDetail {
            file_index: 2,
            path_in_torrent: "iso/README.txt".to_owned(),
            size: 256,
        }],
        status_detail: None,
    })
}

fn boot_runtime(
    fake: &FakeBackend,
    route: Route,
    size: (f32, f32),
    current_url: Option<&str>,
) -> Runtime<UiState> {
    let mut rt = build_app_with_backend(Arc::new(fake.clone()), route)
        .headless_runtime_with_on_ready(size, rune::Env::default());
    if let Some(url) = current_url {
        rt.set_current_url(Some(url));
    }
    let _ = rt.frame(0.0);
    let _ = rt.frame(0.016);
    rt
}

fn a11y_value(rt: &Runtime<UiState>) -> Value {
    serde_json::from_str(&rt.accessibility_json().to_string()).expect("valid accessibility JSON")
}

fn collect_nodes<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
    out.push(node);
    if let Some(children) = node.get("children").and_then(Value::as_array) {
        for child in children {
            collect_nodes(child, out);
        }
    }
}

fn find_nodes_by_role<'a>(tree: &'a Value, role: &str) -> Vec<&'a Value> {
    let mut all = Vec::new();
    collect_nodes(tree, &mut all);
    all.into_iter()
        .filter(|n| n.get("role").and_then(Value::as_str) == Some(role))
        .collect()
}

fn node_text(node: &Value) -> &str {
    node.get("name")
        .or_else(|| node.get("label"))
        .or_else(|| node.get("value"))
        .and_then(Value::as_str)
        .unwrap_or("")
}

fn is_disabled(node: &Value) -> bool {
    node.get("states")
        .and_then(Value::as_array)
        .is_some_and(|states| states.iter().any(|s| s.as_str() == Some("disabled")))
}

#[test]
fn domain_formatting_and_route_parsing() {
    assert_eq!(ByteSize::new(512).to_string(), "512 B");
    assert_eq!(ByteSize::new(2048).to_string(), "2.0 KiB");
    assert_eq!(ByteSize::new(5 * 1024 * 1024).to_string(), "5.0 MiB");
    assert_eq!(ByteSize::new(3 * 1024 * 1024 * 1024).to_string(), "3.0 GiB");
    assert_eq!(
        ByteSize::new(2 * 1024 * 1024 * 1024 * 1024).to_string(),
        "2.0 TiB"
    );
    assert_eq!(ProgressRatio::new(0, 0).fraction(), 0.0);
    assert_eq!(ProgressRatio::new(0, 0).summary(), "0.0% — 0 B / 0 B");
    assert_eq!(
        ProgressRatio::new(500, 1000).summary(),
        "50.0% — 500 B / 1000 B"
    );
    assert_eq!(TorrentStatus::parse("seeding").label(), "seeding");
    assert_eq!(TorrentStatus::parse("registered").label(), "registered");
    assert_eq!(TorrentStatus::parse("verifying").label(), "verifying");
    assert_eq!(TorrentStatus::parse("stopped").label(), "stopped");
    assert_eq!(TorrentStatus::parse("mystery").label(), "unknown");

    assert_eq!(DownloadStatus::parse("pending").label(), "pending");
    assert!(DownloadStatus::parse("pending").is_active());
    assert!(DownloadStatus::parse("downloading").is_active());
    assert!(!DownloadStatus::parse("complete").is_active());
    assert!(!DownloadStatus::parse("failed").is_active());
    assert!(!DownloadStatus::parse("cancelled").is_active());
    assert_eq!(DownloadStatus::parse("weird"), DownloadStatus::Unknown);

    assert_eq!(Route::parse("http://localhost:3000/"), Route::Files);
    assert_eq!(Route::parse("/?tab=files#top"), Route::Files);
    assert_eq!(
        Route::parse(&format!(
            "http://localhost:3000/torrents/{}?x=1",
            sample_hash()
        )),
        Route::TorrentDetail(InfoHashHex::new(sample_hash()))
    );
    assert_eq!(
        Route::parse("/unknown/path"),
        Route::NotFound("/unknown/path".to_owned())
    );
    assert_eq!(InfoHashHex::parse("bad"), None);
    let hash = InfoHashHex::parse(sample_hash()).unwrap();
    assert_eq!(
        hash.start_path(),
        format!("/api/torrents/{}/start", sample_hash())
    );
    assert_eq!(
        hash.stop_path(),
        format!("/api/torrents/{}/stop", sample_hash())
    );
    assert_eq!(FileId::new(7).pause_path(), "/api/files/7/pause");
    assert_eq!(FileId::new(7).resume_path(), "/api/files/7/resume");
    assert_eq!(DownloadId::new(9).cancel_path(), "/api/downloads/9/cancel");
    assert_eq!(upload_torrent_path(None), "/api/torrents/upload");
    assert_eq!(upload_torrent_path(Some("   ")), "/api/torrents/upload");
    assert_eq!(
        upload_torrent_path(Some("/srv/data dir")),
        "/api/torrents/upload?data_directory=%2Fsrv%2Fdata%20dir"
    );

    assert_eq!(
        parse_http_error_message(404, r#"{"ok":false,"message":"torrent not found"}"#),
        "torrent not found"
    );
    assert_eq!(
        parse_http_error_message(500, "<html>500</html>"),
        "HTTP 500"
    );
    assert_eq!(
        parse_http_error_message(503, "seeding loop unavailable"),
        "seeding loop unavailable"
    );
    assert_eq!(FileId::new(7).detach_path(), "/api/files/7/detach");
    assert_eq!(FileId::new(7).unregister_path(), "/api/files/7");
    assert_eq!(
        FileId::new(7).torrent_detach_path(&hash),
        format!("/api/torrents/{}/files/7/detach", sample_hash())
    );
    assert_eq!(
        FileIndex::new(2).download_path(&hash),
        format!("/api/torrents/{}/files/2/download", sample_hash())
    );
}

fn library_page(
    path: &str,
    hash: String,
    next: Option<String>,
) -> Arc<btdefrag_web_types::LibraryPage> {
    Arc::new(btdefrag_web_types::LibraryPage {
        unfinished_scans: Default::default(),
        entries: vec![btdefrag_web_types::LibraryEntry::File {
            path: path.to_owned(),
            sha256: hash,
            size: 2048,
            paused: false,
            locations: 1,
            swarms: 0,
        }],
        previous: None,
        next,
        scan: None,
    })
}

#[test]
fn folder_and_cursor_navigation_drop_stale_pages_and_roundtrip_literal_paths() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Files, (1100., 1200.), None);
    let folder = "/a+b/#1 & 50%/音/".to_string();
    let page = btdefrag_web_types::LibraryPage {
        unfinished_scans: Default::default(),
        entries: vec![btdefrag_web_types::LibraryEntry::Folder {
            path: folder.clone(),
        }],
        previous: None,
        next: None,
        scan: None,
    };
    assert!(fake.reply_next_library(Ok(Arc::new(page))));
    let _ = rt.frame(0.032);
    rt.click("folder-0");
    let _ = rt.frame(0.048);
    let cursor = format!("{folder}first.flac");
    assert!(fake.reply_next_library(Ok(library_page(
        &cursor,
        "ab".repeat(32),
        Some(cursor.clone())
    ))));
    let _ = rt.frame(0.064);
    rt.click("files-next");
    let _ = rt.frame(0.080);
    let route = rt.state.route().clone();
    assert_eq!(route, Route::parse(&route.canonical_path()));
    assert!(
        matches!(fake.history().last(),Some(FakeRequest::Library{query,..}) if query.folder==folder && query.after==cursor)
    );
    rt.update(|s, tx| {
        s.library_edit_mut().text = "name+".into();
        s.search_library(tx);
    });
    assert!(
        matches!(fake.history().last(),Some(FakeRequest::Library{query,..}) if query.folder==folder && query.q=="name+" && query.after.is_empty())
    );
    for path in ["old.flac", "name+.flac"] {
        assert!(fake.reply_next_library(Ok(library_page(path, "ab".repeat(32), None))));
    }
    let _ = rt.frame(0.096);
    let tree = rt.accessibility_json().to_string();
    assert!(tree.contains("name+.flac") && !tree.contains("old.flac"));
}

#[test]
fn published_downloads_link_by_hash() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1100., 1200.), None);
    let mut download = sample_download(55, "complete");
    download.sha256 = Some("ab".repeat(32));
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard_with_downloads(vec![download]))));
    let _ = rt.frame(0.032);
    rt.click("download-file-55");
    let _ = rt.frame(0.048);
    assert_eq!(
        rt.state.route().canonical_path(),
        format!("/files/{}", "ab".repeat(32))
    );
}

#[test]
fn file_navigation_preserves_content_identity_and_distinguishes_swarm_coverage() {
    use btdefrag_web_types::{FileDetailSnapshot, LocationSnapshot, LocationState};
    let hash = "ab".repeat(32);
    assert_eq!(Route::parse("/files"), Route::Files);
    assert!(matches!(
        Route::parse(&format!("/files/{}", sample_hash())),
        Route::NotFound(_)
    ));
    let path = format!("/files/{hash}");
    assert_eq!(
        Route::parse(&format!("/files/{}", hash.to_uppercase())).canonical_path(),
        path
    );
    for width in [390.0, 1280.0] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(
            &fake,
            Route::Files,
            (width, 1600.0),
            Some("http://localhost:3000/"),
        );
        assert!(fake.reply_next_library(Ok(library_page("/linux.iso", hash.clone(), None))));
        let _ = rt.frame(0.048);
        let dump = rt.accessibility_json().to_string();
        assert!(dump.contains("linux.iso") && !dump.contains("File #8"));
        rt.click("file-link-0");
        let _ = rt.frame(0.064);
        assert_eq!(rt.state.route().canonical_path(), path);
        let membership = FileTorrentRef {
            info_hash: sample_hash().into(),
            name: "Release A".into(),
            state: "seeding".into(),
            meta_version: "v1".into(),
            file_index: 1,
            path_in_torrent: "linux.iso".into(),
            torrent_file_size: 2048,
            have_pieces: 9,
            total_pieces: 10,
            peer_count: 3,
            uploaded: 1024,
        };
        let file = ManagedFileSummary {
            id: 7,
            sha256: hash.clone(),
            size: 2048,
            paused: false,
            paths: vec!["/srv/linux.iso".into()],
            torrents: vec![
                membership.clone(),
                FileTorrentRef {
                    file_index: 2,
                    path_in_torrent: "copy.iso".into(),
                    ..membership.clone()
                },
                FileTorrentRef {
                    info_hash: other_hash().into(),
                    name: "Release B".into(),
                    ..membership
                },
            ],
        };
        let detail = FileDetailSnapshot {
            file,
            locations: vec![LocationSnapshot {
                path: "/srv/linux.iso".into(),
                state: LocationState::Present(2048),
            }],
        };
        assert!(fake.reply_next_file(Ok(Arc::new(detail.into()))));
        let _ = rt.frame(0.080);
        let dump = rt.accessibility_json().to_string();
        for expected in [
            &hash,
            "Full size",
            "Swarms (2)",
            "9/10",
            "copy.iso",
            "Release B",
            other_hash(),
        ] {
            assert!(dump.contains(expected), "{expected}");
        }
        rt.click(&format!("swarm-link-{}", sample_hash()));
        let _ = rt.frame(0.096);
        assert_eq!(
            rt.state.route().canonical_path(),
            format!("/torrents/{}", sample_hash())
        );
    }
}

#[test]
fn dashboard_desktop_narrow_and_empty_states() {
    // Desktop layout with populated rows + active download.
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 1200.0),
        Some("http://localhost:3000/torrents"),
    );
    assert_eq!(
        fake.history(),
        vec![FakeRequest::Dashboard {
            scan_after: None,
            epoch: 1,
            initial: true,
        }]
    );

    assert!(
        fake.reply_next_dashboard(Ok(sample_dashboard_with_downloads(vec![sample_download(
            9,
            "downloading"
        ),])))
    );
    let _ = rt.frame(0.032);
    let tree = a11y_value(&rt);
    let dump = tree.to_string();
    for expected in [
        "btdefrag",
        "+ Add Magnet",
        "+ Upload .torrent",
        "Scan Directory",
        "All (5)",
        "Seeding (2)",
        "Downloading (2)",
        "Paused (1)",
        "Stopped (1)",
        "scanned files",
        "1 matched",
        "1 paused",
        "tracked torrents",
        "seeding",
        "active downloads",
        "Downloads (1)",
        "ubuntu.iso",
        "25.0% — 1.0 KiB / 4.0 KiB",
        "linux-iso",
        "100/100",
        "Download 25.0%",
        "5.0 MiB",
        "1 file + 1 downloading",
        "docs-pack",
        "registered",
        "2/4",
        "/srv/media/linux.iso",
        "2.0 KiB",
        "512 B",
        "Active",
        "Paused",
        "Pause",
        "Resume",
        "Stop seeding",
        "Start seeding",
        "Cancel",
        "Detach",
        "Unregister",
    ] {
        assert!(
            dump.contains(expected),
            "missing dashboard text: {expected}"
        );
    }

    let links = find_nodes_by_role(&tree, "link");
    assert!(
        links.iter().any(|n| node_text(n).contains("linux-iso")),
        "expected torrent link in a11y tree: {links:?}"
    );
    assert!(
        links
            .iter()
            .any(|n| node_text(n).contains(&format!("linux-iso ({})", sample_hash()))),
        "expected accessible torrent pill link label in a11y tree: {links:?}"
    );

    let buttons = find_nodes_by_role(&tree, "button");
    assert!(buttons.iter().any(|n| node_text(n) == "Detach"));
    assert!(buttons.iter().any(|n| node_text(n) == "Unregister"));
    clear_event_subscription();

    // Narrow layout (<760px) renders compact card lists.
    let fake_narrow = FakeBackend::new();
    let mut rt_narrow = boot_runtime(&fake_narrow, Route::Dashboard, (640.0, 1200.0), None);
    assert!(fake_narrow.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt_narrow.frame(0.032);
    let narrow_dump = rt_narrow.accessibility_json().to_string();
    assert!(narrow_dump.contains("Pieces 100/100"));
    assert!(narrow_dump.contains("Uploaded 5.0 MiB"));
    assert!(narrow_dump.contains("#7"));
    clear_event_subscription();

    // Empty dashboard state.
    let fake_empty = FakeBackend::new();
    let mut rt_empty = boot_runtime(&fake_empty, Route::Dashboard, (1280.0, 800.0), None);
    assert!(fake_empty.reply_next_dashboard(Ok(empty_dashboard())));
    let _ = rt_empty.frame(0.032);
    let empty_dump = rt_empty.accessibility_json().to_string();
    assert!(empty_dump.contains("No torrents tracked"));
    assert!(empty_dump.contains("No files matched to a v1 or v2 torrent yet"));
    clear_event_subscription();
}

#[test]
fn dashboard_filters_and_search_narrow_visible_items() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 1200.0), None);
    assert!(
        fake.reply_next_dashboard(Ok(sample_dashboard_with_downloads(vec![sample_download(
            9,
            "downloading"
        ),])))
    );
    let _ = rt.frame(0.032);

    rt.click(TransferFilter::Paused.key());
    let _ = rt.frame(0.048);
    let paused_dump = rt.accessibility_json().to_string();
    assert!(paused_dump.contains("No torrents match current filter"));
    assert!(paused_dump.contains("Resume"));
    assert!(!paused_dump.contains("/srv/media/linux.iso"));

    rt.click(TransferFilter::Downloading.key());
    let _ = rt.frame(0.056);
    let downloading_dump = rt.accessibility_json().to_string();
    assert!(downloading_dump.contains("ubuntu.iso"));
    assert!(downloading_dump.contains("linux-iso"));
    assert!(!downloading_dump.contains("docs-pack"));
    assert!(!downloading_dump.contains("/srv/media/linux.iso"));

    rt.click(TransferFilter::Stopped.key());
    let _ = rt.frame(0.060);
    let stopped_dump = rt.accessibility_json().to_string();
    assert!(stopped_dump.contains("docs-pack"));
    assert!(!stopped_dump.contains("linux-iso"));
    assert!(!stopped_dump.contains("ubuntu.iso"));

    rt.click(TransferFilter::Seeding.key());
    let _ = rt.frame(0.064);
    let seeding_dump = rt.accessibility_json().to_string();
    assert!(seeding_dump.contains("linux-iso"));
    assert!(!seeding_dump.contains("docs-pack"));

    rt.click(TransferFilter::All.key());
    let _ = rt.frame(0.080);
    assert!(rt.accessibility_json().to_string().contains("docs-pack"));

    // Search query narrows torrents, downloads, and managed files case-insensitively.
    rt.update(|s, _tx| {
        s.search_edit_mut().text = "DOCS".to_owned();
    });
    let _ = rt.frame(0.096);
    let search_dump = rt.accessibility_json().to_string();
    assert!(search_dump.contains("docs-pack"));
    assert!(!search_dump.contains("linux-iso"));
    assert!(!search_dump.contains("ubuntu.iso"));
    assert!(!search_dump.contains("/srv/media/linux.iso"));

    rt.update(|s, _tx| {
        s.search_edit_mut().text = "ubuntu".to_owned();
    });
    let _ = rt.frame(0.112);
    let dl_search_dump = rt.accessibility_json().to_string();
    assert!(dl_search_dump.contains("ubuntu.iso"));
    assert!(!dl_search_dump.contains("docs-pack"));
    assert!(!dl_search_dump.contains("linux-iso"));
    clear_event_subscription();
}

#[test]
fn magnet_and_upload_composers_submit_and_navigate() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 1200.0),
        Some("http://localhost:3000/torrents"),
    );
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);

    // Open magnet composer; submit is disabled until URI entered.
    rt.click("open-magnet-composer");
    let _ = rt.frame(0.048);
    let tree = a11y_value(&rt);
    let submit_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n) == "Add Magnet")
        .expect("expected Add Magnet submit button");
    assert!(is_disabled(submit_btn));

    // Populate URI via Runtime::update so Rune marks the view dirty and enables submit.
    rt.update(|s, _tx| {
        s.magnet_uri_edit_mut().unwrap().text =
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_owned();
        s.magnet_output_dir_edit_mut().unwrap().text = "  /srv/dl  ".to_owned();
    });
    let _ = rt.frame(0.064);
    rt.click("submit-magnet");
    let _ = rt.frame(0.080);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::AddMagnet { uri, data_directory },
            ..
        }) if uri.starts_with("magnet:?xt=") && data_directory.as_deref() == Some("/srv/dl")
    ));
    assert!(fake.reply_next_magnet(
        Ok(ActionOutcome {
            ok: true,
            message: "Magnet added".to_owned(),
        }),
        None,
    ));
    let _ = rt.frame(0.096);
    assert!(matches!(rt.state.composer(), AddComposer::Closed));
    assert!(rt.accessibility_json().to_string().contains("Magnet added"));
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.112);

    // Open upload composer; drop rejected file then valid .torrent file.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.128);
    let tree = a11y_value(&rt);
    let upload_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n) == "Upload & Inspect")
        .expect("expected Upload & Inspect button");
    assert!(is_disabled(upload_btn));

    let bad_file = FileHandle::from_bytes("notes.txt", b"hello".to_vec());
    rt.update(|s, _tx| {
        s.on_torrent_files_rejected(&[bad_file]);
    });
    let _ = rt.frame(0.144);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Unsupported file")
    );

    // File picker delegates to backend.
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.152);
    assert_eq!(fake.pick_request_count(), 1);
    assert!(fake.reply_next_pick(Ok(("picked.torrent".to_owned(), b"d4:infod1:xe".to_vec()))));
    let _ = rt.frame(0.160);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("picked.torrent")
    );

    // In-memory drop replaces selected file immediately on native.
    let torrent_file = FileHandle::from_bytes("demo.torrent", b"d4:name4:demoee".to_vec());
    rt.update(|s, _tx| {
        s.on_torrent_files_dropped(&[torrent_file]);
    });
    let _ = rt.frame(0.168);
    assert!(rt.accessibility_json().to_string().contains("demo.torrent"));

    rt.click("submit-upload");
    let _ = rt.frame(0.184);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::UploadTorrent { filename, bytes, .. },
            ..
        }) if filename == "demo.torrent" && bytes == b"d4:name4:demoee"
    ));

    let uploaded_hash = InfoHashHex::new(sample_hash());
    assert!(fake.reply_next_upload(
        Ok(ActionOutcome {
            ok: true,
            message: "Uploaded demo.torrent".to_owned(),
        }),
        Some(uploaded_hash.clone()),
    ));
    let _ = rt.frame(0.200);
    assert!(matches!(rt.state.composer(), AddComposer::Closed));
    assert_eq!(rt.state.route(), &Route::TorrentDetail(uploaded_hash));
    let upload_tree = a11y_value(&rt);
    assert!(!find_nodes_by_role(&upload_tree, "status").is_empty());
    assert!(upload_tree.to_string().contains("Uploaded demo.torrent"));
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            url: format!("http://localhost:3000/torrents/{}", sample_hash()),
            action: HistoryAction::Push,
        }]
    );
    clear_event_subscription();
}

#[test]
fn torrent_detail_renders_info_cards_trackers_files_and_controls() {
    let fake = FakeBackend::new();
    let route = Route::TorrentDetail(InfoHashHex::new(sample_hash()));
    let mut rt = boot_runtime(&fake, route, (1280.0, 1200.0), None);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(true))));
    let _ = rt.frame(0.032);

    let tree = a11y_value(&rt);
    let dump = tree.to_string();
    for expected in [
        "linux-iso",
        sample_hash(),
        "Stop seeding",
        "State",
        "Pieces",
        "10/20",
        "Uploaded",
        "4.0 KiB",
        "Peers",
        "Piece Size",
        "1.0 KiB",
        "Total Size",
        "20.0 KiB",
        "Tracked Files",
        "Trackers",
        "https://tracker.example/announce",
        "iso/linux.iso",
        "/srv/media/linux.iso",
        "Pause",
        "Downloading",
        "downloading",
        "iso/sha256.txt",
        "50.0% — 500 B / 1000 B",
        "Cancel",
        "Available Files",
        "iso/README.txt",
        "Download",
    ] {
        assert!(dump.contains(expected), "missing detail text: {expected}");
    }

    let bars = find_nodes_by_role(&tree, "progress-indicator");
    assert_eq!(
        bars.len(),
        1,
        "expected 1 progress-indicator, got: {bars:?}"
    );
    assert!(
        node_text(bars[0]).contains("iso/sha256.txt"),
        "expected progress-indicator label to mention file, got: {:?}",
        bars[0]
    );
    assert_eq!(
        bars[0].get("value").and_then(Value::as_str),
        Some("50.0% — 500 B / 1000 B")
    );

    // Click Stop torrent, Pause tracked file, and Cancel download — verify pending disabled states.
    let stop_key = format!("stop-torrent-{}", sample_hash());
    rt.click(&stop_key);
    let _ = rt.frame(0.048);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::StopTorrent(h),
            ..
        }) if h.full() == sample_hash()
    ));
    let tree = a11y_value(&rt);
    let stopping_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Stopping"))
        .expect("expected Stopping button");
    assert!(is_disabled(stopping_btn));
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "stopped".to_owned(),
    })));
    let _ = rt.frame(0.052);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(true))));
    let _ = rt.frame(0.056);

    rt.click("pause-torrent-file-7");
    let _ = rt.frame(0.064);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::PauseFile(id),
            ..
        }) if *id == FileId::new(7)
    ));
    let tree = a11y_value(&rt);
    let pausing_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Pausing"))
        .expect("expected Pausing button");
    assert!(is_disabled(pausing_btn));
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "paused".to_owned(),
    })));
    let _ = rt.frame(0.068);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(true))));
    let _ = rt.frame(0.072);

    rt.click("cancel-torrent-download-42");
    let _ = rt.frame(0.080);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::CancelDownload(id),
            ..
        }) if *id == DownloadId::new(42)
    ));
    let tree = a11y_value(&rt);
    let cancelling_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Cancelling"))
        .expect("expected Cancelling button");
    assert!(is_disabled(cancelling_btn));
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "cancelled".to_owned(),
    })));
    let _ = rt.frame(0.084);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(true))));
    let _ = rt.frame(0.088);

    // Stopped torrent + paused file expose Start and Resume with disabled pending states.
    let stopped_torrent = TorrentDetailViewData::from_wire(TorrentDetailSnapshot {
        info_hash: sample_hash().to_owned(),
        name: "linux-iso".to_owned(),
        state: "stopped".to_owned(),
        meta_version: "v1".to_owned(),
        have_pieces: 10,
        staged_pieces: 0,
        total_pieces: 20,
        uploaded: 4096,
        peer_count: 0,
        piece_length: 1024,
        total_size: 20480,
        trackers: vec!["https://tracker.example/announce".to_owned()],
        tracked_files: vec![ContributingFileDetail {
            sha256: "ab".repeat(32),
            file_id: 7,
            file_index: 0,
            path_in_torrent: "iso/linux.iso".to_owned(),
            size: 10240,
            have_pieces: 10,
            total_pieces: 10,
            paused: true,
            disk_paths: vec!["/srv/media/linux.iso".to_owned()],
        }],
        downloading_files: Vec::new(),
        inactive_files: Vec::new(),
        status_detail: None,
    });
    fake.emit_data_changed();
    let _ = rt.frame(0.092);
    assert!(fake.reply_next_torrent(Ok(stopped_torrent)));
    let _ = rt.frame(0.096);

    rt.click(&format!("start-torrent-{}", sample_hash()));
    let _ = rt.frame(0.100);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::StartTorrent(h),
            ..
        }) if h.full() == sample_hash()
    ));
    let tree = a11y_value(&rt);
    let starting_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Starting"))
        .expect("expected Starting button");
    assert!(is_disabled(starting_btn));
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "started".to_owned(),
    })));
    let _ = rt.frame(0.104);
    assert!(fake.reply_next_torrent(Ok(TorrentDetailViewData::from_wire(
        TorrentDetailSnapshot {
            info_hash: sample_hash().to_owned(),
            name: "linux-iso".to_owned(),
            state: "stopped".to_owned(),
            meta_version: "v1".to_owned(),
            have_pieces: 10,
            staged_pieces: 0,
            total_pieces: 20,
            uploaded: 4096,
            peer_count: 0,
            piece_length: 1024,
            total_size: 20480,
            trackers: vec!["https://tracker.example/announce".to_owned()],
            tracked_files: vec![ContributingFileDetail {
                sha256: "ab".repeat(32),
                file_id: 7,
                file_index: 0,
                path_in_torrent: "iso/linux.iso".to_owned(),
                size: 10240,
                have_pieces: 10,
                total_pieces: 10,
                paused: true,
                disk_paths: vec!["/srv/media/linux.iso".to_owned()],
            }],
            downloading_files: Vec::new(),
            inactive_files: Vec::new(),
            status_detail: None,
        }
    ))));
    let _ = rt.frame(0.108);

    rt.click("resume-torrent-file-7");
    let _ = rt.frame(0.112);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::ResumeFile(id),
            ..
        }) if *id == FileId::new(7)
    ));
    let tree = a11y_value(&rt);
    let resuming_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Resuming"))
        .expect("expected Resuming button");
    assert!(is_disabled(resuming_btn));
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "resumed".to_owned(),
    })));
    let _ = rt.frame(0.116);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt.frame(0.120);

    let links = find_nodes_by_role(&tree, "link");
    assert!(
        links.iter().any(|n| node_text(n).contains("Files")),
        "expected file navigation link: {links:?}"
    );
    clear_event_subscription();
}

#[test]
fn url_navigation_and_back_forward_history() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 1200.0),
        Some("http://localhost:3000/torrents"),
    );
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);

    // Clicking torrent link pushes history and loads torrent detail.
    let link_key = format!("torrent-link-{}", sample_hash());
    rt.click(&link_key);
    let _ = rt.frame(0.048);
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            url: format!("http://localhost:3000/torrents/{}", sample_hash()),
            action: HistoryAction::Push,
        }]
    );
    assert!(fake.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt.frame(0.064);
    assert!(rt.accessibility_json().to_string().contains("Trackers"));

    // Clicking back link pushes "/torrents" and loads dashboard.
    rt.click("nav-torrents");
    let _ = rt.frame(0.080);
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            url: "http://localhost:3000/torrents".to_owned(),
            action: HistoryAction::Push,
        }]
    );
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.096);

    // Browser Forward via popstate -> no history push emitted.
    let detail_url = format!("http://localhost:3000/torrents/{}", sample_hash());
    assert!(rt.notify_popstate(&detail_url));
    let _ = rt.frame(0.112);
    assert!(rt.take_history_requests().is_empty());
    assert!(fake.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt.frame(0.128);
    assert!(rt.accessibility_json().to_string().contains("Trackers"));

    // Browser Back via notify_url_change -> no history push emitted.
    assert!(rt.notify_url_change("http://localhost:3000/torrents"));
    let _ = rt.frame(0.144);
    assert!(rt.take_history_requests().is_empty());
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.160);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Matched Files")
    );

    // Unrecognized route renders alert callout.
    assert!(rt.notify_url_change("http://localhost:3000/no/such/page"));
    let _ = rt.frame(0.176);
    let tree = a11y_value(&rt);
    let alerts = find_nodes_by_role(&tree, "alert");
    assert!(
        !alerts.is_empty(),
        "expected alert role on 404 page: {tree}"
    );
    assert!(tree.to_string().contains("Page not found"));
    assert!(tree.to_string().contains("/no/such/page"));
    clear_event_subscription();
}

#[test]
fn all_four_mutations_disable_pending_buttons_and_show_status_or_alert_toasts() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 1200.0), None);
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);

    // 1. Detach file from dashboard -> pending disabled button -> success status toast + refresh.
    rt.click("detach-file-7");
    let _ = rt.frame(0.048);
    assert_eq!(fake.pending_count(), 1);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::DetachFile(id),
            ..
        }) if *id == FileId::new(7)
    ));
    let tree = a11y_value(&rt);
    let pending_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Detaching"))
        .expect("expected Detaching button");
    assert!(
        is_disabled(pending_btn),
        "pending detach button must be disabled: {pending_btn}"
    );
    let _ = rt.try_click("detach-file-7");
    let _ = rt.frame(0.056);
    assert_eq!(
        fake.pending_count(),
        1,
        "disabled button must not dispatch duplicate"
    );

    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "detached 1 file(s)".to_owned(),
    })));
    let _ = rt.frame(0.064);
    let tree = a11y_value(&rt);
    let statuses = find_nodes_by_role(&tree, "status");
    assert!(
        !statuses.is_empty(),
        "expected status live role for ok toast: {tree}"
    );
    assert!(tree.to_string().contains("detached 1 file(s)"));
    assert_eq!(fake.pending_count(), 1, "ok action should trigger refresh");
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.080);

    // 2. Unregister file from dashboard -> pending disabled -> error alert toast.
    rt.click("unregister-file-7");
    let _ = rt.frame(0.096);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::UnregisterFile(id),
            ..
        }) if *id == FileId::new(7)
    ));
    let tree = a11y_value(&rt);
    let pending_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Unregistering"))
        .expect("expected Unregistering button");
    assert!(
        is_disabled(pending_btn),
        "pending unregister button must be disabled: {pending_btn}"
    );

    assert!(fake.reply_next_action(Err(BackendError::Unavailable(
        "seeding loop unavailable".to_owned(),
    ))));
    let _ = rt.frame(0.112);
    let tree = a11y_value(&rt);
    let alerts = find_nodes_by_role(&tree, "alert");
    assert!(
        !alerts.is_empty(),
        "expected alert live role for error toast: {tree}"
    );
    assert!(tree.to_string().contains("seeding loop unavailable"));

    // Navigate to torrent detail for mutations 3 and 4.
    assert!(rt.notify_url_change(&format!("http://localhost:3000/torrents/{}", sample_hash())));
    let _ = rt.frame(0.128);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt.frame(0.144);

    // 3. Detach file from torrent.
    rt.click("detach-torrent-file-7");
    let _ = rt.frame(0.160);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::DetachTorrentFile { hash, file_id },
            ..
        }) if hash.full() == sample_hash() && *file_id == FileId::new(7)
    ));
    let tree = a11y_value(&rt);
    let pending_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Detaching"))
        .expect("expected Detaching button on torrent detail");
    assert!(is_disabled(pending_btn));
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "detached 1 file(s) from torrent".to_owned(),
    })));
    let _ = rt.frame(0.176);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("detached 1 file(s) from torrent")
    );
    assert!(fake.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt.frame(0.192);

    // 4. Download inactive torrent file.
    rt.click("download-file-2");
    let _ = rt.frame(0.208);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::DownloadFile { hash, file_index },
            ..
        }) if hash.full() == sample_hash() && *file_index == FileIndex::new(2)
    ));
    let tree = a11y_value(&rt);
    let pending_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n).contains("Starting"))
        .expect("expected Starting button");
    assert!(is_disabled(pending_btn));
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "Download started: README.txt".to_owned(),
    })));
    let _ = rt.frame(0.224);
    let tree = a11y_value(&rt);
    assert!(!find_nodes_by_role(&tree, "status").is_empty());
    assert!(tree.to_string().contains("Download started: README.txt"));
    clear_event_subscription();
}

#[test]
fn refresh_coalescer_drops_stale_epoch_and_coalesces_events() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 800.0), None);

    // Emit three bursts while first fetch is in flight -> only 1 pending retry allowed.
    fake.emit_data_changed();
    fake.emit_data_changed();
    fake.emit_data_changed();
    let _ = rt.frame(0.032);
    assert_eq!(fake.pending_count(), 1);

    // Finish first request -> triggers exactly 1 coalesced follow-up fetch.
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.048);
    assert_eq!(fake.pending_count(), 1);

    // Finish follow-up -> settles idle.
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.064);
    assert_eq!(fake.pending_count(), 0);

    // Trigger route change while a refresh is in flight and reply stale epoch afterward.
    fake.emit_data_changed();
    let _ = rt.frame(0.080);
    assert_eq!(fake.pending_count(), 1);
    assert!(rt.notify_url_change(&format!("http://localhost:3000/torrents/{}", sample_hash())));
    let _ = rt.frame(0.096);
    // Reply the stale dashboard fetch -> must be dropped cleanly.
    assert!(fake.reply_next_dashboard(Err(BackendError::Http {
        status: 500,
        message: "stale".to_owned(),
    })));
    assert!(fake.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt.frame(0.112);
    let dump = rt.accessibility_json().to_string();
    assert!(dump.contains("linux-iso"));
    assert!(!dump.contains("stale"));
    clear_event_subscription();
}

#[test]
fn bounded_download_poll_runs_only_while_downloading_on_detail_and_dashboard() {
    let fake = FakeBackend::new();
    let detail_route = Route::TorrentDetail(InfoHashHex::new(sample_hash()));
    let mut rt = boot_runtime(&fake, detail_route, (1280.0, 800.0), None);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt.frame(0.032);
    // No downloads -> advancing time triggers zero refreshes.
    let _ = rt.frame(5.0);
    assert_eq!(fake.pending_count(), 0);

    // Reload with active download -> poll arms at ~1.5s and refreshes once due.
    fake.emit_data_changed();
    let _ = rt.frame(5.016);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(true))));
    let _ = rt.frame(5.1);
    assert_eq!(fake.pending_count(), 0);
    let _ = rt.frame(7.0);
    assert_eq!(fake.pending_count(), 1);
    clear_event_subscription();

    // Dashboard polls strictly while at least one download is active.
    let fake_dash = FakeBackend::new();
    let mut rt_dash = boot_runtime(&fake_dash, Route::Dashboard, (1280.0, 800.0), None);
    assert!(
        fake_dash.reply_next_dashboard(Ok(sample_dashboard_with_downloads(vec![sample_download(
            9, "complete"
        ),])))
    );
    let _ = rt_dash.frame(0.032);
    let _ = rt_dash.frame(5.0);
    assert_eq!(fake_dash.pending_count(), 0);

    fake_dash.emit_data_changed();
    let _ = rt_dash.frame(5.016);
    assert!(
        fake_dash.reply_next_dashboard(Ok(sample_dashboard_with_downloads(vec![sample_download(
            9, "pending"
        ),])))
    );
    let _ = rt_dash.frame(5.1);
    assert_eq!(fake_dash.pending_count(), 0);
    let _ = rt_dash.frame(7.0);
    assert_eq!(fake_dash.pending_count(), 1);
    clear_event_subscription();
}

#[test]
fn error_and_not_found_states_render_explicitly() {
    let fake = FakeBackend::new();
    let detail_route = Route::TorrentDetail(InfoHashHex::new(sample_hash()));
    let mut rt = boot_runtime(&fake, detail_route, (1280.0, 800.0), None);
    assert!(fake.reply_next_torrent(Err(BackendError::NotFound("torrent not found".to_owned()))));
    let _ = rt.frame(0.032);
    let tree = a11y_value(&rt);
    assert!(!find_nodes_by_role(&tree, "alert").is_empty());
    assert!(tree.to_string().contains("Torrent not found"));
    assert!(tree.to_string().contains("torrent not found"));
    clear_event_subscription();
}

#[test]
fn action_deduplication_rejects_concurrent_duplicate() {
    let fake = FakeBackend::new();
    let mut state = UiState::new(Route::Dashboard, Arc::new(fake.clone()));
    state.attach_sink(Arc::new(|_| {}));

    assert!(state.trigger_action(ActionKind::DetachFile(FileId::new(7))));
    assert!(!state.trigger_action(ActionKind::DetachFile(FileId::new(7))));
    assert_eq!(fake.pending_count(), 1);
}

fn hex_hash(ch: char) -> String {
    std::iter::repeat_n(ch, 40).collect()
}

fn mixed_filter_dashboard() -> Arc<DashboardViewData> {
    let h_seed = hex_hash('1');
    let h_dl = hex_hash('2');
    let h_stop = hex_hash('3');
    let h_reg = hex_hash('4');
    let h_verify = hex_hash('5');

    let mk_torrent = |hash: &str, name: &str, state: &str, downloading_files: u64| TorrentSummary {
        info_hash: hash.to_owned(),
        name: name.to_owned(),
        state: state.to_owned(),
        meta_version: "v1".to_owned(),
        have_pieces: 5,
        staged_pieces: 0,
        total_pieces: 10,
        uploaded: 0,
        peer_count: 1,
        contributing_files: 1,
        downloading_files,
        download_progress: None,
        status_detail: None,
    };
    let mk_ref = |hash: &str, name: &str, state: &str| FileTorrentRef {
        peer_count: 2,
        uploaded: 256,
        info_hash: hash.to_owned(),
        name: name.to_owned(),
        state: state.to_owned(),
        meta_version: "v1".to_owned(),
        file_index: 0,
        path_in_torrent: format!("{name}.bin"),
        torrent_file_size: 512,
        have_pieces: 10,
        total_pieces: 10,
    };
    let mk_dl = |id: i64, name: &str, state: &str| DownloadSummary {
        sha256: None,
        download_id: id,
        target_path: format!("/srv/downloads/{name}"),
        target_size: 1000,
        state: state.to_owned(),
        bytes_downloaded: 500,
        bytes_verified: 250,
        progress_pct: 25.0,
        source_count: 1,
        peers_connected: 1,
    };
    let mk_file =
        |id: i64, name: &str, paused: bool, torrents: Vec<FileTorrentRef>| ManagedFileSummary {
            sha256: "ab".repeat(32),
            id,
            size: 512,
            paused,
            paths: vec![format!("/srv/files/{name}")],
            torrents,
        };

    DashboardViewData::from_wire(DashboardSnapshot {
        unfinished_scans: Default::default(),
        stats: DashboardStats {
            managed_files: 6,
            matched_files: 6,
            tracked_torrents: 5,
            seeding_torrents: 2,
            active_downloads: 2,
            paused_files: 1,
            resolving_magnets: 0,
        },
        torrents: vec![
            mk_torrent(&h_seed, "tor-seed", "seeding", 0),
            mk_torrent(&h_dl, "tor-dl", "seeding", 1),
            mk_torrent(&h_stop, "tor-stop", "stopped", 0),
            mk_torrent(&h_reg, "tor-reg", "registered", 0),
            mk_torrent(&h_verify, "tor-verify", "verifying", 0),
        ],
        downloads: vec![
            mk_dl(1, "dl-pend.iso", "pending"),
            mk_dl(2, "dl-run.iso", "downloading"),
            mk_dl(3, "dl-done.iso", "complete"),
            mk_dl(4, "dl-fail.iso", "failed"),
            mk_dl(5, "dl-cncl.iso", "cancelled"),
        ],
        files: vec![
            mk_file(
                10,
                "f-seed.bin",
                false,
                vec![mk_ref(&h_seed, "tor-seed", "seeding")],
            ),
            mk_file(
                11,
                "f-stop.bin",
                false,
                vec![mk_ref(&h_stop, "tor-stop", "stopped")],
            ),
            mk_file(
                12,
                "f-mix.bin",
                false,
                vec![
                    mk_ref(&h_stop, "tor-stop", "stopped"),
                    mk_ref(&h_seed, "tor-seed", "seeding"),
                ],
            ),
            mk_file(
                13,
                "f-verify.bin",
                false,
                vec![mk_ref(&h_verify, "tor-verify", "verifying")],
            ),
            mk_file(14, "f-none.bin", false, Vec::new()),
            mk_file(
                15,
                "f-pause.bin",
                true,
                vec![mk_ref(&h_seed, "tor-seed", "seeding")],
            ),
        ],
        scan: None,
    })
}

#[test]
fn filter_chip_counts_match_rendered_rows_across_mixed_states() {
    let data = mixed_filter_dashboard();
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 2400.0), None);
    assert!(fake.reply_next_dashboard(Ok(data.clone())));
    let _ = rt.frame(0.032);

    let torrent_names = ["tor-seed", "tor-dl", "tor-stop", "tor-reg", "tor-verify"];
    let download_names = [
        "dl-pend.iso",
        "dl-run.iso",
        "dl-done.iso",
        "dl-fail.iso",
        "dl-cncl.iso",
    ];
    let file_paths = [
        "/srv/files/f-seed.bin",
        "/srv/files/f-stop.bin",
        "/srv/files/f-mix.bin",
        "/srv/files/f-verify.bin",
        "/srv/files/f-none.bin",
        "/srv/files/f-pause.bin",
    ];

    let expectations = [
        (TransferFilter::All, 16, 5, 5, 6),
        (TransferFilter::Seeding, 4, 2, 0, 2),
        (TransferFilter::Downloading, 3, 1, 2, 0),
        (TransferFilter::Paused, 1, 0, 0, 1),
        (TransferFilter::Stopped, 6, 2, 2, 2),
    ];

    for (filter, total, exp_torrents, exp_downloads, exp_files) in expectations {
        assert_eq!(data.filter_count(filter), total, "filter_count {filter:?}");
        rt.click(filter.key());
        let _ = rt.frame(0.05);
        let tree = a11y_value(&rt);
        let dump = tree.to_string();

        // Chip label matches expected total.
        let chip_label = format!("{} ({total})", filter.label());
        assert!(
            find_nodes_by_role(&tree, "button")
                .iter()
                .any(|n| node_text(n) == chip_label),
            "missing chip label {chip_label:?} in {dump}"
        );

        // Downloads section heading matches rendered download rows.
        let dl_heading = format!("Downloads ({exp_downloads})");
        assert!(
            dump.contains(&dl_heading),
            "missing heading {dl_heading:?} for {filter:?}"
        );

        let rendered_torrents: Vec<&str> = {
            let links = find_nodes_by_role(&tree, "link");
            torrent_names
                .into_iter()
                .filter(|name| links.iter().any(|n| node_text(n) == *name))
                .collect()
        };
        let rendered_downloads: Vec<&str> = {
            let bars = find_nodes_by_role(&tree, "progress-indicator");
            download_names
                .into_iter()
                .filter(|name| bars.iter().any(|n| node_text(n).contains(name)))
                .collect()
        };
        let rendered_files: Vec<&str> = file_paths
            .into_iter()
            .filter(|path| dump.contains(path))
            .collect();

        assert_eq!(
            rendered_torrents.len(),
            exp_torrents,
            "torrents for {filter:?}: {rendered_torrents:?}"
        );
        assert_eq!(
            rendered_downloads.len(),
            exp_downloads,
            "downloads for {filter:?}: {rendered_downloads:?}"
        );
        assert_eq!(
            rendered_files.len(),
            exp_files,
            "files for {filter:?}: {rendered_files:?}"
        );
        assert_eq!(
            rendered_torrents.len() + rendered_downloads.len() + rendered_files.len(),
            data.filter_count(filter),
            "rendered total != filter_count for {filter:?}"
        );

        if filter == TransferFilter::Seeding {
            assert!(rendered_files.contains(&"/srv/files/f-seed.bin"));
            assert!(rendered_files.contains(&"/srv/files/f-mix.bin"));
            assert!(!rendered_files.contains(&"/srv/files/f-stop.bin"));
            assert!(!rendered_files.contains(&"/srv/files/f-verify.bin"));
            assert!(!rendered_files.contains(&"/srv/files/f-pause.bin"));
        }
        if filter == TransferFilter::Downloading {
            assert_eq!(rendered_downloads, vec!["dl-pend.iso", "dl-run.iso"]);
            assert!(!rendered_downloads.contains(&"dl-done.iso"));
        }
        if filter == TransferFilter::Stopped {
            assert_eq!(rendered_torrents, vec!["tor-stop", "tor-reg"]);
            assert_eq!(rendered_downloads, vec!["dl-fail.iso", "dl-cncl.iso"]);
            assert_eq!(
                rendered_files,
                vec!["/srv/files/f-stop.bin", "/srv/files/f-none.bin"]
            );
        }
    }
    clear_event_subscription();
}

#[test]
fn late_magnet_reply_does_not_close_switched_upload_composer() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 1200.0),
        Some("http://localhost:3000/torrents"),
    );
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);

    rt.click("open-magnet-composer");
    let _ = rt.frame(0.040);
    rt.update(|s, _tx| {
        s.magnet_uri_edit_mut().unwrap().text =
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_owned();
    });
    let _ = rt.frame(0.048);
    rt.click("submit-magnet");
    let _ = rt.frame(0.056);

    // Switch to Upload and select a file while magnet request is still in flight.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.064);
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.072);
    assert!(fake.reply_next_pick(Ok(("keep-me.torrent".to_owned(), b"d4:infod1:xe".to_vec()))));
    let _ = rt.frame(0.080);

    // Late magnet success arrives -> toast & refresh run, Upload composer stays intact!
    assert!(fake.reply_next_magnet(
        Ok(ActionOutcome {
            ok: true,
            message: "Magnet added late".to_owned(),
        }),
        Some(InfoHashHex::new(sample_hash())),
    ));
    let _ = rt.frame(0.088);

    assert!(
        matches!(
            rt.state.composer(),
            AddComposer::Upload {
                file_name: Some(name),
                ..
            } if name == "keep-me.torrent"
        ),
        "expected Upload composer to remain open with keep-me.torrent intact"
    );
    let dump = rt.accessibility_json().to_string();
    assert!(dump.contains("Magnet added late"));
    assert!(dump.contains("keep-me.torrent"));
    assert!(!rt.state.is_action_pending(&ActionKey::new("add-magnet")));
    assert_eq!(
        fake.pending_count(),
        1,
        "magnet success should refresh dashboard"
    );
    clear_event_subscription();
}

#[test]
fn late_upload_reply_after_close_or_navigation_does_not_force_navigate() {
    // Subcase A: closed composer on Dashboard.
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 1200.0),
        Some("http://localhost:3000/torrents"),
    );
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);

    rt.click("open-upload-composer");
    let _ = rt.frame(0.040);
    let torrent_file = FileHandle::from_bytes("late.torrent", b"d4:name4:lateee".to_vec());
    rt.update(|s, _tx| {
        s.on_torrent_files_dropped(&[torrent_file]);
    });
    let _ = rt.frame(0.048);
    rt.click("submit-upload");
    let _ = rt.frame(0.056);

    rt.click("cancel-composer");
    let _ = rt.frame(0.064);
    assert!(matches!(rt.state.composer(), AddComposer::Closed));

    assert!(fake.reply_next_upload(
        Ok(ActionOutcome {
            ok: true,
            message: "Uploaded late.torrent".to_owned(),
        }),
        Some(InfoHashHex::new(sample_hash())),
    ));
    let _ = rt.frame(0.072);

    assert_eq!(rt.state.route(), &Route::Dashboard);
    assert!(rt.take_history_requests().is_empty());
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Uploaded late.torrent")
    );
    assert!(
        !rt.state
            .is_action_pending(&ActionKey::new("upload-torrent"))
    );
    assert_eq!(
        fake.pending_count(),
        1,
        "late upload success should refresh dashboard"
    );
    clear_event_subscription();

    // Subcase B: navigated to another torrent detail while composer stayed open.
    let fake2 = FakeBackend::new();
    let mut rt2 = boot_runtime(
        &fake2,
        Route::Dashboard,
        (1280.0, 1200.0),
        Some("http://localhost:3000/torrents"),
    );
    assert!(fake2.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt2.frame(0.032);

    rt2.click("open-upload-composer");
    let _ = rt2.frame(0.040);
    let torrent_file2 = FileHandle::from_bytes("nav.torrent", b"d4:name3:navee".to_vec());
    rt2.update(|s, _tx| {
        s.on_torrent_files_dropped(&[torrent_file2]);
    });
    let _ = rt2.frame(0.048);
    rt2.click("submit-upload");
    let _ = rt2.frame(0.056);

    let other_route = Route::TorrentDetail(InfoHashHex::new(other_hash()));
    assert!(rt2.notify_url_change(&format!("http://localhost:3000/torrents/{}", other_hash())));
    let _ = rt2.frame(0.064);
    assert!(fake2.reply_next_torrent(Ok(sample_torrent(false))));
    let _ = rt2.frame(0.072);
    assert_eq!(rt2.state.route(), &other_route);

    assert!(fake2.reply_next_upload(
        Ok(ActionOutcome {
            ok: true,
            message: "Uploaded nav.torrent".to_owned(),
        }),
        Some(InfoHashHex::new(sample_hash())),
    ));
    let _ = rt2.frame(0.080);

    assert_eq!(rt2.state.route(), &other_route);
    assert!(rt2.take_history_requests().is_empty());
    assert!(
        rt2.accessibility_json()
            .to_string()
            .contains("Uploaded nav.torrent")
    );
    assert_eq!(
        fake2.pending_count(),
        1,
        "late upload success should refresh active route"
    );
    clear_event_subscription();
}

#[test]
fn late_file_pick_does_not_reopen_or_overwrite_composer() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 1200.0), None);
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);

    // 1. Start file pick -> close composer -> late Ok reply must NOT reopen Upload.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.040);
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.048);
    rt.click("cancel-composer");
    let _ = rt.frame(0.056);
    assert!(fake.reply_next_pick(Ok(("stale.torrent".to_owned(), b"d4:infod1:xe".to_vec()))));
    let _ = rt.frame(0.064);
    assert!(matches!(rt.state.composer(), AddComposer::Closed));
    assert!(
        !rt.accessibility_json()
            .to_string()
            .contains("stale.torrent")
    );

    // 2. Start file pick -> switch to Magnet -> late Ok reply must NOT reopen Upload.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.072);
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.080);
    rt.click("open-magnet-composer");
    let _ = rt.frame(0.088);
    assert!(fake.reply_next_pick(Ok(("stale2.torrent".to_owned(), b"d4:infod1:xe".to_vec()))));
    let _ = rt.frame(0.096);
    assert!(matches!(rt.state.composer(), AddComposer::Magnet { .. }));
    assert!(
        !rt.accessibility_json()
            .to_string()
            .contains("stale2.torrent")
    );

    // 3. Start file pick -> close -> reopen fresh Upload -> late Ok reply must NOT populate fresh draft.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.104);
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.112);
    rt.click("cancel-composer");
    let _ = rt.frame(0.120);
    rt.click("open-upload-composer");
    let _ = rt.frame(0.128);
    assert!(fake.reply_next_pick(Ok(("stale3.torrent".to_owned(), b"d4:infod1:xe".to_vec()))));
    let _ = rt.frame(0.136);
    assert!(matches!(
        rt.state.composer(),
        AddComposer::Upload {
            file_name: None,
            file_bytes: None,
            ..
        }
    ));
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("No file selected")
    );

    // 4. Start file pick -> close -> late Err reply must NOT show stale toast.
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.144);
    rt.click("cancel-composer");
    let _ = rt.frame(0.152);
    assert!(fake.reply_next_pick(Err("stale read failed".to_owned())));
    let _ = rt.frame(0.160);
    assert!(matches!(rt.state.composer(), AddComposer::Closed));
    assert!(rt.state.toast().is_none());
    clear_event_subscription();
}

#[test]
fn late_submission_reply_does_not_discard_edits_in_same_composer() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 1200.0), None);
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.016);

    // 1. Submit magnet A, edit URI to magnet B in the same composer, then deliver A's success.
    rt.click("open-magnet-composer");
    let _ = rt.frame(0.024);
    rt.update(|s, _| {
        s.magnet_uri_edit_mut().unwrap().text =
            "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned();
    });
    let _ = rt.frame(0.032);
    rt.click("submit-magnet");
    let _ = rt.frame(0.040);

    rt.update(|s, _| {
        s.magnet_uri_edit_mut().unwrap().text =
            "magnet:?xt=urn:btih:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned();
    });
    let _ = rt.frame(0.048);
    assert!(fake.reply_next_magnet(
        Ok(ActionOutcome {
            ok: true,
            message: "Added magnet A".to_owned(),
        }),
        Some(InfoHashHex::new(sample_hash())),
    ));
    let _ = rt.frame(0.056);

    assert!(
        matches!(rt.state.composer(), AddComposer::Magnet { uri, .. } if uri.text.contains("bbbb")),
        "late magnet A reply must not close edited magnet B composer"
    );
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Added magnet A")
    );

    // 2. Submit upload with dir A, edit data_dir to dir B in the same composer, then deliver A's success.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.064);
    rt.update(|s, _| {
        s.set_upload_file("demo.torrent".to_owned(), b"d4:infod1:xe".to_vec());
        s.upload_data_dir_edit_mut().unwrap().text = "/data/a".to_owned();
    });
    let _ = rt.frame(0.072);
    rt.click("submit-upload");
    let _ = rt.frame(0.080);

    rt.update(|s, _| {
        s.upload_data_dir_edit_mut().unwrap().text = "/data/b".to_owned();
    });
    let _ = rt.frame(0.088);
    assert!(fake.reply_next_upload(
        Ok(ActionOutcome {
            ok: true,
            message: "Uploaded A".to_owned(),
        }),
        Some(InfoHashHex::new(sample_hash())),
    ));
    let _ = rt.frame(0.096);

    assert!(
        matches!(rt.state.composer(), AddComposer::Upload { data_dir, .. } if data_dir.text == "/data/b"),
        "late upload A reply must not close edited upload B composer"
    );
    assert_eq!(rt.state.route(), &Route::Dashboard);
    assert!(rt.take_history_requests().is_empty());
    clear_event_subscription();
}

#[test]
fn settings_route_renders_and_manages_tracker_list_urls() {
    assert_eq!(Route::parse("/settings"), Route::Settings);
    assert_eq!(Route::Settings.canonical_path(), "/settings");

    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 800.0), None);
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);

    // Navigate from Dashboard header button to /settings.
    rt.click("open-settings");
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.route(), &Route::Settings);
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            action: HistoryAction::Push,
            url: "/settings".to_owned(),
        }]
    );

    let list_url = "https://raw.githubusercontent.com/ngosang/trackerslist/refs/heads/master/trackers_best.txt";
    assert!(fake.reply_next_tracker_settings(Ok(
        crate::domain::TrackerListSettingsViewData::from_wire(TrackerListSettingsSnapshot {
            urls: vec![list_url.to_owned()],
            active_tracker_count: 1,
            trackers: vec!["udp://tracker.opentrackr.org:1337/announce".to_owned()],
            sources: vec![TrackerListSourceStatus {
                url: list_url.to_owned(),
                tracker_count: 1,
                last_error: None,
                last_fetched_at: Some("2026-12-22T12:00:00Z".to_owned()),
            }],
            last_refreshed_at: Some("2026-12-22T12:00:00Z".to_owned()),
        })
    )));
    let _ = rt.frame(0.048);

    let tree = rt.accessibility_json().to_string();
    assert!(tree.contains("Tracker List URLs (1)"));
    assert!(tree.contains("Active Public Trackers (1)"));
    assert!(tree.contains("udp://tracker.opentrackr.org:1337/announce"));

    // Add a second URL and verify PUT action + input clear on success.
    let second_url = "https://lists.example/more.txt";
    rt.update(|s, _| {
        s.tracker_url_edit_mut().text = second_url.to_owned();
    });
    let _ = rt.frame(0.064);
    rt.click("add-tracker-list-url");
    let _ = rt.frame(0.080);

    assert!(fake.history().contains(&FakeRequest::Action {
        action: ActionKind::SaveTrackerListUrls(vec![list_url.to_owned(), second_url.to_owned()]),
        action_id: 1,
    }));

    // Trigger an SSE refresh while PUT is in flight to simulate a stale GET racing PUT.
    fake.emit_data_changed();
    let _ = rt.frame(0.088);

    let after_add =
        crate::domain::TrackerListSettingsViewData::from_wire(TrackerListSettingsSnapshot {
            urls: vec![list_url.to_owned(), second_url.to_owned()],
            active_tracker_count: 2,
            trackers: vec![
                "udp://tracker.opentrackr.org:1337/announce".to_owned(),
                "https://t2.example/announce".to_owned(),
            ],
            sources: vec![
                TrackerListSourceStatus {
                    url: list_url.to_owned(),
                    tracker_count: 1,
                    last_error: None,
                    last_fetched_at: Some("2026-12-22T12:00:00Z".to_owned()),
                },
                TrackerListSourceStatus {
                    url: second_url.to_owned(),
                    tracker_count: 1,
                    last_error: None,
                    last_fetched_at: Some("2026-12-22T12:01:00Z".to_owned()),
                },
            ],
            last_refreshed_at: Some("2026-12-22T12:01:00Z".to_owned()),
        });
    assert!(fake.reply_next_tracker_settings_action(Ok((
        ActionOutcome {
            ok: true,
            message: "Saved tracker lists: 2 tracker(s) from 2 list(s)".to_owned(),
        },
        after_add,
    ))));
    let _ = rt.frame(0.096);
    assert!(rt.state.tracker_url_edit().text.is_empty());

    // A stale pre-PUT GET reply must not overwrite the authoritative PUT snapshot.
    assert!(fake.reply_next_tracker_settings(Ok(
        crate::domain::TrackerListSettingsViewData::from_wire(TrackerListSettingsSnapshot {
            urls: vec![list_url.to_owned()],
            active_tracker_count: 1,
            trackers: vec!["udp://tracker.opentrackr.org:1337/announce".to_owned()],
            sources: vec![TrackerListSourceStatus {
                url: list_url.to_owned(),
                tracker_count: 1,
                last_error: None,
                last_fetched_at: Some("2026-12-22T12:00:00Z".to_owned()),
            }],
            last_refreshed_at: Some("2026-12-22T12:00:00Z".to_owned()),
        })
    )));
    let _ = rt.frame(0.104);

    // Rapid third URL addition submits all 3 URLs rather than overwriting the second.
    let third_url = "https://lists.example/third.txt";
    rt.update(|s, _| {
        s.tracker_url_edit_mut().text = third_url.to_owned();
    });
    let _ = rt.frame(0.112);
    rt.click("add-tracker-list-url");
    let _ = rt.frame(0.120);
    assert!(fake.history().contains(&FakeRequest::Action {
        action: ActionKind::SaveTrackerListUrls(vec![
            list_url.to_owned(),
            second_url.to_owned(),
            third_url.to_owned(),
        ]),
        action_id: 2,
    }));

    // Complete save #2 so saving is no longer pending, then click Refresh now.
    let after_third =
        crate::domain::TrackerListSettingsViewData::from_wire(TrackerListSettingsSnapshot {
            urls: vec![
                list_url.to_owned(),
                second_url.to_owned(),
                third_url.to_owned(),
            ],
            active_tracker_count: 3,
            trackers: vec![
                "udp://tracker.opentrackr.org:1337/announce".to_owned(),
                "https://t2.example/announce".to_owned(),
                "https://t3.example/announce".to_owned(),
            ],
            sources: vec![],
            last_refreshed_at: Some("2026-12-22T12:02:00Z".to_owned()),
        });
    assert!(fake.reply_next_tracker_settings_action(Ok((
        ActionOutcome {
            ok: true,
            message: "Saved tracker lists: 3 tracker(s) from 3 list(s)".to_owned(),
        },
        after_third,
    ))));
    let _ = rt.frame(0.124);

    // Refresh action triggers POST /api/settings/trackers/refresh and blocks concurrent URL saves.
    rt.click("refresh-tracker-lists");
    let _ = rt.frame(0.128);
    assert!(fake.history().contains(&FakeRequest::Action {
        action: ActionKind::RefreshTrackerLists,
        action_id: 3,
    }));
    rt.update(|s, _| {
        s.tracker_url_edit_mut().text = "https://lists.example/blocked.txt".to_owned();
        assert!(
            !s.add_tracker_list_url(),
            "save must be serialized behind in-flight refresh"
        );
    });

    clear_event_subscription();
}

#[test]
fn scan_composer_dispatches_scan_and_renders_progress_and_matched_v1_v2_partial_files() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Dashboard, (1280.0, 1400.0), None);
    assert!(fake.reply_next_dashboard(Ok(empty_dashboard())));
    let _ = rt.frame(0.032);

    // Open Scan Directory composer, toggle dotfiles, enter directory path, submit.
    rt.click("open-scan-composer");
    let _ = rt.frame(0.048);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Scan Directory")
    );

    rt.click("scan-include-dotfiles");
    rt.update(|s, _| {
        s.scan_path_edit_mut().unwrap().text = "/srv/incomplete".to_owned();
    });
    let _ = rt.frame(0.064);

    rt.click("submit-scan");
    let _ = rt.frame(0.080);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::ScanDirectory {
                path,
                include_dotfiles: true,
            },
            ..
        }) if path == "/srv/incomplete"
    ));

    // Action succeeds -> composer closes and dashboard refreshes with active scan + matched v1/v2 files.
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "Scanning /srv/incomplete".to_owned(),
    })));
    let _ = rt.frame(0.096);
    rt.update(|s, _| {
        assert!(matches!(s.composer(), AddComposer::Closed));
    });

    let matched_dash = DashboardViewData::from_wire(DashboardSnapshot {
        unfinished_scans: Default::default(),
        stats: DashboardStats {
            managed_files: 120,
            matched_files: 2,
            tracked_torrents: 2,
            seeding_torrents: 2,
            active_downloads: 0,
            paused_files: 0,
            resolving_magnets: 0,
        },
        torrents: vec![
            TorrentSummary {
                info_hash: sample_hash().to_owned(),
                name: "v1-archive".to_owned(),
                state: "seeding".to_owned(),
                meta_version: "v1".to_owned(),
                have_pieces: 4,
                staged_pieces: 0,
                total_pieces: 10,
                uploaded: 0,
                peer_count: 1,
                contributing_files: 1,
                downloading_files: 0,
                download_progress: None,
                status_detail: None,
            },
            TorrentSummary {
                info_hash: other_hash().to_owned(),
                name: "v2-release".to_owned(),
                state: "seeding".to_owned(),
                meta_version: "v2".to_owned(),
                have_pieces: 8,
                staged_pieces: 0,
                total_pieces: 8,
                uploaded: 0,
                peer_count: 2,
                contributing_files: 1,
                downloading_files: 0,
                download_progress: None,
                status_detail: None,
            },
        ],
        files: vec![
            ManagedFileSummary {
                sha256: "ab".repeat(32),
                id: 101,
                size: 163_840,
                paused: false,
                paths: vec!["/srv/incomplete/swiss_cheese.dat".to_owned()],
                torrents: vec![FileTorrentRef {
                    peer_count: 2,
                    uploaded: 256,
                    info_hash: sample_hash().to_owned(),
                    name: "v1-archive".to_owned(),
                    state: "seeding".to_owned(),
                    meta_version: "v1".to_owned(),
                    file_index: 0,
                    path_in_torrent: "archive.tar".to_owned(),
                    torrent_file_size: 163_840,
                    have_pieces: 4,
                    total_pieces: 10,
                }],
            },
            ManagedFileSummary {
                sha256: "ab".repeat(32),
                id: 102,
                size: 131_072,
                paused: false,
                paths: vec!["/srv/incomplete/renamed_v2.iso".to_owned()],
                torrents: vec![FileTorrentRef {
                    peer_count: 2,
                    uploaded: 256,
                    info_hash: other_hash().to_owned(),
                    name: "v2-release".to_owned(),
                    state: "seeding".to_owned(),
                    meta_version: "v2".to_owned(),
                    file_index: 0,
                    path_in_torrent: "release.iso".to_owned(),
                    torrent_file_size: 131_072,
                    have_pieces: 8,
                    total_pieces: 8,
                }],
            },
        ],
        downloads: Vec::new(),
        scan: Some(ScanStatusSummary {
            pipeline: Some(btdefrag_web_types::ScanPipeline {
                run_id: Some(9),
                discovery_complete: true,
                prepared: 80,
                active_jobs: 4,
                pending_registration: 10,
                pending_edits: true,
                registration_idle_ms: 15000,
                early_pages: 2,
                elapsed_ms: 17000,
                ..Default::default()
            }),
            active: true,
            phase: "registering".to_owned(),
            path: "/srv/incomplete".to_owned(),
            files_found: 120,
            files_registered: 60,
            files_skipped: 10,
            current_path: "/srv/incomplete/swiss_cheese.dat".to_owned(),
            rates: Some(btdefrag_web_types::ScanRates {
                bytes_hashed: 104857600,
                bytes_processed: 104857600,
                bytes_remaining: 3145728000,
                elapsed_ms: 2000,
            }),
            errors: Vec::new(),
            error: None,
        }),
    });
    assert!(fake.reply_next_dashboard(Ok(matched_dash)));
    let _ = rt.frame(0.112);

    let json = rt.accessibility_json().to_string();
    for stage in [
        "Complete · 120 found",
        "4 active · 40 unfinished",
        "10 pending · edits queued · no output for 15s",
        "2 early batches checked",
        "0:00:17 elapsed",
    ] {
        assert!(json.contains(stage), "{stage}");
    }
    assert!(json.contains("50.0 MiB/s · 35.0 files/s"));
    assert!(json.contains("ETA 0h 01m"));
    assert!(json.contains("Matched Files (2)"));
    assert!(json.contains("v1-archive"));
    assert!(json.contains("v2-release"));
    assert!(json.contains("Partial 4/10 (40%)"));
    assert!(json.contains("Complete"));

    // Filter to Partial shows only the swiss-cheese v1 file.
    rt.click(TransferFilter::Partial.key());
    let _ = rt.frame(0.128);
    let partial_json = rt.accessibility_json().to_string();
    assert!(partial_json.contains("swiss_cheese.dat"));
    assert!(!partial_json.contains("renamed_v2.iso"));

    clear_event_subscription();
}

#[test]
fn scan_invalidations_and_timers_do_not_reload_collections_or_lose_mutations() {
    for route in [Route::Files, Route::Dashboard] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, route.clone(), (1280., 800.), None);
        let mut scan: ScanStatusSummary = serde_json::from_value(serde_json::json!({
            "active":true,"phase":"registering","path":"/srv","files_found":12,
            "files_registered":1,"files_skipped":0,"current_path":"","errors":[],"error":null
        }))
        .unwrap();
        scan.pipeline = Some(btdefrag_web_types::ScanPipeline {
            run_id: Some(11),
            lease: Some(7),
            ..Default::default()
        });
        let load = || {
            if route == Route::Files {
                let mut page = library_page("/linux.iso", sample_hash().into(), None);
                Arc::make_mut(&mut page).scan = Some(scan.clone());
                assert!(fake.reply_next_library(Ok(page)));
            } else {
                let mut page = empty_dashboard();
                Arc::make_mut(&mut page).scan = Some(scan.clone().into());
                assert!(fake.reply_next_dashboard(Ok(page)));
            }
        };
        load();
        let _ = rt.frame(0.032);
        fake.emit_scan_progress();
        fake.emit_scan_progress();
        let _ = rt.frame(0.064);
        assert_eq!(fake.pending_count(), 1);
        let mut updated = scan.clone();
        updated.files_found = 12345;
        assert!(fake.reply_next_scan(Ok(Some(updated))));
        let _ = rt.frame(0.096);
        assert!(rt.accessibility_json().to_string().contains("12345 found"));
        assert_eq!(fake.pending_count(), 0);
        let _ = rt.frame(3.);
        assert!(matches!(
            fake.history().last(),
            Some(FakeRequest::Scan { .. })
        ));
        fake.emit_data_changed();
        let _ = rt.frame(3.016);
        assert!(fake.reply_next_scan(Ok(Some(scan.clone()))));
        let _ = rt.frame(3.032);
        load();
        let _ = rt.frame(3.048);
        fake.emit_scan_progress();
        let _ = rt.frame(3.064);
        let mut next = scan.clone();
        next.pipeline.as_mut().unwrap().lease = Some(8);
        assert!(fake.reply_next_scan(Ok(Some(next))));
        let _ = rt.frame(3.08);
        load();
        clear_event_subscription();
    }
}

#[test]
fn verification_progress_distinguishes_attempts_from_completed_checks() {
    use btdefrag_web_types::{MatchStep, ScanMatching, ScanPipeline};
    let status: ScanStatusSummary = serde_json::from_value(serde_json::json!({
        "active":true,"phase":"reconciling","path":"/srv","files_found":10,
        "files_registered":9,"files_skipped":1,"current_path":"","errors":[],"error":null
    }))
    .unwrap();
    let mut item = crate::domain::ScanStatusItem::from(status);
    item.pipeline = Some(ScanPipeline {
        matching: Some(ScanMatching {
            step: MatchStep::Retrying,
            attempt: 2,
            checks: 17,
            retries: 3,
            ..Default::default()
        }),
        last_progress_ms_ago: 7000,
        reconciliation_ms: 92000,
        ..Default::default()
    });
    let stages = item.stages();
    let text = &stages.last().unwrap().1;
    for expected in [
        "Retrying verification",
        "match attempt 2",
        "17 checks finished",
        "3 verification retries",
        "last update 7s ago",
        "92s total",
    ] {
        assert!(text.contains(expected), "{text}");
    }
}

#[test]
fn file_library_shows_stalled_registration_while_discovery_advances() {
    let legacy: ScanStatusSummary = serde_json::from_value(serde_json::json!({
        "active":true,"phase":"registering","path":"/srv/incoming","files_found":10500,
        "files_registered":9000,"files_skipped":200,"current_path":"","errors":[],"error":null
    }))
    .unwrap();
    assert!(legacy.pipeline.is_none());
    for width in [390., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(
            &fake,
            Route::Files,
            (width, 1200.),
            Some("http://localhost:3000/"),
        );
        let mut page = library_page("/linux.iso", sample_hash().into(), None);
        Arc::make_mut(&mut page)
            .unfinished_scans
            .runs
            .push(btdefrag_web_types::ScanRun {
                id: 31,
                exhausted_reads: false,
                paused: false,
                lease: 4,
                first_root: "/offline/media".into(),
                root_count: 2,
                include_dotfiles: true,
                discovery_pending: true,
                registration_pending: false,
                verification_pending: true,
                recovery_issue: Some(btdefrag_web_types::ScanRootIssue::Changed),
            });
        Arc::make_mut(&mut page).scan = Some(ScanStatusSummary {
            pipeline: Some(btdefrag_web_types::ScanPipeline {
                run_id: Some(72),
                lease: Some(13),
                elapsed_ms: 7343000,
                active_jobs: 12,
                capacity_waiters: 3,
                oldest_job_ms: Some(15999),
                discovery_step: Some(btdefrag_web_types::DiscoveryStep::Enumerating),
                failures: Some(btdefrag_web_types::ScanFailures {
                    discovery: 1,
                    exhausted_reads: 2,
                    registration: 3,
                    ..Default::default()
                }),
                errors: 6,
                prepared: 10200,
                pending_registration: 1000,
                registration_bytes: 64 * 1024 * 1024,
                preparation_bytes: 1024 * 1024 * 1024,
                oldest_receipt_ms: Some(92500),
                additions: Some(btdefrag_web_types::AdditionStep::WaitingForWriter),
                edits: Some(btdefrag_web_types::EditStep::Queued),
                pending_edits: true,
                registration_idle_ms: 79000,
                retries: 3,
                pending_retries: 1,
                early_pages: 29,
                ..Default::default()
            }),
            ..legacy.clone()
        });
        assert!(fake.reply_next_library(Ok(page)));
        let _ = rt.frame(0.048);
        let tree = rt.accessibility_json().to_string();
        for output in [
            "Scan 31 · 2 roots",
            "/offline/media",
            "Pending: discovery, verification",
            "Restore the original mount",
            "Searching · 10500 found · reading directory",
            "12 active · 300 unfinished · 1.0 GiB",
            "64.0 MiB · oldest 92s",
            "additions waiting for database writer",
            "edits waiting for catalog",
            "3 waiting for hash capacity · oldest job 15s",
            "Failed · discovery: 1 · read retry limit: 2 · registration: 3",
            "no output for 79s",
            "29 early batches checked",
            "2:02:23 elapsed",
        ] {
            assert!(tree.contains(output), "{width}: {output}");
        }
        assert!(!tree.contains("ETA "));
        assert!(tree.contains("Resume scan"));
        assert!(tree.contains("Cancel scan"));
        rt.click("cancel-scan-72");
        let _ = rt.frame(0.052);
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("Discard checkpoint")
        );
        rt.click("keep-scan-72");
        let _ = rt.frame(0.056);
        assert!(!fake.history().iter().any(|entry| matches!(
            entry,
            FakeRequest::Action {
                action: ActionKind::CancelScan { .. },
                ..
            }
        )));
        rt.click("pause-scan-72");
        let _ = rt.frame(0.064);
        assert!(matches!(
            fake.history().last(),
            Some(FakeRequest::Action {
                action: ActionKind::PauseScan { id: 72, lease: 13 },
                ..
            })
        ));
        assert!(!fake.history().iter().any(|entry| matches!(
            entry,
            FakeRequest::Action {
                action: ActionKind::ResumeScan { .. },
                ..
            }
        )));
        clear_event_subscription();
    }
}

#[test]
fn checkpoint_pages_keep_library_search_and_reject_late_reads() {
    use btdefrag_web_types::{ScanRun, ScanRunPage};
    assert_eq!(
        Route::scan_window("/api/library".into(), Some(14)),
        "/api/library?scan_after=14"
    );
    assert_eq!(
        Route::scan_window("/api/library?q=x&after=abc".into(), Some(14)),
        "/api/library?q=x&after=abc&scan_after=14"
    );
    for route in [Route::parse("/files?q=albums"), Route::Dashboard] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, route.clone(), (390., 1400.), None);
        let reply = |id: Option<i64>, next| {
            let runs = id
                .into_iter()
                .map(|id| ScanRun {
                    id,
                    lease: 7,
                    paused: true,
                    exhausted_reads: false,
                    first_root: format!("/root-{id}"),
                    root_count: 1,
                    include_dotfiles: false,
                    discovery_pending: false,
                    registration_pending: true,
                    verification_pending: false,
                    recovery_issue: None,
                })
                .collect();
            let scans = ScanRunPage { runs, next };
            if route == Route::Dashboard {
                let mut page = empty_dashboard();
                Arc::make_mut(&mut page).unfinished_scans = scans;
                assert!(fake.reply_next_dashboard(Ok(page)));
            } else {
                let mut page = library_page("/linux.iso", sample_hash().into(), None);
                Arc::make_mut(&mut page).unfinished_scans = scans;
                assert!(fake.reply_next_library(Ok(page)));
            }
        };
        reply(Some(14), Some(14));
        let _ = rt.frame(0.032);
        fake.emit_data_changed();
        let _ = rt.frame(0.048);
        rt.click("next-scans");
        let _ = rt.frame(0.064);
        match fake.history().last().unwrap() {
            FakeRequest::Library {
                query,
                scan_after: Some(14),
                ..
            } => assert_eq!(query.q, "albums"),
            FakeRequest::Dashboard {
                scan_after: Some(14),
                ..
            } => assert_eq!(route, Route::Dashboard),
            other => panic!("wrong page: {other:?}"),
        }
        reply(Some(13), Some(13));
        let _ = rt.frame(0.08);
        assert!(!rt.accessibility_json().to_string().contains("/root-13"));
        reply(Some(20), None);
        let _ = rt.frame(0.096);
        assert!(rt.accessibility_json().to_string().contains("/root-20"));
        fake.emit_data_changed();
        let _ = rt.frame(0.112);
        reply(None, None);
        let _ = rt.frame(0.128);
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("No more unfinished scans")
        );
        rt.click("first-scans");
        let _ = rt.frame(0.144);
        assert!(matches!(
            fake.history().last(),
            Some(
                FakeRequest::Library {
                    scan_after: None,
                    ..
                } | FakeRequest::Dashboard {
                    scan_after: None,
                    ..
                }
            )
        ));
        reply(Some(14), None);
        let _ = rt.frame(0.16);
        assert!(rt.accessibility_json().to_string().contains("/root-14"));
        rt.click("cancel-scan-14");
        let _ = rt.frame(0.176);
        rt.click("cancel-scan-14");
        let _ = rt.frame(0.192);
        let Some(FakeRequest::Action { action, .. }) = fake.history().last().cloned() else {
            panic!("missing cancellation")
        };
        assert_eq!(
            action.method_and_path(),
            ("POST", "/api/scans/14/cancel?lease=7".into())
        );
        clear_event_subscription();
    }
}

#[test]
fn resume_checkpoint_sends_only_the_displayed_id_and_lease() {
    for retry in [false, true] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(
            &fake,
            Route::Files,
            (390., 1200.),
            Some("http://localhost:3000/"),
        );
        let mut page = library_page("/linux.iso", sample_hash().into(), None);
        Arc::make_mut(&mut page)
            .unfinished_scans
            .runs
            .push(btdefrag_web_types::ScanRun {
                id: 19,
                exhausted_reads: true,
                paused: true,
                lease: 7,
                first_root: "/offline".into(),
                root_count: 3,
                include_dotfiles: false,
                discovery_pending: false,
                registration_pending: true,
                verification_pending: true,
                recovery_issue: Some(btdefrag_web_types::ScanRootIssue::Unavailable),
            });
        assert!(fake.reply_next_library(Ok(page)));
        let _ = rt.frame(0.048);
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("Scan 19 · Paused")
        );
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("Resume and retry reads")
        );
        rt.click(if retry {
            "retry-scan-19"
        } else {
            "resume-scan-19"
        });
        let _ = rt.frame(0.064);
        let expected = if retry {
            "/api/scans/19/resume?lease=7&retry_reads=true"
        } else {
            "/api/scans/19/resume?lease=7"
        };
        let history = fake.history();
        let Some(FakeRequest::Action { action, .. }) = history.last() else {
            panic!("missing resume")
        };
        assert_eq!(action.method_and_path(), ("POST", expected.to_owned()));
        assert!(rt.state.is_action_pending(&action.key()));
        clear_event_subscription();
    }
}

#[test]
fn pending_magnet_displays_fetching_state_polls_and_cancels() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 1200.0),
        Some("http://localhost:3000/torrents"),
    );
    let magnet_hash = "0123456789abcdef0123456789abcdef01234567";
    let dash = DashboardViewData::from_wire(DashboardSnapshot {
        unfinished_scans: Default::default(),
        stats: DashboardStats {
            managed_files: 0,
            matched_files: 0,
            tracked_torrents: 0,
            seeding_torrents: 0,
            active_downloads: 0,
            paused_files: 0,
            resolving_magnets: 1,
        },
        torrents: vec![TorrentSummary {
            info_hash: magnet_hash.to_owned(),
            name: "Ubuntu ISO".to_owned(),
            state: "fetching_metadata".to_owned(),
            meta_version: String::new(),
            have_pieces: 1,
            staged_pieces: 0,
            total_pieces: 4,
            uploaded: 0,
            peer_count: 2,
            contributing_files: 0,
            downloading_files: 0,
            download_progress: None,
            status_detail: Some("Fetching metadata (1/4 pieces, 2 peers)".to_owned()),
        }],
        files: Vec::new(),
        downloads: Vec::new(),
        scan: None,
    });
    assert!(fake.reply_next_dashboard(Ok(dash)));
    let _ = rt.frame(0.032);

    let dump = rt.accessibility_json().to_string();
    assert!(dump.contains("Ubuntu ISO"));
    assert!(dump.contains("fetching metadata"));
    assert!(dump.contains("1 resolving"));
    assert!(dump.contains("Fetching metadata (1/4 pieces, 2 peers)"));

    // Clicking Cancel dispatches DELETE /api/magnets/{hash}.
    rt.click(&format!("cancel-magnet-{magnet_hash}"));
    let _ = rt.frame(0.048);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::CancelMagnet(h),
            ..
        }) if h.full() == magnet_hash
    ));
    clear_event_subscription();
}
