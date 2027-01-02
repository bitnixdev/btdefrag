use std::sync::Arc;

use btdefrag_web_types::{
    ActionOutcome, ActivitySnapshot, DownloadSummary, FileTorrentRef, ScanStatusSummary,
    TorrentSummary, TrackerListSettingsSnapshot, TrackerListSourceStatus,
};
use rune::{FileHandle, HistoryAction, HistoryRequest, Runtime};
use serde_json::Value;

use super::*;
use crate::backend::{BackendError, FakeBackend, FakeRequest};
use crate::domain::{
    ActionKey, ActionKind, ActivityViewData, ByteSize, DownloadId, DownloadStatus, FileId,
    InfoHashHex, ProgressRatio, TorrentStatus, parse_http_error_message, upload_torrent_path,
};
use crate::state::AddComposer;

mod browse;
mod uploads;

fn sample_hash() -> &'static str {
    "0123456789abcdef0123456789abcdef01234567"
}

fn other_hash() -> &'static str {
    "fedcba9876543210fedcba9876543210fedcba98"
}

fn sample_activity() -> Arc<ActivityViewData> {
    sample_activity_with_downloads(Vec::new())
}

fn sample_activity_with_downloads(downloads: Vec<DownloadSummary>) -> Arc<ActivityViewData> {
    ActivityViewData::from_wire(ActivitySnapshot {
        default_download_dir: None,
        uploads: vec![],
        unfinished_scans: Default::default(),
        pending: vec![
            serde_json::from_value(serde_json::json!({
                "info_hash":sample_hash(), "name":"docs-pack", "state":"failed",
                "have_pieces":0, "total_pieces":0, "uploaded":0, "peer_count":0,
                "contributing_files":0, "downloading_files":0
            }))
            .unwrap(),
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

fn empty_activity() -> Arc<ActivityViewData> {
    ActivityViewData::from_wire(ActivitySnapshot {
        default_download_dir: None,
        uploads: vec![],
        unfinished_scans: Default::default(),
        pending: Vec::new(),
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

fn sample_torrent(downloading: bool) -> Arc<btdefrag_web_types::BrowsePage> {
    use btdefrag_web_types::{BrowseDetails, BrowseDownload, BrowseMember, BrowsePieces};
    let mut page = browse::shared(false);
    let p = Arc::make_mut(&mut page);
    p.inspector = None;
    let torrent = p.active.as_mut().unwrap();
    torrent.name = "linux-iso".into();
    torrent.size = 20480;
    torrent.uploaded = 4096;
    torrent.files = 3;
    torrent.peer_count = 2;
    p.torrents.rows = vec![torrent.clone()];
    p.details = Some(BrowseDetails {
        swarm: None,
        history: None,
        piece_length: 1024,
        staged_pieces: 2,
        trackers: vec!["https://tracker.example".into()],
        configured_public_trackers: None,
        status_detail: None,
    });
    p.pieces = Some(BrowsePieces {
        have: 10,
        staged: 2,
        total: 20,
    });
    p.members.rows[0].path = "iso/linux.iso".into();
    p.members.rows.push(BrowseMember {
        index: 1,
        kind: Default::default(),
        path: "iso/sha256.txt".into(),
        size: 1000,
        file: None,
        disk_path: None,
        download: downloading.then(|| BrowseDownload {
            id: 42,
            state: "downloading".into(),
            target_path: "/srv/media/sha256.txt".into(),
            bytes_downloaded: 750,
            bytes_verified: 500,
            target_size: 1000,
            peers_connected: 3,
        }),
        have_pieces: 0,
        total_pieces: 1,
        also_in: vec![],
    });
    p.members.rows.push(BrowseMember {
        index: 2,
        path: "iso/README.txt".into(),
        size: 256,
        download: None,
        ..p.members.rows[1].clone()
    });
    page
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

#[test]
fn dark_surfaces_follow_the_app_even_on_a_light_system() {
    let mut rt = boot_runtime(&FakeBackend::new(), Route::home(), (1280., 800.), None);
    for (time, dark) in [(0.032, false), (0.048, true), (0.064, false)] {
        rt.set_system_dark(dark);
        let _ = rt.frame(time);
        assert!(rt.surface_dark(), "system dark = {dark}");
    }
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

    assert_eq!(Route::parse("http://localhost:3000/"), Route::home());
    assert_eq!(Route::parse("/?tab=files#top"), Route::home());
    assert_eq!(
        Route::parse(&format!(
            "http://localhost:3000/torrents/{}?x=1",
            sample_hash()
        )),
        InfoHashHex::new(sample_hash()).browse()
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
    assert_eq!(
        upload_torrent_path(None),
        "/api/torrents/upload?background=true"
    );
    assert_eq!(
        upload_torrent_path(Some("   ")),
        "/api/torrents/upload?background=true"
    );
    assert_eq!(
        upload_torrent_path(Some("/srv/data dir")),
        "/api/torrents/upload?background=true&data_directory=%2Fsrv%2Fdata%20dir"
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
        ActionKind::DownloadFiles {
            hash,
            selection: btdefrag_web_types::DownloadFilesRequest {
                file_indices: vec![2],
                ..Default::default()
            }
        }
        .method_and_path(),
        (
            "POST",
            format!("/api/torrents/{}/files/download", sample_hash())
        )
    );
}

fn library_page(
    path: &str,
    hash: String,
    next: Option<String>,
) -> Arc<btdefrag_web_types::BrowsePage> {
    use btdefrag_web_types::{BrowseFile, BrowseInspector, BrowsePage, BrowseWindow};
    let file = BrowseFile {
        id: 7,
        sha256: hash,
        path: Some(path.to_owned()),
        size: 2048,
        paused: false,
        locations: 1,
        sources: 0,
    };
    Arc::new(BrowsePage {
        total_files: 1,
        files: BrowseWindow {
            rows: vec![file.clone()],
            previous: None,
            next,
        },
        inspector: Some(BrowseInspector {
            file,
            sources: Default::default(),
            paths: Default::default(),
        }),
        ..Default::default()
    })
}

#[test]
fn folder_and_cursor_navigation_drop_stale_pages_and_roundtrip_literal_paths() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::parse("/files"), (1100., 1200.), None);
    let folder = "/a+b/#1 & 50%/音/".to_string();
    let page = btdefrag_web_types::BrowsePage {
        unfinished_scans: Default::default(),
        folders: btdefrag_web_types::BrowseWindow {
            rows: vec![btdefrag_web_types::BrowseFolder {
                path: folder.clone(),
                torrents: None,
                files: Some(65),
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(fake.reply_next_library(Ok(Arc::new(page))));
    let _ = rt.frame(0.032);
    rt.click(&format!("dir-{folder}"));
    let _ = rt.frame(0.048);
    let cursor = format!("{folder}first.flac");
    assert!(fake.reply_next_library(Ok(library_page(
        &cursor,
        "ab".repeat(32),
        Some(cursor.clone())
    ))));
    let _ = rt.frame(0.064);
    rt.click("Next-files");
    let _ = rt.frame(0.080);
    let route = rt.state.route().clone();
    assert_eq!(route, Route::parse(&route.canonical_path()));
    assert!(
        matches!(fake.history().last(),Some(FakeRequest::Library{query,..}) if query.folder==folder && query.results==cursor)
    );
    rt.update(|s, tx| {
        s.library_edit_mut().text = "name+".into();
        s.search_library(tx);
    });
    assert!(
        matches!(fake.history().last(),Some(FakeRequest::Library{query,..}) if query.folder==folder && query.q=="name+" && query.results.is_empty())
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
    let mut rt = boot_runtime(&fake, Route::Activity, (1100., 1200.), None);
    let mut download = sample_download(55, "complete");
    download.sha256 = Some("ab".repeat(32));
    assert!(fake.reply_next_activity(Ok(sample_activity_with_downloads(vec![download]))));
    let _ = rt.frame(0.032);
    rt.click("download-file-55");
    let _ = rt.frame(0.048);
    assert_eq!(
        rt.state.route().canonical_path(),
        format!("/?view=files&file={}", "ab".repeat(32))
    );
}

#[test]
fn file_navigation_preserves_content_identity_and_distinguishes_swarm_coverage() {
    use btdefrag_web_types::{LocationSnapshot, LocationState};
    let hash = "ab".repeat(32);
    assert_eq!(Route::parse("/files"), Route::parse("/?view=files"));
    assert_eq!(Route::parse("/torrents"), Route::home());
    assert!(matches!(
        Route::parse(&format!("/files/{}", sample_hash())),
        Route::NotFound(_)
    ));
    let path = format!("/?view=files&file={hash}");
    assert_eq!(Route::parse(&format!("/files/{hash}")), Route::parse(&path));
    assert_eq!(
        Route::parse(&format!("/files/{}", hash.to_uppercase())).canonical_path(),
        path
    );
    for width in [390.0, 1280.0] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(
            &fake,
            Route::parse("/files"),
            (width, 1600.0),
            Some("http://localhost:3000/files"),
        );
        assert!(fake.reply_next_library(Ok(library_page("/linux.iso", hash.clone(), None))));
        let _ = rt.frame(0.048);
        let dump = rt.accessibility_json().to_string();
        assert!(dump.contains("linux.iso") && !dump.contains("File #8"));
        rt.click_by_role("button", "Inspect /linux.iso");
        let _ = rt.frame(0.052);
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
        let mut page = library_page("/srv/linux.iso", hash.clone(), None);
        let inspector = Arc::make_mut(&mut page).inspector.as_mut().unwrap();
        inspector.file.locations = 2;
        inspector.file.sources = 2;
        inspector.sources.rows = vec![
            membership.clone(),
            FileTorrentRef {
                file_index: 2,
                path_in_torrent: "copy.iso".into(),
                have_pieces: 1,
                total_pieces: 50,
                ..membership.clone()
            },
            FileTorrentRef {
                info_hash: other_hash().into(),
                name: "Release B".into(),
                ..membership
            },
        ];
        inspector.paths.rows = vec![
            LocationSnapshot {
                path: "/srv/linux.iso".into(),
                state: LocationState::Present(2048),
            },
            LocationSnapshot {
                path: "/srv/backup/linux.iso".into(),
                state: LocationState::Present(1),
            },
        ];
        assert!(fake.reply_next_library(Ok(page)));
        let _ = rt.frame(0.080);
        let dump = rt.accessibility_json().to_string();
        for expected in [
            &hash,
            "Full size",
            "Source torrents (2)",
            "2 seeding",
            "Disk paths (2)",
            "1 full size",
            "1 byte on disk",
            "<1%",
            "9/10",
            "1/50 pieces",
            "copy.iso",
            "Release B",
            other_hash(),
        ] {
            assert!(dump.contains(expected), "{expected}");
        }
        rt.click(&format!("source-{}-1", sample_hash()));
        let _ = rt.frame(0.096);
        let query = rt.state.route().library_query().unwrap();
        assert_eq!(query.torrent, sample_hash());
        assert_eq!(query.file, hash);
        assert_eq!(query.subset, btdefrag_web_types::MemberFilter::All);
    }
}

#[test]
fn activity_filters_distinguish_destinations_and_keep_original_download_actions() {
    for width in [320., 840., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::Activity, (width, 970.), None);
        let downloads = (1..=403)
            .map(|i| DownloadSummary {
                target_path: format!("/srv/copy-{i}/ubuntu.iso"),
                ..sample_download(
                    i,
                    match i {
                        1 => "downloading",
                        403 => "pending",
                        402 => "failed",
                        _ => "complete",
                    },
                )
            })
            .collect();
        assert!(fake.reply_next_activity(Ok(sample_activity_with_downloads(downloads))));
        let _ = rt.frame(0.032);
        let tree = rt.accessibility_json().to_string();
        assert!(tree.contains("/srv/copy-1") && !tree.contains("/srv/copy-403"));
        for (scope, count) in [("complete", 400), ("failed", 1), ("active", 2)] {
            rt.click(&format!("downloads-{scope}"));
            let _ = rt.frame(0.048);
            let tree = rt.accessibility_json().to_string();
            assert!(tree.contains(&format!("Downloads ({count})")));
            assert!(
                tree.contains("docs-pack"),
                "download filters must leave magnets alone"
            );
            assert_eq!(tree.contains("/srv/copy-402"), scope == "failed");
        }
        rt.click("search-filter");
        rt.key(rune::KeyEvent {
            key: rune::Key::Text("COPY-403".into()),
            mods: Default::default(),
        });
        let _ = rt.frame(0.064);
        assert!(rt.find("cancel-download-403").is_some());
        assert!(rt.find("cancel-download-1").is_none());
        assert_eq!(fake.pending_count(), 0);
        rt.click("cancel-download-403");
        assert!(matches!(fake.history().last(),
            Some(FakeRequest::Action { action: ActionKind::CancelDownload(id), .. })
            if *id == DownloadId::new(403)
        ));
        clear_event_subscription();
    }
}

#[test]
fn incomplete_transfers_never_round_to_empty_or_complete() {
    for total in [100_000, 1_000_000_000, 1_i64 << 52] {
        for (have, expected) in [
            (0, "0.0%"),
            (1, "<0.1%"),
            (total - 1, ">99.9%"),
            (total, "100.0%"),
        ] {
            let download = crate::domain::DownloadItem::from(DownloadSummary {
                target_size: total,
                bytes_verified: have,
                progress_pct: 0.,
                ..sample_download(12, "downloading")
            });
            assert_eq!(ProgressRatio::new(have, total).percent_text(), expected);
            assert_eq!(download.progress_text(), expected);
        }
    }
}

#[test]
fn activity_limits_search_to_downloads_and_pending_magnets() {
    for width in [390., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::Activity, (width, 1200.), None);
        assert!(
            fake.reply_next_activity(Ok(sample_activity_with_downloads(vec![sample_download(
                9,
                "downloading"
            )])))
        );
        let _ = rt.frame(0.032);
        let dump = rt.accessibility_json().to_string();
        assert!(dump.contains("ubuntu.iso") && dump.contains("docs-pack"));
        assert!(!dump.contains("Matched Files"));
        for (i, term) in ["docs", "ubuntu", "absent"].iter().enumerate() {
            rt.update(|s, _| s.search_edit_mut().text = term.to_string());
            let _ = rt.frame(0.048 + 0.016 * i as f64);
            let dump = rt.accessibility_json().to_string();
            assert_eq!(dump.contains("docs-pack"), i == 0);
            assert_eq!(dump.contains("ubuntu.iso"), i == 1);
        }
        clear_event_subscription();
    }
}

#[test]
fn composers_focus_their_first_control_and_cancel_returns_to_the_trigger() {
    for width in [320., 560., 1040., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::Activity, (width, 800.), None);
        assert!(fake.reply_next_activity(Ok(empty_activity())));
        let _ = rt.frame(0.032);
        for (i, (trigger, control)) in [
            ("open-magnet-composer", "magnet-uri-input"),
            ("open-upload-composer", "choose-torrent-file"),
            ("open-scan-composer", "scan-path-input"),
        ]
        .into_iter()
        .enumerate()
        {
            let start = i as f64 * 0.1;
            rt.click(trigger);
            let _ = rt.frame(start + 0.048);
            // Rune puts keyboard focus on the editor inside the field. Exercise
            // that control directly without another click or a model update.
            if control == "magnet-uri-input" {
                rt.key(rune::KeyEvent {
                    key: rune::Key::Text("magnet:?".into()),
                    mods: Default::default(),
                });
                let _ = rt.frame(start + 0.064);
                assert!(
                    matches!(rt.state.composer(), AddComposer::Magnet { uri, .. } if uri.text == "magnet:?")
                );
            } else if control == "choose-torrent-file" {
                let focused = rt
                    .elements()
                    .into_iter()
                    .find(|e| e.focused)
                    .and_then(|e| e.key);
                assert_eq!(focused.as_deref(), Some(control), "choose at {width}");
                rt.key(rune::KeyEvent {
                    key: rune::Key::Enter,
                    mods: Default::default(),
                });
                let _ = rt.frame(start + 0.064);
                assert!(rt.file_dialog_multiple(), "picker at {width}");
                rt.resolve_file_dialog_handles(None).unwrap();
            } else {
                rt.key(rune::KeyEvent {
                    key: rune::Key::Text("/srv/public".into()),
                    mods: Default::default(),
                });
                let _ = rt.frame(start + 0.064);
                assert!(
                    matches!(rt.state.composer(), AddComposer::Scan { path, .. } if path.text == "/srv/public")
                );
                rt.click_by_role("checkbox", "Include dotfiles");
                assert!(matches!(
                    rt.state.composer(),
                    AddComposer::Scan {
                        include_dotfiles: true,
                        fast: false,
                        ..
                    }
                ));
            }
            rt.click("cancel-composer");
            let _ = rt.frame(start + 0.080);
            assert!(
                rt.elements()
                    .iter()
                    .any(|el| el.key.as_deref() == Some(trigger) && el.focused),
                "{trigger} at {width}"
            );
        }
        assert_eq!(fake.pending_count(), 0);
        clear_event_subscription();
    }
}

#[test]
fn retry_activity_keeps_the_open_magnet_draft_and_history() {
    for width in [320., 840., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(
            &fake,
            Route::Activity,
            (width, 760.),
            Some("http://localhost:3000/activity"),
        );
        rt.click("open-magnet-composer");
        let uri = format!("magnet:?xt=urn:btih:{}", sample_hash());
        rt.update(|s, _| {
            s.magnet_uri_edit_mut().unwrap().text.clone_from(&uri);
            s.magnet_output_dir_edit_mut().unwrap().text = "/disk/incoming".into();
        });
        assert!(fake.reply_next_activity(Err(BackendError::Unavailable("Offline".into()))));
        let _ = rt.frame(0.032);
        assert!(rt.accessibility_json().to_string().contains("Offline"));
        rt.click("retry-page");
        assert_eq!(fake.pending_count(), 1);
        assert!(fake.reply_next_activity(Ok(sample_activity())));
        let _ = rt.frame(0.064);
        assert!(rt.take_history_requests().is_empty());
        assert!(rt.find("downloads-section").is_some());
        assert!(rt.find("retry-page").is_none());
        assert!(matches!(
            rt.state.composer(),
            AddComposer::Magnet { uri: edit, output_dir }
            if edit.text == uri && output_dir.text == "/disk/incoming"
        ));
        clear_event_subscription();
    }
}

#[test]
fn server_directory_fills_every_composer_and_preserves_edits_while_loading() {
    let default_path = "/srv/media";
    for (opener, edit) in [
        (
            "open-magnet-composer",
            UiState::magnet_output_dir_edit_mut as fn(&mut UiState) -> Option<&mut rune::TextEdit>,
        ),
        ("open-upload-composer", UiState::upload_data_dir_edit_mut),
        ("open-scan-composer", UiState::scan_path_edit_mut),
    ] {
        for (ready, typed) in [(true, false), (false, false), (false, true)] {
            let fake = FakeBackend::new();
            let mut rt = boot_runtime(&fake, Route::Activity, (420., 900.), None);
            let mut data = empty_activity();
            Arc::make_mut(&mut data).default_download_dir = Some(default_path.into());
            if ready {
                assert!(fake.reply_next_activity(Ok(data.clone())));
                let _ = rt.frame(0.032);
            }
            rt.click(opener);
            let _ = rt.frame(0.048);
            if typed {
                rt.update(move |s, _| *edit(s).unwrap() = rune::TextEdit::new("/custom"));
            }
            if !ready {
                assert!(fake.reply_next_activity(Ok(data)));
            }
            let _ = rt.frame(0.064);
            if typed {
                rt.update(move |s, _| assert_eq!(edit(s).unwrap().text, "/custom"));
                rt.click("use-default-directory");
                let _ = rt.frame(0.080);
            }
            rt.update(move |s, _| assert_eq!(edit(s).unwrap().text, default_path));
            assert!(
                rt.accessibility_json()
                    .to_string()
                    .contains("Server default")
            );
            if opener == "open-scan-composer" {
                rt.update(|s, _| {
                    s.scan_path_edit_mut().unwrap().text.clear();
                    assert!(s.submit_scan());
                });
                assert!(matches!(fake.history().last(), Some(FakeRequest::Action {
                    action: ActionKind::ScanDirectory {path, ..}, ..
                }) if path == default_path));
            }
            clear_event_subscription();
        }
    }
}

#[test]
fn magnet_editor_wraps_and_enter_inserts_a_newline_without_submitting() {
    for width in [320., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::Activity, (width, 880.), None);
        assert!(fake.reply_next_activity(Ok(empty_activity())));
        let _ = rt.frame(0.032);
        rt.click("open-magnet-composer");
        let _ = rt.frame(0.048);
        for key in [
            rune::Key::Text("magnet:?xt=urn:btih:".into()),
            rune::Key::Enter,
        ] {
            rt.key(rune::KeyEvent {
                key,
                mods: Default::default(),
            });
        }
        let _ = rt.frame(0.064);
        assert!(
            matches!(rt.state.composer(), AddComposer::Magnet{uri,..} if uri.text.ends_with('\n'))
        );
        assert_eq!(fake.pending_count(), 0);
        clear_event_subscription();
    }
}

#[test]
fn magnet_and_upload_composers_submit_and_navigate() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Activity,
        (1280.0, 1200.0),
        Some("http://localhost:3000/activity"),
    );
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.032);

    // Open magnet composer; submit is disabled until URI entered.
    rt.click("open-magnet-composer");
    let _ = rt.frame(0.048);
    let tree = a11y_value(&rt);
    let submit_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n) == "Add magnet")
        .expect("expected Add magnet submit button");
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
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.112);

    assert!(
        rt.state
            .toast()
            .is_some_and(|toast| toast.message() == "Magnet added")
    );

    // Open upload composer; drop rejected file then valid .torrent file.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.128);
    let tree = a11y_value(&rt);
    let upload_btn = find_nodes_by_role(&tree, "button")
        .into_iter()
        .find(|n| node_text(n) == "Upload")
        .expect("expected Upload button");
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

    // Rune returns the same file handles for picks and drops.
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.152);
    assert!(rt.file_dialog_handles() && rt.file_dialog_multiple());
    rt.resolve_file_dialog_handles(Some(vec![FileHandle::from_bytes(
        "picked.torrent",
        b"d4:infod1:xe".to_vec(),
    )]))
    .unwrap();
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
            action: ActionKind::UploadTorrent { file, .. },
            ..
        }) if file.0.name() == "demo.torrent" && file.0.read_bytes().unwrap() == b"d4:name4:demoee"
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
    assert_eq!(rt.state.route(), &uploaded_hash.browse());
    let upload_tree = a11y_value(&rt);
    assert!(!find_nodes_by_role(&upload_tree, "status").is_empty());
    assert!(upload_tree.to_string().contains("Uploaded demo.torrent"));
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            url: format!("http://localhost:3000/?torrent={}&info=true", sample_hash()),
            action: HistoryAction::Push,
        }]
    );
    clear_event_subscription();
}

#[test]
fn torrent_sidebar_and_transfer_controls_share_the_browse_list() {
    for (state, verb, busy, action) in [
        (
            "seeding",
            "Stop",
            "Stopping",
            ActionKind::StopTorrent(InfoHashHex::new(sample_hash())),
        ),
        (
            "stopped",
            "Start",
            "Starting",
            ActionKind::StartTorrent(InfoHashHex::new(sample_hash())),
        ),
        (
            "registered",
            "Start",
            "Starting",
            ActionKind::StartTorrent(InfoHashHex::new(sample_hash())),
        ),
    ] {
        let fake = FakeBackend::new();
        let route = InfoHashHex::new(sample_hash()).browse();
        let mut rt = boot_runtime(&fake, route, (1280., 1000.), None);
        let mut data = sample_torrent(true);
        let page = Arc::make_mut(&mut data);
        page.active.as_mut().unwrap().state = state.into();
        page.torrents.rows[0].state = state.into();
        assert!(fake.reply_next_library(Ok(data)));
        let _ = rt.frame(0.032);
        let dump = rt.accessibility_json().to_string();
        for expected in [
            "linux-iso",
            sample_hash(),
            "Verified pieces",
            "12/20",
            "60%",
            "In library",
            "0/1 pieces",
            "4.0 KiB uploaded",
            "2 peers",
            "Staged pieces",
            "Piece size",
            "1.0 KiB",
            "Copy info hash",
            "20.0 KiB",
            "Trackers",
            "https://tracker.example",
            "iso/linux.iso",
            "downloading",
            "iso/README.txt",
            "Download",
        ] {
            assert!(dump.contains(expected), "missing detail text {expected}");
        }
        assert!(rt.find("browse-members").is_some() && rt.find("torrent-info").is_some());
        rt.click(&format!(
            "{}-torrent-{}",
            verb.to_lowercase(),
            sample_hash()
        ));
        let _ = rt.frame(0.048);
        assert!(
            matches!(fake.history().last(),Some(FakeRequest::Action { action: sent,.. }) if *sent==action)
        );
        assert!(
            find_nodes_by_role(&a11y_value(&rt), "button")
                .iter()
                .any(|n| node_text(n).contains(busy) && is_disabled(n))
        );
        assert!(fake.reply_next_action(Ok(ActionOutcome {
            ok: true,
            message: "updated".into()
        })));
        let _ = rt.frame(0.064);
        assert!(fake.reply_next_library(Ok(sample_torrent(true))));
        let _ = rt.frame(0.080);
        rt.click("member-1");
        let _ = rt.frame(0.096);
        assert!(rt.find("torrent-info").is_none());
        assert!(rt.find("entry-1").is_some());
        assert_eq!(fake.pending_count(), 0);
        let tree = a11y_value(&rt);
        let bars = find_nodes_by_role(&tree, "progress-indicator");
        assert_eq!(bars.len(), 1);
        assert!(node_text(bars[0]).contains("iso/sha256.txt"));
        assert_eq!(
            bars[0].get("value").and_then(Value::as_str),
            Some("50.0% — 500 B / 1000 B")
        );
        assert!(tree.to_string().contains("3 peers"));
        rt.click("cancel-entry-42");
        let _ = rt.frame(0.112);
        assert!(
            matches!(fake.history().last(),Some(FakeRequest::Action{action:ActionKind::CancelDownload(id),..}) if *id==DownloadId::new(42))
        );
        assert!(
            find_nodes_by_role(&a11y_value(&rt), "button")
                .iter()
                .any(|n| node_text(n).contains("Cancelling") && is_disabled(n))
        );
        assert!(fake.reply_next_action(Ok(ActionOutcome {
            ok: true,
            message: "cancelled".into()
        })));
        let _ = rt.frame(0.128);
        assert!(fake.reply_next_library(Ok(sample_torrent(false))));
        let _ = rt.frame(0.144);
        assert!(rt.find("cancel-entry-42").is_none());
        assert!(rt.find("select-1").is_some());
        clear_event_subscription();
    }
}

#[test]
fn staged_downloads_count_toward_verified_totals_but_do_not_enable_seeding() {
    for (staged, details, expected) in [
        (3196, None, "3,196/14,264"),
        (3196, Some(3196), "3,196/14,264"),
        (0, Some(3196), "3,196/14,264"), // Legacy servers only supplied details.
        (0, Some(0), "0/14,264"),
    ] {
        let fake = FakeBackend::new();
        let route = Route::browse(btdefrag_web_types::BrowseQuery {
            torrent: sample_hash().into(),
            info: details.is_some(),
            ..Default::default()
        });
        let mut rt = boot_runtime(&fake, route, (1400., 1100.), None);
        let mut data = sample_torrent(true);
        let page = Arc::make_mut(&mut data);
        page.active.as_mut().unwrap().state = "registered".into();
        page.pieces.as_mut().unwrap().have = 0;
        page.pieces.as_mut().unwrap().staged = staged;
        page.pieces.as_mut().unwrap().total = 14264;
        if let Some(count) = details {
            page.details.as_mut().unwrap().staged_pieces = count;
        } else {
            page.details = None;
        }
        assert!(fake.reply_next_library(Ok(data)));
        let _ = rt.frame(0.032);
        let dump = rt.accessibility_json().to_string();
        assert!(dump.contains(&format!("{expected} pieces")));
        assert_eq!(
            dump.contains("Staged pieces"),
            details.is_some_and(|n| n > 0)
        );
        assert!(!dump.contains("Start seeding"));
    }
}

#[test]
fn torrent_details_separate_supplied_hosts_from_public_tracker_settings() {
    for (status, supplied, count, expected) in [
        ("registered", true, 20, "Private torrents"),
        ("fetching_metadata", true, 20, "Magnet trackers run first"),
        ("fetching_metadata", false, 1, "find peers for metadata"),
        ("registered", false, 0, "Add tracker lists"),
    ] {
        let fake = FakeBackend::new();
        let route = InfoHashHex::new(sample_hash()).browse();
        let mut rt = boot_runtime(&fake, route, (1280., 1000.), None);
        let mut page = sample_torrent(false);
        let data = Arc::make_mut(&mut page);
        data.active.as_mut().unwrap().state = status.into();
        let details = data.details.as_mut().unwrap();
        if !supplied {
            details.trackers.clear();
        }
        details.configured_public_trackers = Some(count);
        assert!(fake.reply_next_library(Ok(page)));
        let _ = rt.frame(0.032);
        let dump = rt.accessibility_json().to_string();
        assert_eq!(dump.contains("https://tracker.example"), supplied);
        assert!(
            dump.contains(expected),
            "{status} {supplied} {count} missing {expected}"
        );
        assert!(dump.contains(&format!("Configured public trackers ({count})")));
        assert!(dump.contains(if status == "registered" {
            "Trackers from torrent"
        } else {
            "Trackers from magnet"
        }));
        rt.click("configured-public-trackers");
        let _ = rt.frame(0.048);
        assert_eq!(rt.state.route(), &Route::Settings);
        clear_event_subscription();
    }
}

#[test]
fn url_navigation_and_back_forward_history() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Activity,
        (1280.0, 1200.0),
        Some("http://localhost:3000/activity"),
    );
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.032);

    // Clicking torrent link pushes history and loads torrent detail.
    let link_key = format!("torrent-link-{}", sample_hash());
    rt.click(&link_key);
    let _ = rt.frame(0.048);
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            url: format!("http://localhost:3000/?torrent={}&info=true", sample_hash()),
            action: HistoryAction::Push,
        }]
    );
    assert!(fake.reply_next_library(Ok(sample_torrent(false))));
    let _ = rt.frame(0.064);
    assert!(rt.accessibility_json().to_string().contains("Trackers"));

    // Clicking back link pushes "/activity" and loads activity.
    rt.click("nav-activity");
    let _ = rt.frame(0.080);
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            url: "http://localhost:3000/activity".to_owned(),
            action: HistoryAction::Push,
        }]
    );
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.096);

    // Browser Forward via popstate -> no history push emitted.
    let detail_url = format!("http://localhost:3000/torrents/{}", sample_hash());
    assert!(rt.notify_popstate(&detail_url));
    let _ = rt.frame(0.112);
    assert!(rt.take_history_requests().is_empty());
    assert!(fake.reply_next_library(Ok(sample_torrent(false))));
    let _ = rt.frame(0.128);
    assert!(rt.accessibility_json().to_string().contains("Trackers"));

    // Browser Back via notify_url_change -> no history push emitted.
    assert!(rt.notify_url_change("http://localhost:3000/activity"));
    let _ = rt.frame(0.144);
    assert!(rt.take_history_requests().is_empty());
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.160);
    assert!(rt.accessibility_json().to_string().contains("Magnets (1)"));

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
    let hash = "ab".repeat(32);
    let detail = library_page("/data/test", hash.clone(), None);
    let mut rt = boot_runtime(
        &fake,
        Route::parse(&format!("/files/{hash}")),
        (1280.0, 1200.0),
        None,
    );
    assert!(fake.reply_next_library(Ok(detail.clone())));
    let _ = rt.frame(0.032);

    // 1. Open file actions inside Browse. Detach disables while pending.
    rt.click("manage-file");
    let _ = rt.frame(0.040);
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
    assert!(fake.reply_next_library(Ok(detail.clone())));
    let _ = rt.frame(0.080);

    // 2. Unregister file from the inspector -> pending disabled -> error alert toast.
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

    // Open the linked file from a legacy torrent URL for mutations 3 and 4.
    assert!(rt.notify_url_change(&format!("http://localhost:3000/torrents/{}", sample_hash())));
    let _ = rt.frame(0.128);
    assert!(fake.reply_next_library(Ok(sample_torrent(false))));
    let _ = rt.frame(0.144);

    // 3. Detach file from torrent.
    rt.click("member-0");
    assert!(fake.reply_next_library(Ok(browse::shared(false))));
    let _ = rt.frame(0.148);
    rt.click("manage-file");
    let _ = rt.frame(0.152);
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
    assert!(fake.reply_next_library(Ok(sample_torrent(false))));
    let _ = rt.frame(0.192);

    // 4. Download inactive torrent file.
    rt.click("member-2");
    let _ = rt.frame(0.2);
    rt.click("download-entry");
    let _ = rt.frame(0.208);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Action {
            action: ActionKind::DownloadFiles { hash, selection },
            ..
        }) if hash.full() == sample_hash() && selection.file_indices == [2]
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
    let mut rt = boot_runtime(&fake, Route::Activity, (1280.0, 800.0), None);

    // Emit three bursts while first fetch is in flight -> only 1 pending retry allowed.
    fake.emit_data_changed();
    fake.emit_data_changed();
    fake.emit_data_changed();
    let _ = rt.frame(0.032);
    assert_eq!(fake.pending_count(), 1);

    // Finish first request -> triggers exactly 1 coalesced follow-up fetch.
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.048);
    assert_eq!(fake.pending_count(), 1);

    // Finish follow-up -> settles idle.
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.064);
    assert_eq!(fake.pending_count(), 0);

    // Trigger route change while a refresh is in flight and reply stale epoch afterward.
    fake.emit_data_changed();
    let _ = rt.frame(0.080);
    assert_eq!(fake.pending_count(), 1);
    assert!(rt.notify_url_change(&format!("http://localhost:3000/torrents/{}", sample_hash())));
    let _ = rt.frame(0.096);
    // Reply the stale activity fetch -> must be dropped cleanly.
    assert!(fake.reply_next_activity(Err(BackendError::Http {
        status: 500,
        message: "stale".to_owned(),
    })));
    assert!(fake.reply_next_library(Ok(sample_torrent(false))));
    let _ = rt.frame(0.112);
    let dump = rt.accessibility_json().to_string();
    assert!(dump.contains("linux-iso"));
    assert!(!dump.contains("stale"));
    clear_event_subscription();
}

#[test]
fn bounded_download_poll_runs_only_while_downloading_in_browse_and_activity() {
    let fake = FakeBackend::new();
    let detail_route = InfoHashHex::new(sample_hash()).browse();
    let mut rt = boot_runtime(&fake, detail_route, (1280.0, 800.0), None);
    assert!(fake.reply_next_library(Ok(sample_torrent(false))));
    let _ = rt.frame(0.032);
    // No downloads -> advancing time triggers zero refreshes.
    let _ = rt.frame(5.0);
    assert_eq!(fake.pending_count(), 0);

    // Reload with active download -> poll arms at ~1.5s and refreshes once due.
    fake.emit_data_changed();
    let _ = rt.frame(5.016);
    assert!(fake.reply_next_library(Ok(sample_torrent(true))));
    let _ = rt.frame(5.1);
    assert_eq!(fake.pending_count(), 0);
    let _ = rt.frame(7.0);
    assert_eq!(fake.pending_count(), 1);
    clear_event_subscription();

    // Activity polls strictly while at least one download is active.
    let fake_dash = FakeBackend::new();
    let mut rt_dash = boot_runtime(&fake_dash, Route::Activity, (1280.0, 800.0), None);
    assert!(
        fake_dash.reply_next_activity(Ok(sample_activity_with_downloads(vec![sample_download(
            9, "complete"
        ),])))
    );
    let _ = rt_dash.frame(0.032);
    let _ = rt_dash.frame(5.0);
    assert_eq!(fake_dash.pending_count(), 0);

    fake_dash.emit_data_changed();
    let _ = rt_dash.frame(5.016);
    assert!(
        fake_dash.reply_next_activity(Ok(sample_activity_with_downloads(vec![sample_download(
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
    let detail_route = InfoHashHex::new(sample_hash()).browse();
    let mut rt = boot_runtime(&fake, detail_route, (1280.0, 800.0), None);
    assert!(fake.reply_next_library(Ok(Arc::new(Default::default()))));
    let _ = rt.frame(0.032);
    let tree = a11y_value(&rt);
    assert!(!find_nodes_by_role(&tree, "alert").is_empty());
    assert!(tree.to_string().contains("Torrent no longer available"));
    rt.click("reset-contents");
    assert_eq!(rt.state.route(), &Route::home());
    clear_event_subscription();
}

#[test]
fn action_deduplication_rejects_concurrent_duplicate() {
    let fake = FakeBackend::new();
    let mut state = UiState::new(Route::Activity, Arc::new(fake.clone()));
    state.attach_sink(Arc::new(|_| {}));

    assert!(state.trigger_action(ActionKind::DetachFile(FileId::new(7))));
    assert!(!state.trigger_action(ActionKind::DetachFile(FileId::new(7))));
    assert_eq!(fake.pending_count(), 1);
}

#[test]
fn late_magnet_reply_does_not_close_switched_upload_composer() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Activity,
        (1280.0, 1200.0),
        Some("http://localhost:3000/activity"),
    );
    assert!(fake.reply_next_activity(Ok(sample_activity())));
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
    rt.resolve_file_dialog_handles(Some(vec![FileHandle::from_bytes(
        "keep-me.torrent",
        b"d4:infod1:xe".to_vec(),
    )]))
    .unwrap();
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
            AddComposer::Upload { files,.. } if files[0].file.0.name() == "keep-me.torrent"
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
        "magnet success should refresh activity"
    );
    clear_event_subscription();
}

#[test]
fn late_upload_reply_after_close_or_navigation_does_not_force_navigate() {
    // Subcase A: closed composer on Activity.
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Activity,
        (1280.0, 1200.0),
        Some("http://localhost:3000/activity"),
    );
    assert!(fake.reply_next_activity(Ok(sample_activity())));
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

    assert_eq!(rt.state.route(), &Route::Activity);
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
        "late upload success should refresh activity"
    );
    clear_event_subscription();

    // Subcase B: navigated to another torrent detail while composer stayed open.
    let fake2 = FakeBackend::new();
    let mut rt2 = boot_runtime(
        &fake2,
        Route::Activity,
        (1280.0, 1200.0),
        Some("http://localhost:3000/activity"),
    );
    assert!(fake2.reply_next_activity(Ok(sample_activity())));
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

    let other_route = InfoHashHex::new(other_hash()).browse();
    assert!(rt2.notify_url_change(&format!("http://localhost:3000/torrents/{}", other_hash())));
    let _ = rt2.frame(0.064);
    assert!(fake2.reply_next_library(Ok(sample_torrent(false))));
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
    let mut rt = boot_runtime(&fake, Route::Activity, (1280.0, 1200.0), None);
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.032);

    // 1. Start file pick -> close composer -> late Ok reply must NOT reopen Upload.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.040);
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.048);
    rt.click("cancel-composer");
    let _ = rt.frame(0.056);
    rt.resolve_file_dialog_handles(Some(vec![FileHandle::from_bytes(
        "stale.torrent",
        b"d4:infod1:xe".to_vec(),
    )]))
    .unwrap();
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
    rt.resolve_file_dialog_handles(Some(vec![FileHandle::from_bytes(
        "stale2.torrent",
        b"d4:infod1:xe".to_vec(),
    )]))
    .unwrap();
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
    rt.resolve_file_dialog_handles(Some(vec![FileHandle::from_bytes(
        "stale3.torrent",
        b"d4:infod1:xe".to_vec(),
    )]))
    .unwrap();
    let _ = rt.frame(0.136);
    assert!(matches!(
        rt.state.composer(),
        AddComposer::Upload { files, .. } if files.is_empty()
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
    rt.refuse_file_dialog("stale read failed");
    let _ = rt.frame(0.160);
    assert!(matches!(rt.state.composer(), AddComposer::Closed));
    assert!(rt.state.toast().is_none());
    clear_event_subscription();
}

#[test]
fn late_submission_reply_does_not_discard_edits_in_same_composer() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Activity, (1280.0, 1200.0), None);
    assert!(fake.reply_next_activity(Ok(sample_activity())));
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

    // 2. The upload draft is locked. Edits in a new form survive the old reply.
    rt.click("open-upload-composer");
    let _ = rt.frame(0.064);
    rt.update(|s, _| {
        assert!(s.on_torrent_files_dropped(&[FileHandle::from_bytes(
            "demo.torrent",
            b"d4:infod1:xe".to_vec()
        )]));
        s.upload_data_dir_edit_mut().unwrap().text = "/data/a".to_owned();
    });
    let _ = rt.frame(0.072);
    rt.click("submit-upload");
    let _ = rt.frame(0.080);

    rt.update(|s, _| {
        assert!(s.upload_data_dir_edit_mut().is_none());
        s.close_composer();
        s.open_magnet_composer();
        s.magnet_output_dir_edit_mut().unwrap().text = "/data/b".to_owned();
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
        matches!(rt.state.composer(), AddComposer::Magnet { output_dir, .. } if output_dir.text == "/data/b"),
        "late upload reply must preserve the new magnet draft"
    );
    assert_eq!(rt.state.route(), &Route::Activity);
    assert!(rt.take_history_requests().is_empty());
    clear_event_subscription();
}

#[test]
fn tracker_search_preserves_drafts_and_targets_the_original_source_after_refresh() {
    for width in [320., 840., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::Settings, (width, 1050.), None);
        let urls = vec![
            "https://lists.example/public.txt".to_owned(),
            "https://lists.example/udp-984.txt".to_owned(),
        ];
        let trackers = (0..985)
            .map(|i| format!("udp://node-{i}.example:80/announce"))
            .collect::<Vec<_>>();
        let snapshot = |trackers: Vec<String>| {
            crate::domain::TrackerListSettingsViewData::from_wire(TrackerListSettingsSnapshot {
                urls: urls.clone(),
                sources: urls
                    .iter()
                    .map(|url| TrackerListSourceStatus {
                        url: url.clone(),
                        tracker_count: 0,
                        last_error: None,
                        last_fetched_at: None,
                    })
                    .collect(),
                active_tracker_count: trackers.len(),
                trackers,
                last_refreshed_at: None,
            })
        };
        assert!(fake.reply_next_tracker_settings(Ok(snapshot(trackers))));
        let _ = rt.frame(0.032);
        let dump = rt.accessibility_json().to_string();
        assert!(dump.contains("node-0.example") && !dump.contains("node-984.example"));
        let draft = "https://lists.example/draft.txt";
        rt.update(|s, _| s.tracker_url_edit_mut().text = draft.into());
        let _ = rt.frame(0.048);
        for query in ["MISSING", " -984 "] {
            assert!(
                rt.find("tracker-filter").is_some(),
                "missing filter at {width}"
            );
            rt.click("tracker-filter");
            rt.key(rune::KeyEvent {
                key: rune::Key::Text(query.into()),
                mods: Default::default(),
            });
            let _ = rt.frame(0.064);
            let dump = rt.accessibility_json().to_string();
            assert!(!dump.contains("node-0.example") && !dump.contains(&urls[0]));
            if query == "MISSING" {
                assert!(
                    dump.contains("No matching trackers") && dump.contains("No matching lists")
                );
                rt.click_by_role("button", "Clear tracker filter");
                let _ = rt.frame(0.08);
                assert!(rt.find("remove-tracker-list-0").is_some());
            } else {
                assert!(dump.contains("node-984.example") && dump.contains(&urls[1]));
            }
        }
        assert_eq!(fake.pending_count(), 0);
        rt.update(|s, _| {
            s.invalidate(crate::backend::Invalidation::Page);
        });
        assert!(fake.reply_next_tracker_settings(Ok(snapshot(vec![
            "udp://new-984.example/announce".into()
        ]))));
        let _ = rt.frame(0.1);
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("new-984.example")
        );
        assert_eq!(rt.state.tracker_url_edit().text, draft);
        rt.click("remove-tracker-list-1");
        assert!(matches!(fake.history().last(),
            Some(FakeRequest::Action { action: ActionKind::SaveTrackerListUrls(remaining), .. })
            if remaining == &urls[..1]
        ));
        clear_event_subscription();
    }
}

#[test]
fn settings_route_renders_and_manages_tracker_list_urls() {
    assert_eq!(Route::parse("/settings"), Route::Settings);
    assert_eq!(Route::Settings.canonical_path(), "/settings");

    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Activity, (1280.0, 800.0), None);
    assert!(fake.reply_next_activity(Ok(sample_activity())));
    let _ = rt.frame(0.032);

    // Navigate from Activity header button to /settings.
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
    assert!(tree.contains("Tracker list URLs (1)"));
    assert!(tree.contains("Active public trackers (1)"));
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
fn background_checks_remain_visible_after_scan_completion_and_restart() {
    for phase in ["done", "background"] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::Activity, (390., 1040.), None);
        let mut activity = empty_activity();
        Arc::make_mut(&mut activity).scan = Some(
            ScanStatusSummary {
                phase: phase.into(),
                background: Some(btdefrag_web_types::BackgroundVerification {
                    pending: 2,
                    pieces_remaining: 1007,
                    retrying: 1,
                }),
                ..Default::default()
            }
            .into(),
        );
        assert!(fake.reply_next_activity(Ok(activity)));
        let _ = rt.frame(0.032);
        let tree = rt.accessibility_json().to_string();
        assert!(
            tree.contains("Background verification")
                && tree.contains("1,007 pieces left to check")
                && tree.contains("1 job waiting to retry")
        );
        assert!(!tree.contains("Pause scan"));
        clear_event_subscription();
    }
}

#[test]
fn finished_scans_reveal_every_reported_message_and_keep_the_full_error_count() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Activity, (390., 1040.), None);
    let mut activity = empty_activity();
    Arc::make_mut(&mut activity).scan = Some(
        ScanStatusSummary {
            background: None,
            active: false,
            phase: "done".into(),
            path: "/srv".into(),
            files_found: 10_000,
            files_registered: 8_000,
            files_skipped: 1_500,
            current_path: String::new(),
            pipeline: Some(btdefrag_web_types::ScanPipeline {
                errors: 500,
                ..Default::default()
            }),
            errors: (1..=20)
                .map(|i| format!("Cannot read /srv/img-{i}.iso"))
                .collect(),
            error: None,
            rates: None,
        }
        .into(),
    );
    assert!(fake.reply_next_activity(Ok(activity)));
    let _ = rt.frame(0.032);
    let tree = rt.accessibility_json().to_string();
    assert!(
        tree.contains("500 errors") && tree.contains("img-1.iso") && !tree.contains("img-20.iso")
    );
    rt.click_by_role("button", "17 more messages");
    let _ = rt.frame(0.064);
    let tree = rt.accessibility_json().to_string();
    assert!((1..=20).all(|i| tree.contains(&format!("img-{i}.iso"))));
    assert_eq!(fake.pending_count(), 0);
    clear_event_subscription();
}

#[test]
fn scans_only_show_a_fraction_while_the_total_is_known_and_registration_is_open() {
    for (discovered, registered) in [(false, false), (true, false), (true, true)] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::Activity, (320., 1080.), None);
        let mut activity = empty_activity();
        Arc::make_mut(&mut activity).scan = Some(
            ScanStatusSummary {
                background: None,
                active: true,
                phase: "registering".into(),
                path: "/srv/iso".into(),
                files_found: 12_345,
                files_registered: 2_345,
                files_skipped: 1_000,
                current_path: "/srv/iso/partial.img".into(),
                pipeline: Some(btdefrag_web_types::ScanPipeline {
                    run_id: Some(42),
                    lease: Some(4),
                    errors: 1,
                    retries: 1,
                    pending_retries: 1,
                    discovery_complete: discovered,
                    registration_complete: registered,
                    ..Default::default()
                }),
                errors: vec!["Cannot read /srv/iso/unavailable".into()],
                error: None,
                rates: None,
            }
            .into(),
        );
        assert!(fake.reply_next_activity(Ok(activity)));
        let _ = rt.frame(0.032);
        let tree = rt.accessibility_json().to_string();
        assert_eq!(
            rt.find("scan-progress-bar").is_some(),
            discovered && !registered
        );
        assert_eq!(rt.find("pause-scan-42").is_some(), !registered);
        assert!(
            tree.contains("3,345/12,345 files")
                && tree.contains("1 retry")
                && !tree.contains("1 retries")
        );
        assert!(tree.contains("1 error") && !tree.contains("1 errors"));
        assert!(tree.contains("Cannot read /srv/iso/unavailable"));
        assert!(rt.find("jump-to-scans").is_some());
        clear_event_subscription();
    }
}

#[test]
fn scan_composer_dispatches_scan_and_renders_progress() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Activity, (1280.0, 1400.0), None);
    assert!(fake.reply_next_activity(Ok(empty_activity())));
    let _ = rt.frame(0.032);

    // Open Scan directory composer, toggle dotfiles, enter directory path, submit.
    rt.click("open-scan-composer");
    let _ = rt.frame(0.048);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Scan directory")
    );

    rt.click("scan-include-dotfiles");
    rt.click_by_role("checkbox", "Fast scan");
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
                fast: true,
            },
            ..
        }) if path == "/srv/incomplete"
    ));

    // Action succeeds -> composer closes and activity refreshes with active scan + matched v1/v2 files.
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "Scanning /srv/incomplete".to_owned(),
    })));
    let _ = rt.frame(0.096);
    rt.update(|s, _| {
        assert!(matches!(s.composer(), AddComposer::Closed));
    });

    let matched_dash = ActivityViewData::from_wire(ActivitySnapshot {
        default_download_dir: None,
        uploads: vec![],
        unfinished_scans: Default::default(),
        pending: Vec::new(),
        downloads: Vec::new(),
        scan: Some(ScanStatusSummary {
            background: None,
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
    assert!(fake.reply_next_activity(Ok(matched_dash)));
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
    clear_event_subscription();
}

#[test]
fn scan_invalidations_and_timers_do_not_reload_collections_or_lose_mutations() {
    for route in [Route::home(), Route::Activity] {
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
            if route == Route::home() {
                let mut page = library_page("/linux.iso", sample_hash().into(), None);
                Arc::make_mut(&mut page).scan = Some(scan.clone());
                assert!(fake.reply_next_library(Ok(page)));
            } else {
                let mut page = empty_activity();
                Arc::make_mut(&mut page).scan = Some(scan.clone().into());
                assert!(fake.reply_next_activity(Ok(page)));
            }
        };
        load();
        let _ = rt.frame(0.032);
        if route.library_query().is_some() {
            rt.click("show-scans");
            let _ = rt.frame(0.04);
        }
        fake.emit_scan_progress();
        fake.emit_scan_progress();
        let _ = rt.frame(0.064);
        assert_eq!(fake.pending_count(), 1);
        let mut updated = scan.clone();
        updated.files_found = 12345;
        assert!(fake.reply_next_scan(Ok(Some(updated))));
        let _ = rt.frame(0.096);
        assert!(rt.accessibility_json().to_string().contains("12,345 found"));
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
            fast: true,
            pieces_checked: 519,
            pieces_total: 901,
            checks: 17,
            retries: 3,
            ..Default::default()
        }),
        last_progress_ms_ago: 7000,
        reconciliation_ms: 92000,
        ..Default::default()
    });
    let stages = item.stages();
    let text = &stages.last().unwrap().detail;
    for expected in [
        "Retrying verification",
        "519 of 901 pieces checked",
        "Fast scan",
        "match attempt 2",
        "17 checks finished",
        "3 verification retries",
        "last update 7s ago",
        "1m 32s total",
    ] {
        assert!(text.contains(expected), "{text}");
    }
}

#[test]
fn reconciliation_reports_completed_candidates_and_live_workers_on_new_servers() {
    let status: ScanStatusSummary = serde_json::from_value(serde_json::json!({
        "active":true,"phase":"reconciling","path":"/srv","files_found":567585,
        "files_registered":26580,"files_skipped":0,"current_path":"","errors":[],"error":null
    }))
    .unwrap();
    let mut item = crate::domain::ScanStatusItem::from(status);
    let mut sample = serde_json::json!({
        "step":"comparing", "attempt":1, "membership_pages":0,"checks":0,"retries":0
    });
    for (fields, expected) in [
        (serde_json::json!({}), "Comparing candidates"),
        (
            serde_json::json!({"candidates_checked":1234,"candidates_total":2000,"active_probes":1}),
            "1,234 of 2,000 candidates checked · 1 worker",
        ),
        (
            serde_json::json!({"candidates_checked":1235,"active_probes":4}),
            "1,235 of 2,000 candidates checked · 4 workers",
        ),
    ] {
        sample
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        item.pipeline = Some(btdefrag_web_types::ScanPipeline {
            matching: Some(serde_json::from_value(sample.clone()).unwrap()),
            last_progress_ms_ago: 73_391_000,
            reconciliation_ms: 73_401_000,
            ..Default::default()
        });
        let stages = item.stages();
        let detail = &stages.last().unwrap().detail;
        assert!(detail.starts_with(expected), "{detail}");
        assert!(detail.contains("20h 23m 21s total"), "{detail}");
        assert!(item.activity_line().unwrap().contains("20h 23m 11s"));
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
            Route::home(),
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
                fast: true,
                discovery_pending: true,
                registration_pending: false,
                verification_pending: true,
                recovery_issue: Some(btdefrag_web_types::ScanRootIssue::Changed),
            });
        Arc::make_mut(&mut page).scan = Some(ScanStatusSummary {
            background: None,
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
        let _ = rt.frame(0.041);
        rt.click("show-scans");
        let _ = rt.frame(0.048);
        let tree = rt.accessibility_json().to_string();
        for output in [
            "Scan 31",
            "2 roots",
            "Includes hidden files",
            "/offline/media",
            "Pending · discovery, verification",
            "Restore the original mount",
            "Searching · 10,500 found · reading directory",
            "12 active · 300 unfinished · 1.0 GiB",
            "64.0 MiB · oldest 92s",
            "additions waiting for database writer",
            "edits waiting for catalog",
            "3 waiting for hash capacity · oldest job 15s",
            "1 discovery failure · 2 files at read retry limit · 3 registration failures",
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
        Route::scan_window("/api/browse".into(), Some(14)),
        "/api/browse?scan_after=14"
    );
    assert_eq!(
        Route::scan_window("/api/browse?q=x&after=abc".into(), Some(14)),
        "/api/browse?q=x&after=abc&scan_after=14"
    );
    for route in [Route::parse("/files?q=albums"), Route::Activity] {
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
                    fast: false,
                    discovery_pending: false,
                    registration_pending: true,
                    verification_pending: false,
                    recovery_issue: None,
                })
                .collect();
            let scans = ScanRunPage { runs, next };
            if route == Route::Activity {
                let mut page = empty_activity();
                Arc::make_mut(&mut page).unfinished_scans = scans;
                assert!(fake.reply_next_activity(Ok(page)));
            } else {
                let mut page = library_page("/linux.iso", sample_hash().into(), None);
                Arc::make_mut(&mut page).unfinished_scans = scans;
                assert!(fake.reply_next_library(Ok(page)));
            }
        };
        reply(Some(14), Some(14));
        let _ = rt.frame(0.032);
        if route.library_query().is_some() {
            rt.click("show-scans");
            let _ = rt.frame(0.04);
        }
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
            FakeRequest::Activity {
                scan_after: Some(14),
                ..
            } => assert_eq!(route, Route::Activity),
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
                } | FakeRequest::Activity {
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
            Route::home(),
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
                fast: false,
                discovery_pending: false,
                registration_pending: true,
                verification_pending: true,
                recovery_issue: Some(btdefrag_web_types::ScanRootIssue::Unavailable),
            });
        assert!(fake.reply_next_library(Ok(page)));
        let _ = rt.frame(0.041);
        rt.click("show-scans");
        let _ = rt.frame(0.048);
        let tree = rt.accessibility_json().to_string();
        assert!(tree.contains("Scan 19") && tree.contains("Paused") && tree.contains("3 roots"));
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
        Route::Activity,
        (1280.0, 1200.0),
        Some("http://localhost:3000/activity"),
    );
    let magnet_hash = "0123456789abcdef0123456789abcdef01234567";
    let dash = ActivityViewData::from_wire(ActivitySnapshot {
        default_download_dir: None,
        uploads: vec![],
        unfinished_scans: Default::default(),
        pending: vec![TorrentSummary {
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
        downloads: Vec::new(),
        scan: None,
    });
    assert!(fake.reply_next_activity(Ok(dash)));
    let _ = rt.frame(0.032);

    let dump = rt.accessibility_json().to_string();
    assert!(dump.contains("Ubuntu ISO"));
    assert!(dump.contains("fetching metadata"));
    assert!(dump.contains("Magnets (1)"));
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

#[test]
fn feedback_restarts_for_new_success_and_keeps_errors_until_dismissed() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::NotFound("/missing".into()),
        (320., 600.),
        None,
    );
    rt.update(|s, tx| s.copied("destination", true, tx));
    rt.frame(3.);
    rt.update(|s, tx| s.copied("info hash", true, tx));
    rt.frame(2.);
    assert!(rt.state.toast().unwrap().message().contains("info hash"));
    rt.frame(3.);
    assert!(rt.state.toast().is_none());

    rt.update(|s, tx| s.copied("destination", true, tx));
    rt.frame(1.);
    rt.update(|s, tx| s.copied("SHA-256", false, tx));
    rt.frame(90.);
    assert_eq!(
        rt.state.toast().unwrap().message(),
        "Could not copy SHA-256"
    );
    rt.update(|s, _| s.dismiss_toast());
    assert!(rt.state.toast().is_none());
}

#[test]
fn feedback_pauses_until_pointer_and_keyboard_both_leave() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::NotFound("/missing".into()),
        (320., 600.),
        None,
    );
    rt.update(|s, tx| s.copied("destination", true, tx));
    rt.frame(2.);
    rt.update(|s, tx| s.hover_toast(true, tx));
    rt.frame(10.);
    assert!(rt.state.toast().is_some());
    rt.update(|s, tx| {
        s.focus_toast(true, tx);
        s.hover_toast(false, tx);
    });
    rt.frame(10.);
    assert!(rt.state.toast().is_some());
    rt.update(|s, tx| s.focus_toast(false, tx));
    rt.frame(1.);
    assert!(rt.state.toast().is_some());
    rt.frame(2.);
    assert!(rt.state.toast().is_none());
}
