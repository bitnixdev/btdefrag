use std::sync::Arc;

use btdefrag_web_types::{
    ActionOutcome, ContributingFileDetail, DashboardSnapshot, DashboardStats,
    DownloadingFileDetail, FileTorrentRef, InactiveFileDetail, ManagedFileSummary,
    TorrentDetailSnapshot, TorrentSummary,
};
use rune::{HistoryAction, HistoryRequest, Runtime};
use serde_json::Value;

use super::*;
use crate::backend::{BackendError, FakeBackend, FakeRequest};
use crate::domain::{
    ActionKind, ByteSize, DashboardViewData, FileId, FileIndex, InfoHashHex, ProgressRatio,
    TorrentDetailViewData, TorrentStatus, parse_http_error_message,
};

fn sample_hash() -> &'static str {
    "0123456789abcdef0123456789abcdef01234567"
}

fn other_hash() -> &'static str {
    "fedcba9876543210fedcba9876543210fedcba98"
}

fn sample_dashboard() -> Arc<DashboardViewData> {
    DashboardViewData::from_wire(DashboardSnapshot {
        stats: DashboardStats {
            managed_files: 2,
            tracked_torrents: 2,
            seeding_torrents: 1,
        },
        torrents: vec![
            TorrentSummary {
                info_hash: sample_hash().to_owned(),
                name: "linux-iso".to_owned(),
                state: "seeding".to_owned(),
                have_pieces: 100,
                total_pieces: 100,
                uploaded: 5 * 1024 * 1024,
                peer_count: 3,
                contributing_files: 1,
                downloading_files: 1,
            },
            TorrentSummary {
                info_hash: other_hash().to_owned(),
                name: "docs-pack".to_owned(),
                state: "registered".to_owned(),
                have_pieces: 0,
                total_pieces: 4,
                uploaded: 0,
                peer_count: 0,
                contributing_files: 0,
                downloading_files: 0,
            },
        ],
        files: vec![
            ManagedFileSummary {
                id: 7,
                size: 2048,
                paths: vec!["/srv/media/linux.iso".to_owned()],
                torrents: vec![FileTorrentRef {
                    info_hash: sample_hash().to_owned(),
                    name: "linux-iso".to_owned(),
                }],
            },
            ManagedFileSummary {
                id: 8,
                size: 512,
                paths: Vec::new(),
                torrents: Vec::new(),
            },
        ],
    })
}

fn empty_dashboard() -> Arc<DashboardViewData> {
    DashboardViewData::from_wire(DashboardSnapshot {
        stats: DashboardStats {
            managed_files: 0,
            tracked_torrents: 0,
            seeding_torrents: 0,
        },
        torrents: Vec::new(),
        files: Vec::new(),
    })
}

fn sample_torrent(downloading: bool) -> Arc<TorrentDetailViewData> {
    TorrentDetailViewData::from_wire(TorrentDetailSnapshot {
        info_hash: sample_hash().to_owned(),
        name: "linux-iso".to_owned(),
        state: "seeding".to_owned(),
        have_pieces: 10,
        total_pieces: 20,
        uploaded: 4096,
        peer_count: 2,
        piece_length: 1024,
        total_size: 20480,
        trackers: vec!["https://tracker.example/announce".to_owned()],
        tracked_files: vec![ContributingFileDetail {
            file_id: 7,
            file_index: 0,
            path_in_torrent: "iso/linux.iso".to_owned(),
            size: 10240,
            have_pieces: 10,
            total_pieces: 10,
            disk_paths: vec!["/srv/media/linux.iso".to_owned()],
        }],
        downloading_files: if downloading {
            vec![DownloadingFileDetail {
                file_index: 1,
                path_in_torrent: "iso/sha256.txt".to_owned(),
                size: 1000,
                bytes_downloaded: 750,
                bytes_verified: 500,
                total_size: 1000,
            }]
        } else {
            Vec::new()
        },
        inactive_files: vec![InactiveFileDetail {
            file_index: 2,
            path_in_torrent: "iso/README.txt".to_owned(),
            size: 256,
        }],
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

    assert_eq!(Route::parse("http://localhost:3000/"), Route::Dashboard);
    assert_eq!(Route::parse("/?tab=files#top"), Route::Dashboard);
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
    assert!(InfoHashHex::parse(sample_hash()).is_some());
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
        FileId::new(7).torrent_detach_path(&InfoHashHex::new(sample_hash())),
        format!("/api/torrents/{}/files/7/detach", sample_hash())
    );
    assert_eq!(
        FileIndex::new(2).download_path(&InfoHashHex::new(sample_hash())),
        format!("/api/torrents/{}/files/2/download", sample_hash())
    );
}

#[test]
fn dashboard_desktop_narrow_and_empty_states() {
    // Desktop layout with populated rows.
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 800.0),
        Some("http://localhost:3000/"),
    );
    assert_eq!(
        fake.history(),
        vec![FakeRequest::Dashboard {
            epoch: 1,
            initial: true,
        }]
    );

    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.032);
    let tree = a11y_value(&rt);
    let dump = tree.to_string();
    for expected in [
        "btdefrag",
        "managed files",
        "tracked torrents",
        "seeding",
        "linux-iso",
        "100/100",
        "5.0 MiB",
        "1 file + 1 downloading",
        "docs-pack",
        "registered",
        "0/4",
        "/srv/media/linux.iso",
        "2.0 KiB",
        "512 B",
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
    let mut rt_narrow = boot_runtime(&fake_narrow, Route::Dashboard, (640.0, 900.0), None);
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
    assert!(empty_dump.contains("No managed files"));
    clear_event_subscription();
}

#[test]
fn torrent_detail_renders_info_cards_trackers_files_and_progressbar() {
    let fake = FakeBackend::new();
    let route = Route::TorrentDetail(InfoHashHex::new(sample_hash()));
    let mut rt = boot_runtime(&fake, route, (1280.0, 800.0), None);
    assert!(fake.reply_next_torrent(Ok(sample_torrent(true))));
    let _ = rt.frame(0.032);

    let tree = a11y_value(&rt);
    let dump = tree.to_string();
    for expected in [
        "linux-iso",
        sample_hash(),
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
        "Downloading",
        "iso/sha256.txt",
        "50.0% — 500 B / 1000 B",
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

    // Verify back link exists.
    let links = find_nodes_by_role(&tree, "link");
    assert!(
        links.iter().any(|n| node_text(n).contains("Dashboard")),
        "expected back-to-dashboard link: {links:?}"
    );
    clear_event_subscription();
}

#[test]
fn url_navigation_and_back_forward_history() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::Dashboard,
        (1280.0, 800.0),
        Some("http://localhost:3000/"),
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

    // Clicking back link pushes "/" and loads dashboard.
    rt.click("back-dashboard");
    let _ = rt.frame(0.080);
    assert_eq!(
        rt.take_history_requests(),
        vec![HistoryRequest {
            url: "http://localhost:3000/".to_owned(),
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
    assert!(rt.notify_url_change("http://localhost:3000/"));
    let _ = rt.frame(0.144);
    assert!(rt.take_history_requests().is_empty());
    assert!(fake.reply_next_dashboard(Ok(sample_dashboard())));
    let _ = rt.frame(0.160);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Managed Files")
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
fn bounded_download_poll_runs_only_while_downloading() {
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
