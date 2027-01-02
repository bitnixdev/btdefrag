mod selection;
mod swarm;

use super::*;
use crate::state::{BrowseAction as Go, Pane, Window};
use btdefrag_web_types::{
    BrowseFile, BrowseInspector, BrowseMember, BrowsePage, BrowseQuery, BrowseTorrent, BrowseView,
    BrowseWindow, FileFilter, LocationSnapshot, LocationState, MemberFilter, SourceLink,
};

pub(super) fn shared(paused: bool) -> Arc<BrowsePage> {
    let path = "/atlas/renamed.iso";
    let file = BrowseFile {
        id: 7,
        sha256: "ab".repeat(32),
        size: 2048,
        paused,
        locations: 2,
        sources: 2,
        path: Some(path.into()),
    };
    let torrent = BrowseTorrent {
        info_hash: sample_hash().into(),
        name: "Set A".into(),
        state: "seeding".into(),
        meta_version: "v1".into(),
        files: 1,
        size: file.size,
        uploaded: 420,
        peer_count: 1,
    };
    let first = FileTorrentRef {
        info_hash: torrent.info_hash.clone(),
        name: torrent.name.clone(),
        state: torrent.state.clone(),
        meta_version: torrent.meta_version.clone(),
        file_index: 0,
        path_in_torrent: "disc/original.iso".into(),
        torrent_file_size: file.size,
        have_pieces: 9,
        total_pieces: 10,
        peer_count: 1,
        uploaded: 420,
    };
    let second = FileTorrentRef {
        info_hash: other_hash().into(),
        name: "Set B".into(),
        file_index: 80,
        path_in_torrent: "image.iso".into(),
        have_pieces: 10,
        ..first.clone()
    };
    Arc::new(BrowsePage {
        states: vec![("seeding".into(), 2)],
        total_files: 1,
        shared: 1,
        copies: 1,
        paused: i64::from(paused),
        torrents: BrowseWindow {
            rows: vec![torrent.clone()],
            next: Some(">B".into()),
            ..Default::default()
        },
        active: Some(torrent),
        pieces: Some(btdefrag_web_types::BrowsePieces {
            have: 9,
            staged: 0,
            total: 10,
        }),
        members: BrowseWindow {
            rows: vec![BrowseMember {
                index: 0,
                kind: Default::default(),
                path: first.path_in_torrent.clone(),
                size: file.size,
                disk_path: Some(path.into()),
                file: Some(file.clone()),
                download: None,
                have_pieces: 9,
                total_pieces: 10,
                also_in: vec![SourceLink {
                    info_hash: second.info_hash.clone(),
                    name: second.name.clone(),
                }],
            }],
            ..Default::default()
        },
        inspector: Some(BrowseInspector {
            file,
            sources: BrowseWindow {
                rows: vec![first, second],
                ..Default::default()
            },
            paths: BrowseWindow {
                rows: vec![
                    LocationSnapshot {
                        path: path.into(),
                        state: LocationState::Present(2048),
                    },
                    LocationSnapshot {
                        path: "/mirror/copy.iso".into(),
                        state: LocationState::Missing,
                    },
                ],
                ..Default::default()
            },
        }),
        ..Default::default()
    })
}

fn boot(fake: &FakeBackend, route: Route, width: f32) -> Runtime<UiState> {
    let url = format!("http://localhost:3000{}", route.canonical_path());
    let mut rt = boot_runtime(fake, route, (width, 900.), Some(&url));
    assert!(fake.reply_next_library(Ok(shared(false))));
    let _ = rt.frame(0.032);
    rt
}

fn latest(fake: &FakeBackend) -> BrowseQuery {
    let Some(FakeRequest::Library { query, .. }) = fake.history().pop() else {
        panic!("expected Browse")
    };
    *query
}

#[test]
fn deep_links_and_each_window_round_trip_without_losing_filter_boundaries() {
    for token in ["<+& %=#音?.iso", ">a\n.b", ">/[id]:#@$", ">🚲"] {
        let q = BrowseQuery {
            folder: format!("/media/{token}/"),
            q: token.into(),
            name: token.into(),
            state: "seeding".into(),
            has: FileFilter::Copies,
            view: BrowseView::Torrents,
            torrent: sample_hash().into(),
            file: "ab".repeat(32),
            subset: MemberFilter::Shared,
            prefix: Some(format!("Original/{token}/")),
            dirs: token.into(),
            results: token.into(),
            members: token.into(),
            sources: token.into(),
            paths: token.into(),
            within: token.into(),
            info: true,
        };
        let route = Route::browse(q.clone());
        assert_eq!(Route::parse(&route.canonical_path()), route);
        let page = shared(false);
        for window in [
            Window::Folders,
            Window::Results,
            Window::Members,
            Window::Sources,
            Window::Paths,
        ] {
            let next = Go::Page(window, "<new".into()).apply(q.clone(), Some(&page));
            assert_eq!(next.folder, q.folder);
            assert_eq!(next.q, q.q);
            assert_eq!(next.name, q.name);
            assert_eq!(
                next.dirs,
                if window == Window::Folders {
                    "<new"
                } else {
                    token
                }
            );
            assert_eq!(
                next.results,
                if window == Window::Results {
                    "<new"
                } else {
                    token
                }
            );
            assert_eq!(
                next.members,
                match window {
                    Window::Results => "",
                    Window::Members => "<new",
                    _ => token,
                }
            );
            assert_eq!(next.torrent.is_empty(), window == Window::Results);
            assert_eq!(next.within.is_empty(), window == Window::Results);
            assert_eq!(
                next.file.is_empty(),
                matches!(window, Window::Members | Window::Results)
            );
            assert_eq!(
                next.sources,
                match window {
                    Window::Results | Window::Members => "",
                    Window::Sources => "<new",
                    _ => token,
                }
            );
            assert_eq!(
                next.paths,
                match window {
                    Window::Results | Window::Members => "",
                    Window::Paths => "<new",
                    _ => token,
                }
            );
        }
        for change in [
            Go::Condition(FileFilter::Unmatched),
            Go::View(BrowseView::Files),
            Go::State("stopped".into()),
            Go::Folder("/other/".into()),
            Go::Search("other".into(), "".into()),
        ] {
            let next = change.apply(q.clone(), Some(&page));
            assert!(
                [
                    next.torrent,
                    next.within,
                    next.file,
                    next.results,
                    next.members,
                    next.sources,
                    next.paths
                ]
                .iter()
                .all(String::is_empty)
            );
            assert_eq!(next.subset, MemberFilter::Matched);
            assert!(!next.info);
            if next.has == FileFilter::Unmatched {
                assert_eq!(next.view, BrowseView::Files);
                assert!(next.name.is_empty() && next.state.is_empty());
            }
        }
    }
}

#[test]
fn both_source_links_pin_the_digest_and_preserve_the_result_page() {
    let q = BrowseQuery {
        folder: "/atlas/".into(),
        results: ">A".into(),
        ..Default::default()
    };
    for link in [
        format!("also-0-{}", other_hash()),
        format!("source-{}-80", other_hash()),
    ] {
        let fake = FakeBackend::new();
        let mut rt = boot(&fake, Route::browse(q.clone()), 1440.);
        rt.click(&link);
        let _ = rt.frame(0.048);
        let next = BrowseQuery {
            file: "ab".repeat(32),
            torrent: other_hash().into(),
            subset: MemberFilter::All,
            ..q.clone()
        };
        assert_eq!(latest(&fake), next);
        let history = rt.take_history_requests();
        assert_eq!(history.len(), 1);
        assert_eq!(Route::parse(&history[0].url), Route::browse(next));
        rt.update(|s, tx| {
            s.on_url_change(&Route::browse(q.clone()).canonical_path(), tx);
        });
        assert_eq!(latest(&fake), q);
    }
}

#[test]
fn following_a_copy_changes_disk_scope_but_keeps_the_source_and_file() {
    let fake = FakeBackend::new();
    let mut rt = boot(
        &fake,
        Route::parse("/?folder=/atlas/&q=original&has=shared"),
        1440.,
    );
    rt.click("folder-/mirror/copy.iso");
    assert_eq!(
        latest(&fake),
        BrowseQuery {
            folder: "/mirror/".into(),
            torrent: sample_hash().into(),
            file: "ab".repeat(32),
            ..Default::default()
        }
    );
}

#[test]
fn piece_hints_leave_every_filter_and_the_first_result_visible() {
    for width in [320., 390., 768., 1440.] {
        for tab in ["Has pieces", "Gaps"] {
            let fake = FakeBackend::new();
            let q = BrowseQuery {
                torrent: sample_hash().into(),
                q: "iso".into(),
                ..Default::default()
            };
            let mut rt = boot(&fake, Route::browse(q), width);
            let (x, y) = rt.find(&format!("subset-{tab}")).expect("piece filter");
            rt.pointer_move(x, y);
            let _ = rt.frame(0.048);
            let _ = rt.frame(1.25);
            let _ = rt.frame(1.5);
            let (_, [_, top, _, height]) = rt.help_tooltip().expect("piece hint");
            for key in ["subset-Matches", "subset-Files", "member-0"] {
                let (_, center) = rt.find(key).expect(key);
                assert!(top + height < center, "{tab} hint covers {key} at {width}");
            }
        }
    }
}

#[test]
fn piece_filters_pin_the_active_torrent_and_only_reset_the_inner_pages() {
    for width in [320., 390., 1260., 1440.] {
        for (tab, subset) in [
            ("Has pieces", MemberFilter::HasPieces),
            ("Gaps", MemberFilter::Gaps),
        ] {
            let fake = FakeBackend::new();
            let q = BrowseQuery {
                folder: "/atlas/".into(),
                q: "iso".into(),
                torrent: sample_hash().into(),
                file: "ab".repeat(32),
                subset: MemberFilter::All,
                results: ">Set A".into(),
                members: ">63".into(),
                paths: ">7".into(),
                sources: ">9".into(),
                ..Default::default()
            };
            let mut rt = boot(&fake, Route::browse(q.clone()), width);
            assert!(rt.accessibility_json().to_string().contains("9/10 pieces"));
            rt.click(&format!("subset-{tab}"));
            let _ = rt.frame(0.048);
            assert!(rt.find("member-0").is_none(), "previous page under {tab}");
            assert!(rt.find("torrent-details").is_some());
            let expected = BrowseQuery {
                subset,
                file: String::new(),
                members: String::new(),
                sources: String::new(),
                paths: String::new(),
                ..q
            };
            assert_eq!(latest(&fake), expected);
            let path = rt.state.route().canonical_path();
            assert_eq!(Route::parse(&path), Route::browse(expected));
            if subset == MemberFilter::HasPieces {
                assert!(path.contains("subset=has_pieces"));
            }
            let mut reply = shared(false);
            let member = &mut Arc::make_mut(&mut reply).members.rows[0];
            member.have_pieces = 1;
            member.total_pieces = 234;
            assert!(fake.reply_next_library(Ok(reply)));
            let _ = rt.frame(0.064);
            assert!(rt.accessibility_json().to_string().contains("1/234 pieces"));
        }
    }
}

#[test]
fn has_pieces_on_the_implicit_selection_can_return_to_files_when_empty() {
    for (total, message) in [
        (0, "No pieces recorded for this torrent"),
        (10, "No files have verified pieces"),
    ] {
        let fake = FakeBackend::new();
        let mut rt = boot(&fake, Route::home(), 1440.);
        rt.click("subset-Has pieces");
        assert_eq!(
            latest(&fake),
            BrowseQuery {
                torrent: sample_hash().into(),
                subset: MemberFilter::HasPieces,
                ..Default::default()
            }
        );
        let mut page = shared(false);
        let empty = Arc::make_mut(&mut page);
        empty.pieces = Some(btdefrag_web_types::BrowsePieces {
            have: 0,
            staged: 0,
            total,
        });
        empty.members = BrowseWindow::default();
        empty.inspector = None;
        assert!(fake.reply_next_library(Ok(page)));
        let _ = rt.frame(0.064);
        assert!(rt.accessibility_json().to_string().contains(message));
        rt.click_by_role("button", "Show all files");
        assert_eq!(latest(&fake).subset, MemberFilter::All);
    }
}

#[test]
fn pause_and_resume_target_one_file_across_all_sources() {
    let fake = FakeBackend::new();
    let mut rt = boot(&fake, Route::home(), 1440.);
    rt.click("toggle-pause");
    let _ = rt.frame(0.048);
    assert!(
        matches!(fake.history().last(),Some(FakeRequest::Action{action:ActionKind::PauseFile(id),..}) if *id==FileId::new(7))
    );
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "paused".into()
    })));
    let _ = rt.frame(0.064);
    assert!(fake.reply_next_library(Ok(shared(true))));
    let _ = rt.frame(0.080);
    rt.click("toggle-pause");
    assert!(
        matches!(fake.history().last(),Some(FakeRequest::Action{action:ActionKind::ResumeFile(id),..}) if *id==FileId::new(7))
    );
}

#[test]
fn failed_refresh_keeps_the_page_and_only_warns_until_recovery_or_navigation() {
    for navigate in [false, true] {
        let fake = FakeBackend::new();
        let mut rt = boot(&fake, Route::home(), 1280.);
        fake.emit_data_changed();
        let _ = rt.frame(0.048);
        assert!(fake.reply_next_library(Err(BackendError::Network("Offline".into()))));
        let _ = rt.frame(0.064);
        assert!(rt.find("member-0").is_some());
        assert!(rt.state.toast().unwrap().message().contains("Offline"));

        if navigate {
            rt.click("open-settings");
        } else {
            fake.emit_data_changed();
            let _ = rt.frame(0.080);
            assert!(fake.reply_next_library(Ok(shared(false))));
            let _ = rt.frame(0.096);
        }
        assert!(rt.state.toast().is_none());
        clear_event_subscription();
    }
}

#[test]
fn a_changing_scope_rejects_page_keys_and_pause_from_the_old_results() {
    let fake = FakeBackend::new();
    let mut rt = boot(&fake, Route::home(), 1440.);
    rt.update(|s, tx| s.browse(Go::Folder("/new/".into()), tx));
    let before = fake.history();
    rt.click("Next-torrents");
    rt.click("toggle-pause");
    assert_eq!(fake.history(), before);
}

#[test]
fn shared_root_opens_without_filtering_until_a_directory_is_selected() {
    let fake = FakeBackend::new();
    let root = "/Volumes/Media/storage/";
    let child = format!("{root}atlas/");
    let mut rt = boot_runtime(&fake, Route::parse("/"), (1440., 900.), None);
    let mut page = shared(false);
    let tree = Arc::make_mut(&mut page);
    tree.root = Some(root.into());
    tree.folders.rows.push(btdefrag_web_types::BrowseFolder {
        path: child.clone(),
        files: Some(1),
        torrents: Some(2),
    });
    tree.folders.rows.push(btdefrag_web_types::BrowseFolder {
        path: format!("{root}mirror/"),
        files: Some(1),
        torrents: Some(1),
    });
    tree.folders.next = Some(format!(">{root}mirror/"));
    assert!(fake.reply_next_library(Ok(page.clone())));
    let _ = rt.frame(0.032);
    assert_eq!(latest(&fake).folder, "");
    assert!(rt.find(&format!("dir-{root}")).is_some());
    assert!(rt.find("dir-/Volumes/").is_none());
    assert!(rt.find("dir-/Volumes/Media/").is_none());
    rt.click(&format!("dir-{child}"));
    assert_eq!(latest(&fake).folder, child);
    let _ = rt.frame(0.040);
    let label = format!("Browse {child}");
    let pending = a11y_value(&rt);
    assert_eq!(
        find_nodes_by_role(&pending, "button")
            .into_iter()
            .filter(|n| node_text(n) == label)
            .count(),
        1
    );
    assert!(rt.find(&format!("dir-{root}mirror/")).is_none());
    assert!(rt.find("Next-folders").is_none());
    Arc::make_mut(&mut page).folders = BrowseWindow::default();
    assert!(fake.reply_next_library(Ok(page)));
    let _ = rt.frame(0.048);
    rt.click(&format!("dir-{root}"));
    assert_eq!(latest(&fake).folder, root);
}

#[test]
fn scanned_files_are_reachable_without_any_torrent_and_retain_the_folder() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(
        &fake,
        Route::parse("/?folder=/atlas/&q=renamed"),
        (1280., 900.),
        None,
    );
    let page = BrowsePage {
        total_files: 1,
        unmatched: 1,
        ..Default::default()
    };
    assert!(fake.reply_next_library(Ok(Arc::new(page))));
    let _ = rt.frame(0.032);
    rt.click("search-files");
    assert_eq!(
        latest(&fake),
        BrowseQuery {
            view: BrowseView::Files,
            folder: "/atlas/".into(),
            q: "renamed".into(),
            ..Default::default()
        }
    );
}

#[test]
fn scan_composer_round_trip_preserves_the_browse_selection() {
    let fake = FakeBackend::new();
    let q = BrowseQuery {
        folder: "/atlas/".into(),
        torrent: sample_hash().into(),
        file: "ab".repeat(32),
        ..Default::default()
    };
    let mut rt = boot(&fake, Route::browse(q.clone()), 1440.);
    rt.click("open-scan-composer");
    assert!(fake.reply_next_activity(Ok(empty_activity())));
    let _ = rt.frame(0.048);
    assert!(
        rt.accessibility_json()
            .to_string()
            .contains("Scan directory")
    );
    rt.click("nav-browse");
    assert_eq!(latest(&fake), q);
}

#[test]
fn shared_navigation_restores_the_selected_file_after_detail_and_settings_errors() {
    let q = BrowseQuery {
        folder: "/archive/Live + studio/".into(),
        name: "Set A".into(),
        torrent: sample_hash().into(),
        file: "ab".repeat(32),
        results: "page+2".into(),
        ..Default::default()
    };
    for width in [320., 390., 768., 1280.] {
        let fake = FakeBackend::new();
        let mut rt = boot(&fake, Route::browse(q.clone()), width);
        rt.click("manage-file");
        let _ = rt.frame(0.040);
        assert_eq!(rt.state.route(), &Route::browse(q.clone()));
        assert!(rt.find("file-actions").is_some());
        fake.emit_data_changed();
        let _ = rt.frame(0.044);
        let mut removed = shared(false);
        Arc::make_mut(&mut removed).inspector = None;
        assert!(fake.reply_next_library(Ok(removed)));
        let _ = rt.frame(0.048);
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("File no longer available")
        );
        if width < 900. {
            rt.click("back-to-files");
            let _ = rt.frame(0.016);
            assert_eq!(rt.state.route(), &Route::browse(q.clone()));
        }
        rt.click("open-settings");
        assert!(fake.reply_next_tracker_settings(Err(BackendError::Unavailable("Offline".into()))));
        let _ = rt.frame(0.064);
        assert_eq!(rt.state.route(), &Route::Settings);
        rt.click("nav-browse");
        assert_eq!(latest(&fake), q);
        assert!(fake.reply_next_library(Ok(shared(false))));
        let _ = rt.frame(0.080);
        if width < 900. {
            assert!(rt.find("manage-file").is_some());
            rt.click("back-to-files");
            let _ = rt.frame(0.016);
        }
        rt.click("nav-browse");
        assert_eq!(latest(&fake), BrowseQuery::default());
    }
}

#[test]
fn torrent_inspection_keeps_the_file_window_and_closes_back_to_the_selection() {
    for width in [320., 390., 820., 940., 1280.] {
        let fake = FakeBackend::new();
        let q = BrowseQuery {
            folder: "/atlas/".into(),
            q: "linux".into(),
            within: "iso".into(),
            torrent: sample_hash().into(),
            file: "ab".repeat(32),
            results: ">Set A".into(),
            members: ">64".into(),
            paths: ">11".into(),
            sources: ">15".into(),
            subset: MemberFilter::All,
            ..Default::default()
        };
        let mut rt = boot(&fake, Route::browse(q.clone()), width);
        let info = BrowseQuery {
            info: true,
            ..q.clone()
        };
        for i in 0..2 {
            rt.click("torrent-details");
            assert_eq!(latest(&fake), info);
            assert!(fake.reply_next_library(Ok(sample_torrent(false))));
            let _ = rt.frame(0.064 + i as f64 * 0.1);
            assert!(rt.find("torrent-info").is_some());
            assert!(rt.find("copy-tracker-0").is_some());
            assert!(rt.find("member-2").is_some());
            assert!(rt.find("torrent-filter").is_some());
            if i == 0 {
                rt.click(if width >= 900. {
                    "close-torrent"
                } else {
                    "back-to-files"
                });
                assert_eq!(latest(&fake), q);
                assert!(fake.reply_next_library(Ok(shared(false))));
                let _ = rt.frame(0.096);
                assert!(rt.find("member-0").is_some());
                assert!(rt.find("torrent-info").is_none());
            }
        }
        rt.click("torrent-has-pieces");
        assert_eq!(
            latest(&fake),
            BrowseQuery {
                subset: MemberFilter::HasPieces,
                file: String::new(),
                members: String::new(),
                paths: String::new(),
                sources: String::new(),
                ..q
            }
        );
    }
}

#[test]
fn pending_magnets_poll_until_resolved_and_close_when_removed() {
    for (state, callout, polling) in [
        ("fetching_metadata", "magnet-resolving-callout", true),
        ("awaiting_registration", "magnet-resolving-callout", true),
        ("failed", "magnet-failed-callout", false),
    ] {
        let fake = FakeBackend::new();
        let mut data = sample_torrent(false);
        let p = Arc::make_mut(&mut data);
        p.active.as_mut().unwrap().state = state.into();
        p.members.rows.clear();
        p.torrents.rows.clear();
        p.details.as_mut().unwrap().status_detail = Some("Metadata progress".into());
        let route = InfoHashHex::new(sample_hash()).browse();
        let mut rt = boot_runtime(&fake, route, (1280., 770.), None);
        assert!(fake.reply_next_library(Ok(data.clone())));
        let _ = rt.frame(0.032);
        assert!(rt.find(callout).is_some());
        assert!(rt.find("torrent-has-pieces").is_none());
        let _ = rt.frame(0.048);
        let _ = rt.frame(2.);
        assert_eq!(fake.pending_count(), usize::from(polling), "{state}");
        if polling {
            assert!(fake.reply_next_library(Ok(data)));
            let _ = rt.frame(0.032);
        }
        rt.click(&format!("cancel-magnet-{}", sample_hash()));
        let _ = rt.frame(0.032);
        assert!(matches!(fake.history().last(), Some(FakeRequest::Action {
            action: ActionKind::CancelMagnet(h), ..
        }) if h.full() == sample_hash()));
        assert!(fake.reply_next_action(Ok(ActionOutcome {
            ok: true,
            message: "Removed".into()
        })));
        let _ = rt.frame(0.032);
        assert_eq!(rt.state.route(), &Route::home());
        assert_eq!(latest(&fake), BrowseQuery::default());
        clear_event_subscription();
    }
}

#[test]
fn opening_and_closing_details_does_not_remount_the_implicit_first_result() {
    let fake = FakeBackend::new();
    let mut rt = boot(&fake, Route::home(), 1440.);
    rt.click("torrent-details");
    let _ = rt.frame(0.048);
    assert_eq!(latest(&fake).torrent, sample_hash());
    assert!(latest(&fake).info);
    assert!(rt.find("member-0").is_some());
    assert!(fake.reply_next_library(Ok(sample_torrent(true))));
    let _ = rt.frame(0.064);
    assert!(rt.notify_popstate("http://localhost:3000/"));
    let _ = rt.frame(0.08);
    assert!(rt.find("member-0").is_some());
    assert!(rt.find("members-loading").is_none());
    assert!(fake.reply_next_library(Ok(shared(false))));
    let _ = rt.frame(0.096);
    assert!(rt.find("manage-file").is_some());
}

#[test]
fn torrent_filter_submits_a_scoped_search_and_uses_the_returned_original_index() {
    for width in [320., 840., 1280.] {
        let fake = FakeBackend::new();
        let q = BrowseQuery {
            torrent: sample_hash().into(),
            ..Default::default()
        };
        let mut rt = boot(&fake, Route::browse(q.clone()), width);
        for (i, term) in [" /SRV/media ", "ABABAB", "missing", "COPY-5906"]
            .into_iter()
            .enumerate()
        {
            let now = 0.08 + i as f64;
            rt.click("torrent-filter");
            for key in [rune::Key::Text(term.into()), rune::Key::Enter] {
                rt.key(rune::KeyEvent {
                    key,
                    mods: Default::default(),
                });
            }
            let _ = rt.frame(now);
            assert_eq!(
                latest(&fake),
                BrowseQuery {
                    within: term.trim().into(),
                    ..q.clone()
                }
            );
            let mut data = shared(false);
            let page = Arc::make_mut(&mut data);
            if term == "missing" {
                page.members.rows.clear();
                page.inspector = None;
            } else if term == "COPY-5906" {
                let m = &mut page.members.rows[0];
                m.index = 5906;
                m.path = "images/copy-5906.iso".into();
                m.file = None;
                m.disk_path = None;
                page.inspector = None;
            }
            assert!(fake.reply_next_library(Ok(data)));
            let _ = rt.frame(now + 0.02);
            if term == "missing" {
                assert!(
                    rt.accessibility_json()
                        .to_string()
                        .contains("No files match this search")
                );
            }
            if term != "COPY-5906" {
                rt.click_by_role("button", "Clear torrent filter");
                assert_eq!(latest(&fake), q);
                assert!(fake.reply_next_library(Ok(shared(false))));
                let _ = rt.frame(now + 0.04);
            }
        }
        rt.click("member-5906");
        let _ = rt.frame(3.2);
        rt.click("download-entry");
        assert!(matches!(fake.history().last(),Some(FakeRequest::Action{
            action:ActionKind::DownloadFiles{hash,selection},..
        }) if hash.full()==sample_hash() && selection.file_indices==[5906]));
    }
}

#[test]
fn a_source_jump_drops_file_only_conditions_before_showing_pieces() {
    let q = BrowseQuery {
        view: BrowseView::Files,
        has: FileFilter::Unmatched,
        results: ">disk".into(),
        file: "ab".repeat(32),
        paths: ">path".into(),
        sources: ">source".into(),
        folder: "/atlas/".into(),
        ..Default::default()
    };
    let source = Go::Source {
        torrent: sample_hash().into(),
        file: q.file.clone(),
    }
    .apply(q, Some(&shared(false)));
    assert_eq!(
        Go::Subset(MemberFilter::HasPieces).apply(source, None),
        BrowseQuery {
            folder: "/atlas/".into(),
            torrent: sample_hash().into(),
            subset: MemberFilter::HasPieces,
            ..Default::default()
        }
    );
}

#[test]
fn compact_inspector_dismisses_with_escape_without_losing_visible_members() {
    for width in [320., 768.] {
        let fake = FakeBackend::new();
        let q = BrowseQuery {
            torrent: sample_hash().into(),
            ..Default::default()
        };
        let mut rt = boot(&fake, Route::browse(q.clone()), width);
        rt.click("torrent-details");
        assert!(fake.reply_next_library(Ok(sample_torrent(false))));
        let _ = rt.frame(0.032);
        rt.settle_all();
        assert!(rt.find("member-2").is_some());
        assert!(rt.find("torrent-info").is_some());
        assert!(!find_nodes_by_role(&a11y_value(&rt), "dialog").is_empty());
        rt.key(rune::KeyEvent {
            key: rune::Key::Escape,
            mods: Default::default(),
        });
        let _ = rt.frame(0.032);
        assert!(rt.state.pane() == Pane::Contents);
        assert_eq!(latest(&fake), q);
        assert!(rt.find("member-2").is_some());
        assert!(rt.find("torrent-info").is_none());
    }
}

#[test]
fn narrow_screen_deep_links_open_the_file_or_the_target_manifest() {
    for (subset, inspector) in [(MemberFilter::Matched, true), (MemberFilter::All, false)] {
        let fake = FakeBackend::new();
        let q = BrowseQuery {
            torrent: sample_hash().into(),
            file: "ab".repeat(32),
            subset,
            ..Default::default()
        };
        let mut rt = boot(&fake, Route::browse(q), 390.);
        assert_eq!(rt.state.pane() == Pane::Inspector, inspector);
        if inspector {
            rt.click("back-to-files");
            let _ = rt.frame(0.048);
        }
        assert!(rt.state.pane() == Pane::Contents);
        rt.click("show-results");
        let _ = rt.frame(0.064);
        assert!(rt.state.pane() == Pane::Results);
        rt.click("open-filters");
        let _ = rt.frame(0.080);
        assert!(rt.state.pane() == Pane::Folders);
    }
}

#[test]
fn short_search_waits_for_enter_and_editing_after_enter_starts_new_history() {
    let fake = FakeBackend::new();
    let mut rt = boot(&fake, Route::home(), 1440.);
    let edit = |rt: &mut Runtime<UiState>, text: &str, now: f64| {
        rt.update(|s, tx| {
            s.library_edit_mut().text = text.into();
            s.edited_search(tx);
        });
        let _ = rt.frame(now);
        let _ = rt.frame(now + 0.4);
    };
    let before = fake.history();
    edit(&mut rt, "音a", 0.05);
    assert_eq!(before, fake.history());
    rt.update(|s, tx| s.search_library(tx));
    assert_eq!(latest(&fake).q, "音a");
    for (i, word) in ["test", "tests", "second"].iter().enumerate() {
        assert!(fake.reply_next_library(Ok(shared(false))));
        edit(&mut rt, word, 1. + i as f64);
        assert_eq!(latest(&fake).q, *word);
        if *word == "tests" {
            rt.update(|s, tx| s.search_library(tx));
        }
    }
    let actions: Vec<_> = rt
        .take_history_requests()
        .into_iter()
        .map(|r| r.action)
        .collect();
    assert_eq!(
        actions,
        [
            HistoryAction::Push,
            HistoryAction::Push,
            HistoryAction::Replace,
            HistoryAction::Push
        ]
    );
}

#[test]
fn browse_announces_loading_and_retries_the_exact_selection() {
    for width in [320., 1000.] {
        let fake = FakeBackend::new();
        let q = BrowseQuery {
            torrent: sample_hash().into(),
            subset: MemberFilter::HasPieces,
            q: "ubuntu".into(),
            ..Default::default()
        };
        let mut rt = boot_runtime(&fake, Route::browse(q.clone()), (width, 600.), None);
        assert!(
            find_nodes_by_role(&a11y_value(&rt), "status")
                .iter()
                .any(|node| node_text(node) == "Opening library…")
        );
        assert!(fake.reply_next_library(Err(BackendError::Unavailable("Offline".into()))));
        rt.frame(0.016);
        assert!(
            find_nodes_by_role(&a11y_value(&rt), "alert")
                .iter()
                .any(|node| node_text(node) == "Couldn’t load the library")
        );
        rt.click("browse-retry");
        assert_eq!(latest(&fake), q);
        assert!(rt.take_history_requests().is_empty());
        assert!(fake.reply_next_library(Ok(shared(false))));
        rt.frame(0.016);
        assert!(rt.find("browse-retry").is_none());
        clear_event_subscription();
    }
}

#[test]
fn opening_the_first_result_keeps_the_file_list_mounted_and_detach_scoped() {
    let fake = FakeBackend::new();
    let mut rt = boot(&fake, Route::home(), 1440.);
    rt.click("member-0");
    let _ = rt.frame(0.048);
    assert_eq!(latest(&fake).torrent, sample_hash());
    assert!(rt.find("member-0").is_some());
    assert!(rt.find("members-loading").is_none());
    assert!(fake.reply_next_library(Ok(shared(false))));
    let _ = rt.frame(0.064);
    rt.click("manage-file");
    let _ = rt.frame(0.080);
    assert_eq!(fake.pending_count(), 0);
    assert!(rt.find("detach-file-7").is_some());
    rt.click("detach-torrent-file-7");
    assert!(matches!(fake.history().last(),Some(FakeRequest::Action{
        action:ActionKind::DetachTorrentFile{hash,file_id},..
    }) if hash.full()==sample_hash() && *file_id==FileId::new(7)));
}
