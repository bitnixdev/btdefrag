use super::*;
use btdefrag_web_types::{BrowseDownload, BrowseTree, DownloadFilesRequest, TorrentFolder};

const ALBUM: &str = "Recordings + 音 #1%/";

#[test]
fn initial_browse_requests_one_level_and_filtered_hits_keep_their_full_paths() {
    assert_eq!(
        Route::library_request(BrowseQuery::default(), None),
        "/api/browse?prefix="
    );
    for (subset, within, q, tree) in [
        (MemberFilter::All, "", "", true),
        (MemberFilter::Available, "", "", true),
        (MemberFilter::Matched, "", "music", false),
        (MemberFilter::All, "track", "", false),
        (MemberFilter::Gaps, "", "", false),
        (MemberFilter::HasPieces, "", "", false),
    ] {
        let path = Route::library_request(
            BrowseQuery {
                prefix: Some(ALBUM.to_owned()),
                within: within.to_owned(),
                q: q.to_owned(),
                subset,
                ..Default::default()
            },
            Some(42),
        );
        let query: BrowseQuery =
            serde_urlencoded::from_str(path.split_once('?').unwrap().1).unwrap();
        assert_eq!(query.prefix.as_deref(), tree.then_some(ALBUM));
        assert_eq!(
            (query.subset, query.within.as_str(), query.q.as_str()),
            (subset, within, q)
        );
        assert!(path.ends_with("&scan_after=42"));
    }
}

fn folder_page(prefix: &str, folder: &str, available: i64, indices: &[i32]) -> Arc<BrowsePage> {
    let mut page = window(sample_hash(), indices);
    let p = Arc::make_mut(&mut page);
    p.tree = Some(BrowseTree {
        prefix: prefix.to_owned(),
        folders: vec![TorrentFolder {
            prefix: folder.to_owned(),
            files: available + 1,
            available,
            size: available * 100 + 250,
            available_size: available * 100,
        }],
    });
    p.members.next = None;
    for m in &mut p.members.rows {
        m.path = format!("{prefix}Track {:02} · Concerto in D.flac", m.index);
        if m.file.is_some() {
            m.have_pieces = m.total_pieces;
            m.also_in.clear();
        }
    }
    page
}

fn last_selection(fake: &FakeBackend) -> DownloadFilesRequest {
    let Some(FakeRequest::Action {
        action: ActionKind::DownloadFiles { selection, .. },
        ..
    }) = fake.history().pop()
    else {
        panic!("expected download")
    };
    selection
}

#[test]
fn closed_folder_checks_and_review_never_load_the_subtree() {
    for width in [320., 1440.] {
        let fake = FakeBackend::new();
        let route = Route::browse(BrowseQuery {
            torrent: sample_hash().into(),
            ..Default::default()
        });
        let mut rt = boot_runtime(&fake, route.clone(), (width, 900.), None);
        assert!(fake.reply_next_library(Ok(folder_page("", ALBUM, 5904, &[3, 42]))));
        let _ = rt.frame(0.032);
        let before = fake.history().len();
        rt.click(&format!("select-folder-{ALBUM}"));
        assert_eq!(rt.state.selection().len(), 5904);
        assert_eq!(rt.state.selection().size(), 590400);
        assert_eq!(rt.state.route(), &route);
        rt.click("select-42");
        rt.click("review-selection");
        assert!(rt.accessibility_json().to_string().contains(ALBUM));
        assert_eq!(fake.history().len(), before);
        rt.click("download-reviewed");
        assert_eq!(
            last_selection(&fake),
            DownloadFilesRequest {
                file_indices: vec![42],
                prefixes: vec![ALBUM.to_owned()],
                ..Default::default()
            }
        );
        assert!(fake.reply_next_action(Ok(ActionOutcome {
            ok: true,
            message: "Started".into()
        })));
        let _ = rt.frame(0.064);
        assert_eq!(rt.state.selection().len(), 0);
    }
}

#[test]
fn nested_choices_survive_open_collapse_and_omit_unchecked_descendants() {
    let fake = FakeBackend::new();
    let route = Route::home();
    let mut rt = boot_runtime(&fake, route, (1440., 850.), Some("http://localhost:3000/"));
    let root = folder_page("", ALBUM, 132, &[]);
    assert!(fake.reply_next_library(Ok(root.clone())));
    rt.frame(0.032);
    rt.click("select-page");
    assert_eq!(rt.state.selection().len(), 132);
    rt.click(&format!("torrent-dir-{ALBUM}"));
    let q = latest(&fake);
    assert_eq!(q.torrent, sample_hash());
    assert_eq!(q.prefix.as_deref(), Some(ALBUM));
    let request = Route::library_request(q.clone(), None);
    assert_eq!(
        Route::parse(&request.replacen("/api/browse", "/", 1)),
        Route::browse(q)
    );
    assert!(rt.find("members-loading").is_some());
    let live = format!("{ALBUM}Live/");
    assert!(fake.reply_next_library(Ok(folder_page(ALBUM, &live, 30, &[17, 42]))));
    rt.frame(0.048);
    rt.click("select-17");
    rt.click(&format!("select-folder-{live}"));
    assert_eq!(rt.state.selection().len(), 101);
    assert_eq!(rt.state.selection().size(), 13200 - 3000 - 17);
    rt.click(&format!("torrent-dir-{ALBUM}"));
    assert!(latest(&fake).prefix.is_none());
    assert!(fake.reply_next_library(Ok(root)));
    rt.frame(0.064);
    rt.click("download-selected");
    assert_eq!(
        last_selection(&fake),
        DownloadFilesRequest {
            prefixes: vec![ALBUM.into()],
            excluded_prefixes: vec![live],
            excluded_indices: vec![17],
            ..Default::default()
        }
    );
}

#[test]
fn checked_folder_accounts_for_single_starts_and_unchecked_files_that_become_linked() {
    for (refresh_first, conflict) in [(false, false), (true, false), (false, true), (true, true)] {
        let fake = FakeBackend::new();
        let mut rt = boot_runtime(&fake, Route::home(), (1440., 850.), None);
        let mut root = folder_page("", ALBUM, 5, &[]);
        Arc::make_mut(&mut root).tree.as_mut().unwrap().folders[0].available_size = 300 + 17 + 42;
        assert!(fake.reply_next_library(Ok(root)));
        rt.frame(0.032);
        rt.click(&format!("select-folder-{ALBUM}"));
        rt.click(&format!("torrent-dir-{ALBUM}"));
        let mut page = folder_page(ALBUM, &format!("{ALBUM}Live/"), 3, &[17, 42]);
        assert!(fake.reply_next_library(Ok(page.clone())));
        rt.frame(0.048);
        rt.click("select-42");
        rt.click("member-17");
        rt.click("download-entry");
        assert_eq!(last_selection(&fake).file_indices, [17]);
        let rows = &mut Arc::make_mut(&mut page).members.rows;
        rows[0].download = rows[2].download.clone();
        rows[1].file = rows[3].file.clone();
        if refresh_first {
            fake.emit_data_changed();
            rt.frame(0.064);
            assert!(fake.reply_next_library(Ok(page.clone())));
            rt.frame(0.080);
        }
        let response = if conflict {
            Err(BackendError::from_http_body(
                409,
                r#"{"ok":false,"message":"Already downloading","unavailable_indices":[17]}"#,
            ))
        } else {
            Ok(ActionOutcome {
                ok: true,
                message: "Started".into(),
            })
        };
        assert!(fake.reply_next_action(response));
        rt.frame(0.096);
        assert!(fake.reply_next_library(Ok(page)));
        rt.frame(0.112);
        assert_eq!(
            rt.state.selection().len(),
            3,
            "refresh first {refresh_first}, conflict {conflict}"
        );
        assert_eq!(rt.state.selection().size(), 300);
        rt.click("download-selected");
        assert_eq!(
            last_selection(&fake),
            DownloadFilesRequest {
                prefixes: vec![ALBUM.to_owned()],
                ..Default::default()
            }
        );
    }
}

#[test]
fn compact_rows_fit_a_single_line_at_phone_and_desktop_widths() {
    for width in [320., 390., 1240., 1440.] {
        let fake = FakeBackend::new();
        let route = Route::browse(BrowseQuery {
            torrent: sample_hash().into(),
            ..Default::default()
        });
        let mut rt = boot_runtime(&fake, route, (width, 800.), None);
        let mut data = folder_page(ALBUM, &format!("{ALBUM}Bonus tracks/"), 12, &[3, 17, 42]);
        let m = &mut Arc::make_mut(&mut data).members.rows[0];
        m.size = 1_483_923_554;
        m.have_pieces = 133;
        m.total_pieces = 3741;
        assert!(fake.reply_next_library(Ok(data)));
        rt.frame(0.032);
        let elements = rt.elements();
        let rect = |key: &str| {
            elements
                .iter()
                .find(|e| e.key.as_deref() == Some(key))
                .expect(key)
                .rect
        };
        let list = rect("browse-members");
        let size = rect("file-size-0");
        let dump = rt.accessibility_json().to_string();
        assert!(dump.contains("133/3741 pieces") && dump.contains("complete"));
        assert!(!dump.contains("Only here") && rt.find("show-paths").is_none());
        for index in [0, 3, 17, 42, 90] {
            let slot = rect(&format!("slot-{index}"));
            let status = rect(&format!("piece-count-{index}"));
            let bytes = rect(&format!("file-size-{index}"));
            assert!(slot[3] <= 32. && slot[3] >= 24., "{slot:?}");
            assert!(
                (size[0] + size[2] - bytes[0] - bytes[2]).abs() < 1.,
                "{width} {size:?} {bytes:?}"
            );
            assert!(
                bytes[0] + bytes[2] + 4. <= status[0],
                "{width} {bytes:?} {status:?}"
            );
            assert!(
                status[0] + status[2] <= list[0] + list[2] + 0.5,
                "{width} {status:?} {list:?}"
            );
            assert!(rect(&format!("member-{index}"))[2] > 48., "{width} {index}");
        }
    }
}

fn window(hash: &str, indices: &[i32]) -> Arc<BrowsePage> {
    let mut page = shared(false);
    let p = Arc::make_mut(&mut page);
    if let Some(active) = p.active.as_mut() {
        active.info_hash = hash.into();
        active.files = 100;
        p.torrents.rows = vec![
            active.clone(),
            BrowseTorrent {
                info_hash: if hash == sample_hash() {
                    other_hash()
                } else {
                    sample_hash()
                }
                .into(),
                name: "Set B".into(),
                ..active.clone()
            },
        ];
    }
    let linked = p.members.rows[0].clone();
    p.members.rows = indices
        .iter()
        .map(|&index| BrowseMember {
            index,
            kind: Default::default(),
            path: format!("dir-{index}/same.bin"),
            size: i64::from(index),
            file: None,
            disk_path: None,
            download: None,
            also_in: vec![],
            have_pieces: 0,
            total_pieces: 1,
        })
        .collect();
    p.members.rows.push(BrowseMember {
        index: 90,
        path: "started.bin".into(),
        file: None,
        download: Some(BrowseDownload {
            id: 31,
            state: "downloading".into(),
            target_path: "/target".into(),
            target_size: 200,
            peers_connected: 2,
            bytes_downloaded: 100,
            bytes_verified: 80,
        }),
        ..linked.clone()
    });
    p.members.rows.push(linked);
    p.members.next = Some(">90".into());
    page
}

fn loaded(fake: &FakeBackend, w: f32) -> Runtime<UiState> {
    let route = Route::browse(BrowseQuery {
        torrent: sample_hash().into(),
        ..Default::default()
    });
    let url = format!("http://localhost:3000{}", route.canonical_path());
    let mut rt = boot_runtime(fake, route, (w, 900.), Some(&url));
    assert!(fake.reply_next_library(Ok(window(sample_hash(), &[3, 17, 42]))));
    let _ = rt.frame(0.032);
    rt
}

#[test]
fn downloading_rows_show_pieces_and_the_inspector_measures_verified_bytes() {
    for w in [390., 1280.] {
        for (verified, size, text) in [
            (80, 200, "40.0%"),
            (259872927, 1468476314, "17.7%"),
            (1, 100000, "<0.1%"),
            (99999, 100000, ">99.9%"),
        ] {
            let fake = FakeBackend::new();
            let route = Route::browse(BrowseQuery {
                torrent: sample_hash().into(),
                ..Default::default()
            });
            let mut rt = boot_runtime(&fake, route, (w, 900.), None);
            let mut data = window(sample_hash(), &[]);
            let row = &mut Arc::make_mut(&mut data).members.rows[0];
            row.have_pieces = 0;
            row.total_pieces = 241;
            row.size = size;
            let download = row.download.as_mut().unwrap();
            download.bytes_verified = verified;
            download.bytes_downloaded = size;
            download.target_size = size;
            assert!(fake.reply_next_library(Ok(data)));
            let _ = rt.frame(0.032);
            assert!(rt.find("member-90").is_some());
            let list = rt.accessibility_json().to_string();
            assert!(
                list.contains("0/241 pieces") && !list.contains(text),
                "{w} {text}"
            );
            rt.click("member-90");
            rt.settle_all();
            assert!(
                rt.accessibility_json().to_string().contains(text),
                "{w} {text}"
            );
        }
    }
}

fn submitted(fake: &FakeBackend) -> Vec<Vec<i32>> {
    fake.history()
        .into_iter()
        .filter_map(|request| match &request {
            FakeRequest::Action {
                action: action @ ActionKind::DownloadFiles { selection, .. },
                ..
            } => {
                assert_eq!(
                    action.method_and_path(),
                    (
                        "POST",
                        format!("/api/torrents/{}/files/download", sample_hash())
                    )
                );
                Some(selection.file_indices.clone())
            }
            _ => None,
        })
        .collect()
}

#[test]
fn linked_empty_files_inspect_the_entry_without_following_the_shared_digest() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::home(), (1240., 860.), None);
    let mut page = shared(false);
    let p = Arc::make_mut(&mut page);
    p.inspector = None;
    let m = &mut p.members.rows[0];
    m.size = 0;
    m.total_pieces = 0;
    m.have_pieces = 0;
    m.path = "logs/a.log".into();
    let f = m.file.as_mut().unwrap();
    f.size = 0;
    f.locations = 464;
    let mut other = m.clone();
    other.index = 1;
    other.path = "logs/b.log".into();
    p.members.rows.push(other);
    assert!(fake.reply_next_library(Ok(page)));
    let _ = rt.frame(0.032);
    assert!(rt.find("show-paths").is_none());
    assert!(rt.find("disk-name").is_none());
    assert!(rt.find(&format!("also-0-{}", other_hash())).is_none());
    assert!(rt.find("select-0").is_none());
    for index in [1, 0] {
        rt.click(&format!("member-{index}"));
        let page = rt.state.library().ready().unwrap();
        assert_eq!(rt.state.selection().entry(page).unwrap().index, index);
        assert!(rt.find("download-entry").is_none());
        assert!(a11y_value(&rt).to_string().contains("Empty file"));
    }
}

#[test]
fn only_regular_empty_files_are_downloadable() {
    use btdefrag_web_types::BrowseEntryKind;

    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::home(), (1240., 860.), None);
    let mut page = window(sample_hash(), &[3, 17, 42]);
    let rows = &mut Arc::make_mut(&mut page).members.rows;
    for m in &mut rows[..3] {
        m.size = 0;
        m.total_pieces = 0;
    }
    rows[1].kind = BrowseEntryKind::Symlink;
    rows[2].kind = BrowseEntryKind::Unknown;
    assert!(fake.reply_next_library(Ok(page)));
    let _ = rt.frame(0.032);
    rt.click("select-page");
    assert_eq!(rt.state.selection().indices(), [3]);
    for (i, reason) in [
        (17, "Downloads skip symbolic links"),
        (42, "Register the torrent again"),
    ] {
        assert!(rt.find(&format!("select-{i}")).is_none());
        rt.click(&format!("member-{i}"));
        assert!(rt.find("download-entry").is_none());
        assert!(a11y_value(&rt).to_string().contains(reason));
        rt.update(|s, _| s.download_files(sample_hash(), Some(i)));
        assert!(submitted(&fake).is_empty());
    }
    rt.click("download-selected");
    assert_eq!(submitted(&fake), [vec![3]]);
}

#[test]
fn short_windows_scroll_the_torrent_header_and_keep_selected_downloads_in_reach() {
    for size in [(670., 332.), (390., 360.), (940., 375.)] {
        let fake = FakeBackend::new();
        let route = Route::browse(BrowseQuery {
            torrent: sample_hash().into(),
            file: "ab".repeat(32),
            subset: MemberFilter::All,
            ..Default::default()
        });
        let mut rt = boot_runtime(&fake, route, size, None);
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[3, 17, 42, 51, 70]))));
        let _ = rt.frame(0.032);
        // The deep-linked file is last, below the variable-height header.
        let linked = rt.find("slot-0").expect("linked row").1;
        assert!(
            linked > rt.find("download-toolbar").expect("download controls").1 && linked < size.1
        );
        rt.update(|_, tx| tx.scroll_into_view("select-42"));
        rt.settle_all();
        let _ = rt.frame(0.048);
        let elements = rt.elements();
        let rect = |key| {
            elements
                .iter()
                .find(|e| e.key.as_deref() == Some(key))
                .expect(key)
                .rect
        };
        let toolbar = rect("download-toolbar");
        let check = rect("select-42");
        assert!(
            toolbar[1] > rect("browse-scope")[1] && toolbar[1] + toolbar[3] <= check[1],
            "{size:?} toolbar {toolbar:?}, checkbox {check:?}"
        );
        assert!(check[1] + check[3] <= rect("members-pager")[1], "{size:?}");
        rt.click("select-42");
        rt.click("download-selected");
        assert_eq!(submitted(&fake), [vec![42]]);
    }
}

#[test]
fn review_and_submit_sparse_files_across_windows_without_losing_original_indices() {
    for width in [320., 960., 1440.] {
        let fake = FakeBackend::new();
        let mut rt = loaded(&fake, width);
        assert!(rt.find("select-0").is_none());
        assert!(rt.find("select-90").is_none());
        rt.click("select-17");
        let _ = rt.frame(0.048);
        rt.click("select-page");
        let _ = rt.frame(0.064);
        assert_eq!(rt.state.selection().indices(), [3, 17, 42]);
        rt.click("select-3");
        let _ = rt.frame(0.080);
        rt.click("Next-entries");
        let _ = rt.frame(0.096);
        assert_eq!(latest(&fake).members, ">90");
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[94, 98]))));
        let _ = rt.frame(0.112);
        for (step, expected) in [
            (0, [17, 42, 94, 98].as_slice()),
            (1, &[17, 42]),
            (2, &[17, 42, 94, 98]),
        ] {
            rt.click("select-page");
            let _ = rt.frame(0.128 + 0.016 * step as f64);
            assert_eq!(rt.state.selection().indices(), expected);
        }
        rt.click("review-selection");
        let _ = rt.frame(0.176);
        assert!(rt.find("selection-review").is_some());
        rt.click("remove-choice-42");
        let _ = rt.frame(0.192);
        assert_eq!(rt.state.selection().size(), 17 + 94 + 98);
        rt.click("download-reviewed");
        let _ = rt.frame(0.208);
        rt.state.download_files(sample_hash(), None);
        assert_eq!(submitted(&fake), [vec![17, 94, 98]]);
        assert!(fake.reply_next_action(Ok(ActionOutcome {
            ok: true,
            message: "started".into()
        })));
        let _ = rt.frame(0.224);
        assert_eq!(rt.state.selection().len(), 0);
        assert!(rt.state.pane() == Pane::Contents);
        assert_eq!(latest(&fake).members, ">90");
    }
}

#[test]
fn compact_review_dismisses_by_swipe_without_submitting_or_forgetting_files() {
    use rune::TouchPhase::{Ended, Moved, Started};
    let fake = FakeBackend::new();
    let mut rt = loaded(&fake, 390.);
    rt.click("select-page");
    let _ = rt.frame(0.032);
    rt.click("review-selection");
    let _ = rt.frame(0.032);
    rt.settle_all();
    assert!(rt.find("selection-review").is_some());
    assert!(rt.find("select-17").is_some());
    for (phase, x, time) in [
        (Started, 60., 1.),
        (Moved, 100., 1.02),
        (Moved, 300., 1.14),
        (Ended, 336., 1.16),
    ] {
        rt.touch(1, phase, x, 500., time);
    }
    let _ = rt.frame(0.032);
    rt.settle_all();
    assert!(rt.state.pane() == Pane::Contents);
    assert!(rt.find("selection-review").is_none());
    assert_eq!(rt.state.selection().indices(), [3, 17, 42]);
    assert!(submitted(&fake).is_empty());
}

#[test]
fn inspector_and_single_download_are_independent_of_the_checked_files() {
    for width in [320., 1440.] {
        let fake = FakeBackend::new();
        let mut rt = loaded(&fake, width);
        let route = rt.state.route().clone();
        rt.click("select-17");
        let _ = rt.frame(0.048);
        rt.click("member-42");
        let _ = rt.frame(0.064);
        assert_eq!(*rt.state.route(), route);
        assert_eq!(rt.state.selection().indices(), [17]);
        assert!(rt.find("entry-42").is_some());
        rt.click("download-entry");
        assert_eq!(submitted(&fake), [vec![42]]);
        assert!(fake.reply_next_action(Ok(ActionOutcome {
            ok: true,
            message: "started".into()
        })));
        let _ = rt.frame(0.080);
        assert_eq!(rt.state.selection().indices(), [17]);
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[3, 17, 42]))));
        let _ = rt.frame(0.096);
        if width < 900. {
            rt.click("back-to-files");
            let _ = rt.frame(0.112);
        }
        rt.click("member-90");
        let _ = rt.frame(0.128);
        assert!(rt.find("download-entry").is_none());
        rt.click("cancel-entry-31");
        assert!(
            matches!(fake.history().last(),Some(FakeRequest::Action{action:ActionKind::CancelDownload(id),..}) if *id==DownloadId::new(31))
        );
    }
}

#[test]
fn failed_selection_survives_refresh_but_a_newly_linked_file_drops_out() {
    let fake = FakeBackend::new();
    let mut rt = loaded(&fake, 1440.);
    rt.click("select-page");
    let _ = rt.frame(0.048);
    rt.click("download-selected");
    assert_eq!(submitted(&fake), [vec![3, 17, 42]]);
    assert!(fake.reply_next_action(Err(BackendError::Http {
        status: 409,
        message: "already linked".into()
    })));
    let _ = rt.frame(0.064);
    assert_eq!(rt.state.selection().indices(), [3, 17, 42]);
    let mut refresh = window(sample_hash(), &[3, 17, 42]);
    Arc::make_mut(&mut refresh).members.rows[1].file = shared(true).members.rows[0].file.clone();
    assert!(fake.reply_next_library(Ok(refresh)));
    let _ = rt.frame(0.080);
    assert_eq!(rt.state.selection().indices(), [3, 42]);
    rt.click("subset-Unbound");
    let _ = rt.frame(0.096);
    assert!(fake.reply_next_library(Ok(window(sample_hash(), &[3, 42]))));
    let _ = rt.frame(0.112);
    rt.click("download-selected");
    assert_eq!(submitted(&fake), [vec![3, 17, 42], vec![3, 42]]);
    let _ = rt.frame(0.128);
    rt.click_by_role("button", "Open Set B");
    let _ = rt.frame(0.144);
    assert_eq!(latest(&fake).torrent, other_hash());
    assert!(fake.reply_next_library(Ok(window(other_hash(), &[3]))));
    let _ = rt.frame(0.160);
    assert_eq!(rt.state.selection().len(), 0);
    rt.click("select-3");
    let _ = rt.frame(0.176);
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "started".into()
    })));
    let _ = rt.frame(0.192);
    assert_eq!(rt.state.selection().indices(), [3]);
}

#[test]
fn cancelling_the_last_transfer_on_a_later_page_keeps_the_filter_and_closes_the_drawer() {
    let fake = FakeBackend::new();
    let mut q = BrowseQuery {
        torrent: sample_hash().into(),
        members: ">88".into(),
        subset: MemberFilter::Downloading,
        within: "bin".into(),
        ..Default::default()
    };
    let mut rt = boot_runtime(&fake, Route::browse(q.clone()), (390., 720.), None);
    let mut data = window(sample_hash(), &[]);
    let p = Arc::make_mut(&mut data);
    p.inspector = None;
    p.members.rows.retain(|m| m.index == 90);
    p.members.next = None;
    p.members.previous = Some("<90".into());
    assert!(fake.reply_next_library(Ok(data.clone())));
    let _ = rt.frame(0.032);
    rt.click("member-90");
    let _ = rt.frame(0.032);
    rt.settle_all();
    rt.click("cancel-entry-31");
    assert!(fake.reply_next_action(Ok(ActionOutcome {
        ok: true,
        message: "Cancelled".into()
    })));
    let _ = rt.frame(0.032);
    Arc::make_mut(&mut data).members = Default::default();
    assert!(fake.reply_next_library(Ok(data)));
    let _ = rt.frame(0.032);
    assert!(rt.find("inspector-pane").is_none());
    assert!(rt.state.pane() == Pane::Contents);
    assert!(rt.find("members-empty").is_some());
    rt.click("first-entries");
    q.members.clear();
    assert_eq!(latest(&fake), q);
}

#[test]
fn file_groups_in_details_filter_browse_and_retain_hidden_checks() {
    use btdefrag_web_types::BrowseAvailability;
    for (title, subset, index) in [
        ("Available", MemberFilter::Available, 42),
        ("Downloading", MemberFilter::Downloading, 90),
        ("Linked", MemberFilter::Linked, 0),
    ] {
        for width in [320., 1280.] {
            let fake = FakeBackend::new();
            let mut rt = loaded(&fake, width);
            let query = latest(&fake);
            rt.click("select-17");
            let _ = rt.frame(0.032);
            rt.click("torrent-details");
            let mut info = window(sample_hash(), &[3, 17, 42]);
            let page = Arc::make_mut(&mut info);
            page.inspector = None;
            page.details = sample_torrent(true).details.clone();
            page.availability = Some(BrowseAvailability {
                available: 98,
                linked: 1,
                downloading: 1,
            });
            assert!(fake.reply_next_library(Ok(info)));
            let _ = rt.frame(0.032);
            rt.settle_all();
            rt.click(&format!("torrent-{title}"));
            assert_eq!(latest(&fake), BrowseQuery { subset, ..query });
            let mut group = window(sample_hash(), &[3, 17, 42]);
            let page = Arc::make_mut(&mut group);
            page.members.rows.retain(|m| m.index == index);
            if subset == MemberFilter::Downloading {
                // Another copy has since been linked. The transfer remains reachable.
                page.members.rows[0].file = shared(false).members.rows[0].file.clone();
            }
            assert!(fake.reply_next_library(Ok(group)));
            let _ = rt.frame(0.032);
            assert!(rt.find(&format!("subset-{title}")).is_some());
            assert!(rt.find(&format!("member-{index}")).is_some());
            assert!(rt.find("torrent-info").is_none());
            assert_eq!(rt.state.selection().indices(), [17]);
            if subset == MemberFilter::Downloading {
                rt.click("member-90");
                let _ = rt.frame(0.032);
                assert!(rt.find("cancel-entry-31").is_some());
                assert!(rt.find("select-90").is_none());
            }
        }
    }
}

#[test]
fn stale_files_from_other_pages_are_removed_before_an_explicit_retry() {
    let fake = FakeBackend::new();
    let mut rt = loaded(&fake, 1280.);
    rt.click("select-page");
    let _ = rt.frame(0.032);
    rt.click("Next-entries");
    assert!(fake.reply_next_library(Ok(window(sample_hash(), &[94, 98]))));
    let _ = rt.frame(0.032);
    rt.click("select-page");
    let _ = rt.frame(0.032);
    rt.click("download-selected");
    let before = vec![3, 17, 42, 94, 98];
    assert_eq!(submitted(&fake), std::slice::from_ref(&before));
    let body = r#"{"ok":false,"message":"Files already linked","unavailable_indices":[17,3]}"#;
    assert!(fake.reply_next_action(Err(BackendError::from_http_body(409, body))));
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.selection().indices(), [42, 94, 98]);
    assert_eq!(rt.state.toast().unwrap().message(), "Files already linked");
    assert!(fake.reply_next_library(Ok(window(sample_hash(), &[94, 98]))));
    let _ = rt.frame(0.032);
    assert_eq!(submitted(&fake), std::slice::from_ref(&before));
    rt.click("download-selected");
    assert_eq!(submitted(&fake), [before, vec![42, 94, 98]]);
}

#[test]
fn every_subset_round_trips_by_index_through_an_event_refresh() {
    for mask in 0..8 {
        let fake = FakeBackend::new();
        let mut rt = loaded(&fake, 1280.);
        let expected = [3, 17, 42]
            .into_iter()
            .enumerate()
            .filter_map(|(i, index)| (mask & (1 << i) != 0).then_some(index))
            .collect::<Vec<_>>();
        for &index in expected.iter().rev() {
            rt.state
                .toggle_selection(sample_hash(), Some(&crate::state::Choice::File(index)));
        }
        fake.emit_data_changed();
        let _ = rt.frame(0.048);
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[3, 17, 42]))));
        let _ = rt.frame(0.064);
        assert_eq!(rt.state.selection().indices(), expected);
        rt.state.download_files(sample_hash(), None);
        if expected.is_empty() {
            assert!(submitted(&fake).is_empty());
        } else {
            assert_eq!(submitted(&fake), [expected]);
        }
    }
}

#[test]
fn narrow_one_manifest_without_moving_the_library_or_discarding_hidden_checks() {
    for width in [320., 960., 1440.] {
        let fake = FakeBackend::new();
        let q = BrowseQuery {
            name: "Set A".into(),
            q: "disk".into(),
            results: ">page".into(),
            folder: "/disk/".into(),
            torrent: sample_hash().into(),
            subset: MemberFilter::Unbound,
            members: ">13".into(),
            ..Default::default()
        };
        let route = Route::browse(q.clone());
        let url = format!("http://localhost:3000{}", route.canonical_path());
        let mut rt = boot_runtime(&fake, route, (width, 770.), Some(&url));
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[17, 42]))));
        let _ = rt.frame(0.032);
        assert!(rt.find("torrent-filter").is_some());
        rt.click("select-17");
        let _ = rt.frame(0.048);
        rt.update(|s, tx| {
            s.within_edit_mut().text = "42".into();
            s.edited_within(tx);
        });
        let _ = rt.frame(0.06);
        assert_eq!(latest(&fake), q);
        let _ = rt.frame(0.5);
        let expected = BrowseQuery {
            within: "42".into(),
            members: String::new(),
            ..q
        };
        assert_eq!(latest(&fake), expected);
        assert_eq!(
            Route::parse(&rt.state.route().canonical_path()),
            Route::browse(expected.clone())
        );
        assert!(rt.find("member-17").is_none());
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[42]))));
        let _ = rt.frame(0.54);
        rt.click("select-42");
        let _ = rt.frame(0.56);
        assert_eq!(rt.state.selection().indices(), [17, 42]);
        rt.click("subset-Has pieces");
        let _ = rt.frame(0.58);
        assert_eq!(latest(&fake).within, "42");
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[42]))));
        let _ = rt.frame(0.6);
        rt.update(|s, tx| {
            s.within_edit_mut().text.clear();
            s.search_within(tx);
        });
        assert_eq!(
            latest(&fake),
            BrowseQuery {
                within: String::new(),
                subset: MemberFilter::HasPieces,
                ..expected
            }
        );
        assert!(fake.reply_next_library(Ok(window(sample_hash(), &[42]))));
        let _ = rt.frame(0.64);
        rt.click("download-selected");
        let _ = rt.frame(0.68);
        assert_eq!(submitted(&fake), [vec![17, 42]]);
    }
}
