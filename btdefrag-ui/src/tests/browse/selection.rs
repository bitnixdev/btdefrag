use super::*;
use btdefrag_web_types::BrowseDownload;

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

fn submitted(fake: &FakeBackend) -> Vec<Vec<i32>> {
    fake.history()
        .into_iter()
        .filter_map(|request| match &request {
            FakeRequest::Action {
                action: action @ ActionKind::DownloadFiles { file_indices, .. },
                ..
            } => {
                assert_eq!(
                    action.method_and_path(),
                    (
                        "POST",
                        format!("/api/torrents/{}/files/download", sample_hash())
                    )
                );
                Some(file_indices.clone())
            }
            _ => None,
        })
        .collect()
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
            rt.state.toggle_selection(sample_hash(), Some(index));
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
