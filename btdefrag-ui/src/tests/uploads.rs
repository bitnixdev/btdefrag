use super::*;
use btdefrag_web_types::{UploadActivity, UploadPhase};

fn setup(fake: &FakeBackend, width: f32) -> Runtime<UiState> {
    let mut rt = boot_runtime(fake, Route::Activity, (width, 900.), None);
    let mut activity = empty_activity();
    Arc::make_mut(&mut activity).default_download_dir = Some("/pools/scratch/torrents".into());
    assert!(fake.reply_next_activity(Ok(activity)));
    let _ = rt.frame(0.032);
    rt.click("open-upload-composer");
    let _ = rt.frame(0.048);
    rt
}

fn requests(fake: &FakeBackend) -> Vec<Vec<u8>> {
    fake.history()
        .iter()
        .filter_map(|item| {
            let FakeRequest::Action {
                action:
                    ActionKind::UploadTorrent {
                        file,
                        data_directory,
                    },
                ..
            } = item
            else {
                return None;
            };
            assert_eq!(data_directory.as_deref(), Some("/pools/scratch/torrents"));
            Some(file.0.read_bytes().unwrap())
        })
        .collect()
}

fn accepted() -> Result<ActionOutcome, BackendError> {
    Ok(ActionOutcome {
        ok: true,
        message: "Queued for matching".into(),
    })
}

#[test]
fn picked_and_dropped_batches_lock_input_and_only_retry_rejected_files() {
    for (pick, width) in [(true, 390.), (false, 1280.)] {
        let fake = FakeBackend::new();
        let mut rt = setup(&fake, width);
        let files = vec![
            FileHandle::from_bytes("same.torrent", vec![1]),
            FileHandle::from_bytes("same.torrent", vec![2]),
            FileHandle::from_bytes("last.TORRENT", vec![3]),
        ];
        if pick {
            rt.click("choose-torrent-file");
            let _ = rt.frame(0.06);
            assert!(rt.file_dialog_multiple() && rt.file_dialog_handles());
            rt.resolve_file_dialog_handles(Some(files)).unwrap();
        } else {
            rt.update(|s, _| assert!(s.on_torrent_files_dropped(&files)));
        }
        let _ = rt.frame(0.080);
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("Upload 3 files")
        );
        // A prior picker can finish while the submitted handles are being read.
        rt.click("choose-torrent-file");
        let _ = rt.frame(0.096);
        rt.click("submit-upload");
        let _ = rt.frame(0.112);
        rt.resolve_file_dialog_handles(Some(vec![FileHandle::from_bytes("late.torrent", vec![4])]))
            .unwrap();
        let _ = rt.frame(0.128);
        let tree = a11y_value(&rt);
        assert!(!tree.to_string().contains("late.torrent"));
        assert!(is_disabled(
            find_nodes_by_role(&tree, "button")
                .into_iter()
                .find(|node| node_text(node) == "Change files…")
                .unwrap()
        ));
        rt.update(|s, tx| {
            s.open_file_picker(tx);
            assert!(
                !s.on_torrent_files_dropped(&[FileHandle::from_bytes("late.torrent", vec![5])])
            );
            assert!(s.upload_data_dir_edit_mut().is_none());
            assert!(!s.submit_upload());
        });
        assert!(!rt.file_dialog_handles());
        assert_eq!(requests(&fake), [vec![1]]);
        assert!(fake.reply_next_upload(accepted(), None));
        let _ = rt.frame(0.144);
        assert_eq!(requests(&fake), [vec![1], vec![2]]);
        assert!(
            rt.accessibility_json()
                .to_string()
                .contains("Uploading 2 of 3")
        );
        assert!(fake.reply_next_upload(
            Err(BackendError::InvalidInput("invalid torrent".into())),
            None
        ));
        let _ = rt.frame(0.160);
        assert_eq!(requests(&fake), [vec![1], vec![2], vec![3]]);
        assert!(fake.reply_next_upload(accepted(), Some(InfoHashHex::new(sample_hash()))));
        let _ = rt.frame(0.176);
        let tree = rt.accessibility_json().to_string();
        assert!(tree.contains("invalid torrent") && tree.contains("Retry 1 file"));
        assert!(!tree.contains("last.TORRENT"));
        rt.click("submit-upload");
        let _ = rt.frame(0.192);
        assert_eq!(requests(&fake), [vec![1], vec![2], vec![3], vec![2]]);
        assert!(fake.reply_next_upload(accepted(), None));
        let _ = rt.frame(0.208);
        assert!(matches!(rt.state.composer(), AddComposer::Closed));
        assert_eq!(rt.state.route(), &Route::Activity);
        clear_event_subscription();
    }
}

#[test]
fn closing_a_running_batch_does_not_discard_rejections_or_replace_another_form() {
    for reopen_early in [true, false] {
        let fake = FakeBackend::new();
        let mut rt = setup(&fake, 820.);
        rt.update(|s, _| {
            s.on_torrent_files_dropped(&[FileHandle::from_bytes("retry.torrent", vec![1])]);
            s.upload_data_dir_edit_mut().unwrap().text = "/srv/alternate".into();
            assert!(s.submit_upload());
            s.close_composer();
            if reopen_early {
                s.open_upload_composer();
                assert!(s.upload_data_dir_edit_mut().is_none());
            } else {
                s.open_scan_composer();
            }
        });
        assert!(fake.reply_next_upload(
            Ok(ActionOutcome {
                ok: false,
                message: "Queue is full".into()
            }),
            None
        ));
        let _ = rt.frame(0.080);
        if !reopen_early {
            assert!(matches!(rt.state.composer(), AddComposer::Scan { .. }));
            rt.update(|s, _| s.open_upload_composer());
        }
        assert!(
            matches!(rt.state.composer(),AddComposer::Upload{files,data_dir,..}
            if files.len()==1 && files[0].failure.as_deref()==Some("Queue is full")
                && data_dir.text=="/srv/alternate")
        );
        rt.update(|s, _| {
            s.close_composer();
            s.open_upload_composer();
        });
        assert!(matches!(rt.state.composer(), AddComposer::Upload{files,..} if files.is_empty()));
        clear_event_subscription();
    }
}

#[test]
fn changing_files_cancelled_or_refused_preserves_the_previous_selection() {
    let fake = FakeBackend::new();
    let mut rt = setup(&fake, 800.);
    rt.update(|s, _| {
        s.on_torrent_files_dropped(&[
            FileHandle::from_bytes("keep.torrent", vec![1]),
            FileHandle::from_bytes("bad.txt", vec![2]),
        ]);
    });
    let _ = rt.frame(0.06);
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.08);
    rt.resolve_file_dialog_handles(None).unwrap();
    let _ = rt.frame(0.1);
    assert!(rt.accessibility_json().to_string().contains("keep.torrent"));
    rt.click("choose-torrent-file");
    let _ = rt.frame(0.12);
    rt.refuse_file_dialog("picker unavailable");
    let _ = rt.frame(0.14);
    let tree = rt.accessibility_json().to_string();
    assert!(tree.contains("keep.torrent") && tree.contains("picker unavailable"));
    rt.click("submit-upload");
    let _ = rt.frame(0.16);
    assert_eq!(requests(&fake), [vec![1]]);
    clear_event_subscription();
}

#[test]
fn activity_reports_matching_progress_until_uploads_settle_and_links_to_library() {
    let fake = FakeBackend::new();
    let mut rt = boot_runtime(&fake, Route::Activity, (1280., 1000.), None);
    let mut activity = empty_activity();
    let jobs = &mut Arc::make_mut(&mut activity).uploads;
    for (i, phase) in [
        UploadPhase::Queued,
        UploadPhase::Matching,
        UploadPhase::Waiting,
        UploadPhase::Confirming,
        UploadPhase::Verifying,
        UploadPhase::Complete,
        UploadPhase::Failed("disk full".into()),
    ]
    .into_iter()
    .enumerate()
    {
        jobs.push(UploadActivity {
            info_hash: format!("{i:040x}"),
            name: format!("Linux image {i}"),
            phase,
            checks: i as u64,
        });
    }
    assert!(fake.reply_next_activity(Ok(activity.clone())));
    let _ = rt.frame(0.032);
    let tree = rt.accessibility_json().to_string();
    for text in [
        "Queued for matching",
        "Matching local files",
        "1 check",
        "Waiting to register",
        "Confirming matches",
        "Verifying pieces",
        "Added to library",
        "disk full",
    ] {
        assert!(tree.contains(text), "missing {text}");
    }
    let _ = rt.frame(2.);
    Arc::make_mut(&mut activity).uploads.drain(..5);
    assert!(fake.reply_next_activity(Ok(activity)));
    let _ = rt.frame(2.1);
    let _ = rt.frame(5.);
    assert_eq!(fake.pending_count(), 0);
    let hash = format!("{:040x}", 5);
    rt.click(&format!("upload-link-{hash}"));
    let _ = rt.frame(5.016);
    assert_eq!(rt.state.route(), &InfoHashHex::new(hash).browse());
    clear_event_subscription();
}
