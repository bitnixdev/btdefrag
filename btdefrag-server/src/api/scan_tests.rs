use super::*;
use crate::storage::scan::{ScanActivity, ScanProgress as Progress, ScanRates, ScanResult};
use std::time::Duration;
use tokio_stream::StreamExt;

#[tokio::test]
async fn slow_or_disconnected_rpc_does_not_own_scan_progress() -> anyhow::Result<()> {
    let (queue, mut commands) = CommandQueue::channel(1);
    let tracker = crate::web::ScanTracker::default();
    let (events, mut changes) = tokio::sync::broadcast::channel(32);
    let server = BtDefragRpc {
        state: Arc::new(tokio::sync::RwLock::new(ServerState {
            scans: (tracker.clone(), events),
            command_tx: Some(queue),
            dht: None,
            tracker_client: Arc::new(crate::tracker::TrackerClient::new()),
            own_db: None,
            file_store: None,
            bitmagnet: None,
            downloads: None,
        })),
    };
    let request = || {
        Request::new(ScanRequest {
            directories: vec!["first".into(), "second".into()],
            include_dotfiles: true,
            fast: true,
        })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        for disconnected in [false, true] {
            let stream = server.scan(request()).await.unwrap().into_inner();
            let mut reader = (!disconnected).then_some(stream);
            let Some(Command::Scan {
                paths,
                include_dotfiles,
                fast,
                include_paths,
                progress_tx,
                reply,
            }) = commands.recv().await
            else {
                panic!("missing scan")
            };
            assert_eq!(paths, ["first", "second"]);
            assert!(include_dotfiles && include_paths && fast);
            assert!(tracker.try_run("web".into(), None).is_err());
            let mut duplicate = server.scan(request()).await.unwrap().into_inner();
            assert_eq!(duplicate.next().await.unwrap().unwrap().phase, "error");
            assert!(commands.try_recv().is_err());
            assert_eq!(tracker.snapshot().unwrap().path, "first, second");
            progress_tx.send(Progress::Walking).await.unwrap();
            // More samples than both bounded channels together, with no reader.
            for n in 1..=200 {
                progress_tx
                    .send(Progress::Registering {
                        found: n,
                        registered: n,
                        skipped: 0,
                        current: "example".into(),
                        rates: ScanRates {
                            hashed: n,
                            processed: n,
                            remaining: 0,
                            elapsed: Duration::from_secs(1),
                        },
                        activity: ScanActivity {
                            run_id: Some(29),
                            lease: Some(5),
                            prepared: n,
                            ..Default::default()
                        },
                    })
                    .await
                    .unwrap();
            }
            while tracker.snapshot().unwrap().files_found != 200 {
                tokio::task::yield_now().await;
            }
            let live = tracker.snapshot().unwrap().pipeline.unwrap();
            assert_eq!((live.run_id, live.lease), (Some(29), Some(5)));
            progress_tx
                .send(Progress::Reconciling {
                    matching: Default::default(),
                    matched_pages: 1,
                    found: 200,
                    registered: 200,
                    skipped: 0,
                })
                .await
                .unwrap();
            drop(progress_tx);
            let paths = (0..200).map(|i| i.to_string()).collect::<Vec<_>>();
            let errors = paths[..30].to_vec();
            assert!(
                reply
                    .send(Ok(ScanResult {
                        files_found: 200,
                        files_registered: 200,
                        file_paths: paths.clone(),
                        errors: errors.clone(),
                        ..Default::default()
                    }))
                    .is_ok()
            );
            while tracker.snapshot().unwrap().active {
                changes.recv().await.unwrap();
            }
            let done = tracker.snapshot().unwrap();
            assert_eq!(done.phase, "done");
            assert_eq!(done.pipeline.unwrap().errors, 30);
            if let Some(stream) = reader.take() {
                let messages = stream.collect::<Vec<_>>().await;
                let mut iter = messages.into_iter().map(Result::unwrap).rev();
                let last = iter.next().unwrap();
                assert_eq!(last.phase, "done");
                assert_eq!(last.file_paths, paths);
                assert_eq!(last.errors, errors);
                assert_eq!(iter.next().unwrap().phase, "reconciling");
            }
        }
        drop(commands);
        let mut closed = server.scan(request()).await.unwrap().into_inner();
        assert_eq!(closed.next().await.unwrap().unwrap().phase, "error");
        assert_eq!(tracker.snapshot().unwrap().phase, "error");
    })
    .await?;
    Ok(())
}
