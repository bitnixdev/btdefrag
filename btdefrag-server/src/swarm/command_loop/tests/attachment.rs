use super::*;
use crate::swarm::commands::FileRef;
use sha1::{Digest, Sha1};
use tokio::time::{Duration, timeout};
const LIMIT: Duration = Duration::from_secs(5);

#[test]
fn blocked_attachment_preserves_live_routes_and_services_controls() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            for control in ["stop", "detach", "remove", "absent"] {
                let dir = tempfile::tempdir()?;
                let root = dir.path().canonicalize()?;
                let partial = root.join("renamed");
                std::fs::write(&partial, [7; 16384])?;
                let mut raw =
                    b"d4:infod6:lengthi32768e4:name1:x12:piece lengthi16384e6:pieces40:".to_vec();
                raw.extend(Sha1::digest([7; 16384]).repeat(2));
                raw.extend(b"ee");
                let meta = crate::torrent::Metainfo::parse(&raw)?;
                let topic = meta.info_hash;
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
                catalog.register_metainfo(meta, None, None, None).await?;
                let paths = vec![root.display().to_string()];
                let added = catalog.attach_paths(&topic, &paths).await?;
                assert_eq!(added.pieces_have, 1);
                if control == "absent" {
                    catalog.stop_torrent(&topic).await?;
                    let added = catalog.attach_paths(&topic, &paths).await?;
                    assert_eq!(added.state, "stopped");
                    assert!(routes.http_seed(&topic).await.is_none());
                    catalog.start_torrent(&topic).await?;
                    let (intent, search) = catalog.prepare_attach(&topic, &paths).await?;
                    let hidden = root.join("offline");
                    std::fs::rename(&partial, &hidden)?;
                    let result = search.evaluate().await;
                    assert!(result.is_err());
                    assert!(catalog.finish_attach(intent, result).await.is_err());
                    std::fs::rename(hidden, &partial)?;
                }
                let (intent, search) = catalog.prepare_attach(&topic, &paths).await?;
                let (tx, rx) = CommandQueue::channel(2);
                let (events, _) = tokio::sync::broadcast::channel(8);
                let mut actor = SeedingLoop::new(catalog, rx, events);
                let (reply, mut result) = tx.attachment_reply().await;
                let (release, held) = oneshot::channel::<()>();
                let (ready, started) = oneshot::channel();
                let block = tokio::task::spawn_blocking(move || {
                    let _ = ready.send(());
                    let _ = held.blocking_recv();
                });
                timeout(LIMIT, started).await??;
                actor.attachments.start(intent, search, reply);
                let task = tokio::spawn(actor.serve_commands());
                assert!(routes.http_seed(&topic).await.is_some());
                assert_eq!(db.count_have_pieces(&topic).await?.0, 1);
                match control {
                    "stop" => {
                        let (reply, rx) = oneshot::channel();
                        tx.send(Command::StopTorrent {
                            info_hash: topic,
                            reply,
                        })
                        .await
                        .unwrap();
                        timeout(LIMIT, rx).await???;
                    }
                    "detach" => {
                        let (reply, rx) = oneshot::channel();
                        tx.send(Command::DetachPaths {
                            info_hash: Some(topic),
                            paths: paths.clone(),
                            reply,
                        })
                        .await
                        .unwrap();
                        timeout(LIMIT, rx).await???;
                    }
                    _ => {
                        let (reply, rx) = oneshot::channel();
                        let file = if control == "remove" {
                            FileRef::Path(partial.clone())
                        } else {
                            FileRef::Id(i64::MAX)
                        };
                        tx.send(Command::UnregisterFile { file, reply })
                            .await
                            .unwrap();
                        assert_eq!(timeout(LIMIT, rx).await???.0, control == "remove");
                    }
                }
                assert!(matches!(
                    result.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                assert!(futures::FutureExt::now_or_never(tx.attachment_reply()).is_none());
                drop(tx);
                release.send(()).unwrap();
                block.await?;
                let outcome = timeout(LIMIT, result).await??;
                timeout(LIMIT, task).await??;
                if control == "absent" {
                    assert_eq!(outcome?.pieces_have, 1)
                } else {
                    assert!(outcome.is_err());
                    if control == "stop" {
                        assert_eq!(
                            db.get_torrent_info(&topic).await?.unwrap().state,
                            crate::db::own::TorrentState::Stopped
                        );
                    } else {
                        assert_eq!(db.count_have_pieces(&topic).await?.0, 0);
                        assert!(db.find_managed_files_by_size(16384).await?.is_empty());
                    }
                }
            }
            Ok(())
        })
}
