use super::*;
use crate::swarm::commands::FileRef;
use sha1::{Digest, Sha1};
use tokio::time::{Duration, timeout};
const LIMIT: Duration = Duration::from_secs(5);

#[test]
fn blocked_import_can_be_revoked_and_fresh_import_drains_multiple_pages() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let dir = tempfile::tempdir()?;
            let root = dir.path().canonicalize()?;
            let data = root.join("renamed");
            std::fs::write(&data, [1; 16384])?;
            let sub = root.join("nested");
            std::fs::create_dir(&sub)?;
            for i in 0..257_u16 {
                std::fs::write(sub.join(i.to_string()), i.to_be_bytes())?;
            }
            std::fs::hard_link(&data, sub.join("alias"))?;
            std::fs::write(sub.join(".hidden"), b"ignored")?;
            let mut raw =
                b"d4:infod6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
            raw.extend(Sha1::digest([1; 16384]));
            raw.extend(b"ee");
            let meta = crate::torrent::Metainfo::parse(&raw)?;
            let topic = meta.info_hash;
            let db = OwnDb::connect_in_memory().await?;
            let mut catalog = SeedCatalog::new(
                db.clone(),
                SwarmRoutes::default(),
                [1; 20],
                None,
                Arc::new(TrackerClient::new()),
            )
            .with_scan_workers(Some(1));
            catalog.register_metainfo(meta, None, None, None).await?;
            catalog.register_file(&data).await?;
            let (tx, rx) = CommandQueue::channel(2);
            let (events, _) = tokio::sync::broadcast::channel(8);
            let actor = SeedingLoop::new(catalog, rx, events);
            let task = tokio::spawn(actor.serve_commands());
            let (release, held) = oneshot::channel::<()>();
            let (ready, started) = oneshot::channel();
            let block = tokio::task::spawn_blocking(move || {
                let _ = ready.send(());
                let _ = held.blocking_recv();
            });
            timeout(LIMIT, started).await??;
            let paths = vec![root.display().to_string()];
            let (reply, cancelled) = tx.attachment_reply().await;
            tx.send(Command::AttachPaths {
                info_hash: topic,
                paths: paths.clone(),
                reply,
            })
            .await
            .unwrap();
            let (reply, removed) = oneshot::channel();
            tx.send(Command::UnregisterFile {
                file: FileRef::Path(data.clone()),
                reply,
            })
            .await
            .unwrap();
            assert!(timeout(LIMIT, removed).await???.0);
            assert!(
                timeout(LIMIT, cancelled)
                    .await??
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("library changed")
            );
            release.send(()).unwrap();
            block.await?;
            assert!(db.list_managed_files().await?.is_empty());
            // Fresh intent is allowed. More than two pages must drain without
            // a walk task holding the only thread needed for hashing.
            let (reply, attached) = tx.attachment_reply().await;
            tx.send(Command::AttachPaths {
                info_hash: topic,
                paths,
                reply,
            })
            .await
            .unwrap();
            drop(tx);
            let added = timeout(LIMIT, attached).await???;
            timeout(LIMIT, task).await??;
            assert_eq!(added.pieces_have, 1);
            assert_eq!(db.find_managed_files_by_size(2).await?.len(), 257);
            assert_eq!(db.find_managed_files_by_size(16384).await?.len(), 2);
            assert!(db.find_managed_files_by_size(7).await?.is_empty());
            Ok(())
        })
}

#[test]
fn blocked_attachment_preserves_live_routes_and_services_controls() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            for (confirming, control) in [false, true].into_iter().flat_map(|confirming| {
                ["stop", "detach", "remove", "absent"].map(|control| (confirming, control))
            }) {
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
                    let (intent, search) = catalog.prepare_attach(&topic).await?;
                    let hidden = root.join("offline");
                    std::fs::rename(&partial, &hidden)?;
                    let result = search.evaluate().await;
                    assert!(result.is_err());
                    assert!(
                        catalog
                            .finish_attach(intent, Err(result.err().unwrap()))
                            .await
                            .is_err()
                    );
                    std::fs::rename(hidden, &partial)?;
                }
                let (intent, search) = catalog.prepare_attach(&topic).await?;
                let (tx, rx) = CommandQueue::channel(2);
                let (events, _) = tokio::sync::broadcast::channel(8);
                let mut actor = SeedingLoop::new(catalog, rx, events);
                let (reply, mut result) = tx.attachment_reply().await;
                let mut search = Some(search);
                let bindings = if confirming {
                    let bindings = actor
                        .catalog
                        .attachment_bindings(&intent, search.take().unwrap().evaluate().await?)
                        .await?;
                    assert_eq!(bindings.len(), 1);
                    Some(bindings)
                } else {
                    None
                };
                let (release, held) = oneshot::channel::<()>();
                let (ready, started) = oneshot::channel();
                let block = tokio::task::spawn_blocking(move || {
                    let _ = ready.send(());
                    let _ = held.blocking_recv();
                });
                timeout(LIMIT, started).await??;
                match bindings {
                    None => actor.attachments.start(intent, search.unwrap(), reply),
                    Some(bindings) => actor.attachments.confirm(Box::new(intent), bindings, reply),
                }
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
