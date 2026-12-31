use super::*;
use crate::swarm::catalog::{AddTorrentResult, CatalogError};
use btdefrag_web_types::{ActivitySnapshot, UploadActivity, UploadPhase};

fn torrent() -> Vec<u8> {
    use sha1::{Digest, Sha1};
    let mut bytes =
        b"d4:infod6:lengthi12e4:name9:hello.bin12:piece lengthi16384e6:pieces20:".to_vec();
    bytes.extend(Sha1::digest(b"hello world!"));
    bytes.extend(b"ee");
    bytes
}

async fn uploads(server: &TestServer) -> Vec<UploadActivity> {
    let response = server
        .client
        .get(server.url("/api/activity"))
        .send()
        .await
        .unwrap();
    read_json::<ActivitySnapshot>(response).await.uploads
}

#[tokio::test]
async fn background_upload_acks_only_admitted_work_and_reports_the_eventual_result()
-> anyhow::Result<()> {
    let (commands, mut rx) = CommandQueue::channel(1);
    let mut state = base_state(OwnDb::connect_in_memory().await?, None).await;
    state.command_tx = Some(commands);
    let mut events = state.events.subscribe();
    let server = TestServer::start(state).await;
    let submit = || {
        server
            .client
            .post(server.url("/api/torrents/upload?background=true"))
            .body(torrent())
            .send()
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        for success in [false, true] {
            let request = tokio::spawn(submit());
            let Command::AddTorrent {
                torrent_path,
                reply,
                progress_tx,
                ..
            } = rx.recv().await.unwrap()
            else {
                panic!("missing upload")
            };
            assert!(!request.is_finished());
            assert!(std::path::Path::new(&torrent_path).is_file());
            assert!(
                uploads(&server)
                    .await
                    .iter()
                    .all(|u| matches!(u.phase, UploadPhase::Failed(_)))
            );
            let reads = Arc::new(crate::storage::resolve::CandidateReads::default());
            let reply = reply.admitted(reads.clone());
            let response = request.await??;
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            let outcome = read_json::<UploadTorrentOutcome>(response).await;
            assert_eq!(outcome.state.as_deref(), Some("queued"));
            assert_eq!(outcome.name.as_deref(), Some("hello.bin"));
            assert_eq!(outcome.pieces_have, None);
            assert!(!std::path::Path::new(&torrent_path).exists());
            let mut job = UploadActivity {
                info_hash: outcome.info_hash.unwrap(),
                name: "hello.bin".into(),
                phase: UploadPhase::Queued,
                checks: 0,
            };
            events.recv().await?;
            assert_eq!(uploads(&server).await, vec![job.clone()]);
            assert_eq!(submit().await?.status(), StatusCode::SERVICE_UNAVAILABLE);
            for (phase, label) in [
                ("resolving", UploadPhase::Matching),
                ("waiting", UploadPhase::Waiting),
                ("inserting", UploadPhase::Confirming),
                ("verifying", UploadPhase::Verifying),
            ] {
                progress_tx
                    .send(btdefrag_proto::btdefrag::AddTorrentProgress {
                        phase: phase.into(),
                        ..Default::default()
                    })
                    .await?;
                events.recv().await?;
                job.phase = label;
                assert!(
                    reads
                        .checked(std::path::Path::new("example"), Ok(()))
                        .is_some()
                );
                job.checks += 1;
                assert_eq!(uploads(&server).await, vec![job.clone()]);
            }
            // Drain per-piece messages without flooding the invalidation stream.
            for _ in 0..80 {
                progress_tx
                    .send(btdefrag_proto::btdefrag::AddTorrentProgress {
                        phase: "verifying".into(),
                        ..Default::default()
                    })
                    .await?;
            }
            let result = if success {
                job.phase = UploadPhase::Complete;
                Ok(AddTorrentResult {
                    info_hash: job.info_hash.clone(),
                    name: job.name.clone(),
                    pieces_total: 1,
                    pieces_have: 0,
                    state: "registered".into(),
                })
            } else {
                job.phase = UploadPhase::Failed("directory removed".into());
                Err(CatalogError::conflict("directory removed").into())
            };
            assert!(reply.send(result).is_ok());
            events.recv().await?;
            assert_eq!(uploads(&server).await, vec![job]);
        }
        let request = tokio::spawn(submit());
        let Command::AddTorrent { reply, .. } = rx.recv().await.unwrap() else {
            panic!("missing upload")
        };
        assert!(
            reply
                .send(Err(CatalogError::conflict("duplicate").into()))
                .is_ok()
        );
        assert_eq!(request.await??.status(), StatusCode::CONFLICT);
        assert_eq!(uploads(&server).await[0].phase, UploadPhase::Complete);
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn upload_directories_use_the_advertised_default_unless_overridden() -> anyhow::Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let (commands, mut rx) = CommandQueue::channel(1);
    let mut state = base_state(db.clone(), None).await;
    state.command_tx = Some(commands);
    let server = TestServer::start(state).await;
    for (configured, query, expected) in [
        (None, "", None),
        (Some("/srv/media"), "", Some("/srv/media")),
        (
            Some("/srv/media"),
            "?data_directory=%20",
            Some("/srv/media"),
        ),
        (
            Some("/srv/media"),
            "?data_directory=%20/custom%20",
            Some("/custom"),
        ),
    ] {
        if let Some(dir) = configured {
            db.set_setting("default_download_dir", dir).await?;
        }
        let data: serde_json::Value = read_json(
            server
                .client
                .get(server.url("/api/activity"))
                .send()
                .await?,
        )
        .await;
        assert_eq!(data["default_download_dir"].as_str(), configured);
        let request = server
            .client
            .post(server.url(&format!("/api/torrents/upload{query}")))
            .body(torrent())
            .send();
        let respond = async {
            let Command::AddTorrent {
                data_directory,
                reply,
                ..
            } = rx.recv().await.unwrap()
            else {
                panic!("missing upload")
            };
            assert_eq!(data_directory.as_deref(), expected);
            let _ = reply.send(Err(crate::swarm::catalog::CatalogError::conflict(
                "already tracked",
            )
            .into()));
        };
        let (response, ()) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(request, respond)
        })
        .await?;
        assert_eq!(response?.status(), StatusCode::CONFLICT);
    }
    Ok(())
}
