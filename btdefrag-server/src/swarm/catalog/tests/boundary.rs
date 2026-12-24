use super::*;
use crate::db::own::DownloadInput;
use serde_json::{Value, json};

async fn publication(restore: bool) -> Result<Vec<Value>> {
    let dir = TempDir::new()?;
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    let topic = [42; 20];
    db.upsert_torrent(
        &topic,
        "split",
        4,
        8,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let files = [("prefix", 1), ("body", 7)]
        .into_iter()
        .enumerate()
        .map(|(i, (name, size))| TorrentFile {
            file_index: i as i32,
            path: name.into(),
            size,
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    db.insert_torrent_files(&topic, &files).await?;
    db.insert_torrent_pieces(&topic, &[sha1_hash(b"abcd"), sha1_hash(b"efgh")])
        .await?;
    let mut events = vec![json!({"state":{"credited":false,"offered":false}})];
    for (i, bytes) in [(1, b"bcdefgh".as_slice()), (0, b"a".as_slice())] {
        let f = &files[i];
        let path = dir.path().join(&f.path);
        std::fs::write(&path, bytes)?;
        let path = path.to_str().unwrap();
        let id = db
            .create_download(
                path,
                f.size,
                &[DownloadInput {
                    info_hash: topic,
                    file_index: f.file_index,
                    file_offset: i as i64,
                    direct: None,
                    torrent: None,
                }],
            )
            .await?;
        let file_id = db
            .upsert_managed_file(&sha2::Sha256::digest(bytes), f.size)
            .await?;
        db.upsert_file_location(file_id, path, i as i64 + 1, 1)
            .await?;
        db.set_download_output(id, &topic, path, file_id).await?;
        db.complete_download(id, file_id, f.size, f.size).await?;
        assert_eq!(db.get_have_piece_indices(&topic).await?, [1]);
        if i == 1 {
            catalog.seed_published(topic, 0..=1).await;
        } else if restore {
            catalog = SeedCatalog::new(
                db.clone(),
                SwarmRoutes::default(),
                [0; 20],
                None,
                Arc::new(TrackerClient::new()),
            );
            catalog.resume_seeding().await?;
        } else {
            // An already published neighbor changed without changing length.
            let body = dir.path().join("body");
            std::fs::write(&body, b"Xcdefgh")?;
            catalog.seed_published(topic, 0..=0).await;
            let view = catalog.active_swarms[&topic].current_view();
            assert!(!view.serves(0));
            assert_eq!(db.get_have_piece_indices(&topic).await?, [1]);
            events.push(json!({"action":"reconcile","args":[true,false],"state":{"credited":false,"offered":view.serves(0)}}));
            std::fs::write(body, b"bcdefgh")?;
            catalog.seed_published(topic, 0..=0).await;
        }
        let view = catalog.active_swarms[&topic].current_view();
        assert!(view.reads(1, b"efgh").await);
        let credited = db.get_have_piece_indices(&topic).await?.contains(&0);
        assert_eq!(credited, i == 0);
        assert_eq!(view.reads(0, b"abcd").await, credited);
        events.push(json!({"action":"reconcile","args":[i==0,i==0],"state":{"credited":credited,"offered":view.serves(0)}}));
    }
    catalog.stop_torrent(&topic).await?;
    Ok(events)
}

#[tokio::test]
async fn shared_piece_requires_the_correct_neighbor() -> Result<()> {
    publication(false).await?;
    publication(true).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_boundary() -> Result<()> {
    for restore in [false, true] {
        crate::bep::conformance::trace_model("bep_0003_boundary", 3, publication(restore).await?);
    }
    Ok(())
}
